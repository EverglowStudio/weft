//! Deterministic SDK failure contracts use real socket readiness and owner
//! threads. The ignored SYSTEM contract requires the actual macOS responder.
use super::*;
use std::{
    collections::BTreeMap,
    ffi::{CStr, c_int},
    io::{Read, Write},
    os::fd::AsRawFd,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU16, Ordering},
        mpsc,
    },
    thread::ThreadId,
};
#[cfg(test)]
use weft_core::ErrorCode;

const LIMIT: Duration = Duration::from_secs(5);
#[cfg(test)]
const TXT: &[u8] = b"\x08app=demo\x0fworkspace=tests";

#[derive(Default)]
struct Observed {
    port: u16,
    txt: Vec<u8>,
    parameters_match: bool,
    registered_on: Option<ThreadId>,
    processed_on: Option<ThreadId>,
    deallocated_on: Option<ThreadId>,
    deallocations: usize,
}

#[derive(Clone, Copy)]
pub enum Mode {
    Normal,
    RegisterError,
    InvalidSocket,
}

struct Plan {
    socket: UnixStream,
    observed: Arc<Mutex<Observed>>,
    mode: Mode,
    release: Option<mpsc::Receiver<()>>,
    withdrawing: Arc<tokio::sync::Notify>,
}
static PLANS: OnceLock<Mutex<BTreeMap<u16, Plan>>> = OnceLock::new();
static PORT: AtomicU16 = AtomicU16::new(28_000);

pub struct Contract {
    port: u16,
    writer: Option<UnixStream>,
    observed: Arc<Mutex<Observed>>,
    release: Option<mpsc::Sender<()>>,
    pub withdrawing: Arc<tokio::sync::Notify>,
}
impl Contract {
    pub fn new(mode: Mode, gated: bool) -> Self {
        let port = PORT.fetch_add(1, Ordering::Relaxed);
        let (socket, writer) = UnixStream::pair().unwrap();
        let observed = Arc::new(Mutex::new(Observed::default()));
        let withdrawing = Arc::new(tokio::sync::Notify::new());
        let (release, gate) = if gated {
            let (sender, receiver) = mpsc::channel();
            (Some(sender), Some(receiver))
        } else {
            (None, None)
        };
        PLANS.get_or_init(Default::default).lock().unwrap().insert(
            port,
            Plan {
                socket,
                observed: observed.clone(),
                mode,
                release: gate,
                withdrawing: withdrawing.clone(),
            },
        );
        Self {
            port,
            writer: Some(writer),
            observed,
            release,
            withdrawing,
        }
    }

    #[cfg(test)]
    fn start(&self) -> Bonjour {
        Bonjour::start_with(self.port, TXT.into(), API, LIMIT).unwrap()
    }
    pub fn start_at(&self, port: u16, txt: Vec<u8>) -> Result<Bonjour> {
        let mut plans = PLANS.get().unwrap().lock().unwrap();
        let plan = plans.remove(&self.port).unwrap();
        assert!(plans.insert(port, plan).is_none());
        drop(plans);
        let result = Bonjour::start_with(port, txt, API, LIMIT);
        if result.is_err() {
            PLANS.get().unwrap().lock().unwrap().remove(&port);
        }
        result
    }
    pub fn send(&self, event: u8) {
        let mut writer = self.writer.as_ref().unwrap();
        writer.write_all(&[event]).unwrap();
    }
    pub fn release(&mut self) {
        self.release.take().unwrap().send(()).unwrap();
    }
    pub fn released(&self) {
        let observed = self.observed.lock().unwrap();
        assert_eq!(observed.deallocations, 1);
        assert_eq!(observed.registered_on, observed.deallocated_on);
        if observed.processed_on.is_some() {
            assert_eq!(observed.registered_on, observed.processed_on);
        }
        assert_ne!(observed.registered_on, Some(std::thread::current().id()));
    }
}
impl Drop for Contract {
    fn drop(&mut self) {
        // Release an unconsumed plan if a test fails before starting the owner.
        PLANS.get().unwrap().lock().unwrap().remove(&self.port);
    }
}

struct TestReference {
    plan: Plan,
    callback: ffi::RegisterReply,
    context: *mut c_void,
}

// These test-only functions model the four SDK ownership contracts. Raw
// references and callback pointers stay on the production owner thread; only
// socket bytes, counters and a deallocation gate cross threads.
const API: ffi::Api = ffi::Api {
    register,
    socket,
    process,
    deallocate,
};

unsafe extern "C" fn register(
    reference: *mut ffi::ServiceRef,
    flags: u32,
    interface: u32,
    name: *const c_char,
    regtype: *const c_char,
    domain: *const c_char,
    host: *const c_char,
    port: u16,
    txt_len: u16,
    txt: *const c_void,
    callback: Option<ffi::RegisterReply>,
    context: *mut c_void,
) -> i32 {
    let Some(plans) = PLANS.get() else { return -1 };
    let Ok(mut plans) = plans.lock() else {
        return -1;
    };
    let Some(plan) = plans.remove(&u16::from_be(port)) else {
        return -1;
    };
    drop(plans);
    {
        let Ok(mut observed) = plan.observed.lock() else {
            return -1;
        };
        observed.port = u16::from_be(port);
        // SAFETY: Only Registration::new calls this table. It supplies live
        // C literals and a validated slice of exactly txt_len bytes for the call.
        observed.txt =
            unsafe { std::slice::from_raw_parts(txt.cast::<u8>(), txt_len.into()) }.into();
        observed.parameters_match = flags == 0
            && interface == 0
            && name.is_null()
            && host.is_null()
            && unsafe { CStr::from_ptr(regtype) } == c"_weft-peer._tcp"
            && unsafe { CStr::from_ptr(domain) } == c"local.";
        observed.registered_on = Some(std::thread::current().id());
    }
    if matches!(plan.mode, Mode::RegisterError) {
        return -1;
    }
    let Some(callback) = callback else { return -1 };
    let owned = Box::new(TestReference {
        plan,
        callback,
        context,
    });
    // SAFETY: reference is Register's writable out pointer. This unique Box
    // survives until the matching deallocate call, on the same thread.
    unsafe { *reference = Box::into_raw(owned).cast() };
    0
}

unsafe extern "C" fn socket(reference: ffi::ServiceRef) -> c_int {
    // SAFETY: The table accepts only its own live Box from register.
    let reference = unsafe { &*reference.cast::<TestReference>() };
    if matches!(reference.plan.mode, Mode::InvalidSocket) {
        -1
    } else {
        reference.plan.socket.as_raw_fd()
    }
}

unsafe extern "C" fn process(reference: ffi::ServiceRef) -> i32 {
    // SAFETY: Exclusive single-thread access after readable poll; the Box and
    // callback context remain live, and no reference escapes this call.
    let current = unsafe { &mut *reference.cast::<TestReference>() };
    let mut byte = [0];
    if current.plan.socket.read_exact(&mut byte).is_err() {
        return -1;
    }
    if let Ok(mut observed) = current.plan.observed.lock() {
        observed.processed_on = Some(std::thread::current().id());
    }
    let (flags, error) = match byte[0] {
        b'+' => (ADD | 0x1, 0),
        b'-' => (0, 0),
        b'!' => (u32::MAX, -1),
        b'P' => return -1,
        _ => return 0,
    };
    // SAFETY: Invoke the exact callback/context supplied at registration. The
    // production callback never reads the name/type/domain pointers, including
    // when the SDK would leave these undefined on an asynchronous error.
    unsafe {
        (current.callback)(
            reference,
            flags,
            error,
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            current.context,
        );
    }
    0
}

unsafe extern "C" fn deallocate(reference: ffi::ServiceRef) {
    // SAFETY: Exactly the Box allocated by register, returned once by the
    // registration owner after all poll borrows and process calls have ended.
    let current = unsafe { Box::from_raw(reference.cast::<TestReference>()) };
    current.plan.withdrawing.notify_one();
    if let Some(release) = &current.plan.release {
        let _ = release.recv();
    }
    if let Ok(mut observed) = current.plan.observed.lock() {
        observed.deallocations += 1;
        observed.deallocated_on = Some(std::thread::current().id());
    }
}

#[cfg(test)]
async fn completed(receiver: Completion) -> Result<()> {
    tokio::time::timeout(LIMIT, receiver.wait()).await.unwrap()
}

#[test]
fn validates_port_txt_bounds_and_length_prefixes() {
    assert!(validate(443, TXT).is_ok());
    assert!(validate(443, &[0]).is_ok());
    assert!(validate(0, TXT).is_err());
    assert!(validate(443, &[]).is_err());
    assert!(validate(443, &[4, b'a']).is_err());
    assert!(validate(443, &vec![0; 1024]).is_ok());
    assert!(validate(443, &vec![0; 1025]).is_err());
}

#[tokio::test]
async fn only_add_confirms_start_and_close_withdraws_once_on_the_owner_thread() {
    let contract = Contract::new(Mode::Normal, false);
    let mut publisher = contract.start();
    assert!(publisher.ready.completed().is_none());
    contract.send(b'+');
    completed(publisher.ready.clone()).await.unwrap();
    {
        let observed = contract.observed.lock().unwrap();
        assert!(observed.parameters_match);
        assert_eq!(observed.port, contract.port);
        assert_eq!(observed.txt, TXT);
        assert_eq!(observed.deallocations, 0);
    }
    tokio::time::timeout(LIMIT, publisher.close())
        .await
        .unwrap()
        .unwrap();
    publisher.close().await.unwrap();
    contract.released();
}

#[tokio::test]
async fn synchronous_start_failure_does_not_deallocate_an_uninitialized_reference() {
    let contract = Contract::new(Mode::RegisterError, false);
    let mut publisher = contract.start();
    assert_eq!(
        completed(publisher.ready.clone()).await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert_eq!(
        completed(publisher.done.clone()).await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert!(publisher.close().await.is_err());
    assert_eq!(contract.observed.lock().unwrap().deallocations, 0);
}

#[tokio::test]
async fn async_error_remove_and_process_failure_remain_close_results() {
    for event in *b"!-P" {
        let contract = Contract::new(Mode::Normal, false);
        let mut publisher = contract.start();
        contract.send(b'+');
        completed(publisher.ready.clone()).await.unwrap();
        contract.send(event);
        let error = completed(publisher.done.clone()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unavailable);
        let closed = publisher.close().await.unwrap_err();
        assert_eq!(closed.message, error.message);
        assert_eq!(publisher.close().await.unwrap_err().message, error.message);
        contract.released();
    }
}

#[tokio::test]
async fn startup_callback_error_invalid_socket_and_missing_add_fail_explicitly() {
    for mode in [Mode::Normal, Mode::InvalidSocket] {
        let contract = Contract::new(mode, false);
        let mut publisher = contract.start();
        if matches!(mode, Mode::Normal) {
            contract.send(b'!');
        }
        assert_eq!(
            completed(publisher.ready.clone()).await.unwrap_err().code,
            ErrorCode::Unavailable
        );
        assert!(publisher.close().await.is_err());
        contract.released();
    }
    let contract = Contract::new(Mode::Normal, false);
    let mut publisher =
        Bonjour::start_with(contract.port, TXT.into(), API, Duration::from_millis(25)).unwrap();
    assert_eq!(
        completed(publisher.ready.clone()).await.unwrap_err().code,
        ErrorCode::DeadlineExceeded
    );
    assert_eq!(
        publisher.close().await.unwrap_err().code,
        ErrorCode::DeadlineExceeded
    );
    contract.released();
}

#[tokio::test]
async fn socket_loss_is_not_successful_shutdown() {
    let mut contract = Contract::new(Mode::Normal, false);
    let mut publisher = contract.start();
    contract.send(b'+');
    completed(publisher.ready.clone()).await.unwrap();
    drop(contract.writer.take());
    assert_eq!(
        completed(publisher.done.clone()).await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert!(publisher.close().await.is_err());
    contract.released();
}

#[tokio::test]
async fn dropped_close_observer_and_handle_keep_cleanup_and_join_owned() {
    for confirmed in [false, true] {
        let mut contract = Contract::new(Mode::Normal, true);
        let mut publisher = contract.start();
        if confirmed {
            contract.send(b'+');
            completed(publisher.ready.clone()).await.unwrap();
        }
        let ready = publisher.ready.clone();
        let done = publisher.done.clone();
        let mut closing = Box::pin(publisher.close());
        assert!(futures::poll!(closing.as_mut()).is_pending());
        drop(closing);
        drop(publisher);
        assert!(
            done.completed().is_none(),
            "completion must wait for deallocation and join"
        );
        contract.release();
        completed(done).await.unwrap();
        if !confirmed {
            assert_eq!(
                completed(ready).await.unwrap_err().code,
                ErrorCode::Unavailable
            );
        }
        contract.released();
    }
}

#[test]
fn a_callback_failure_cannot_be_overwritten_by_later_add() {
    let context = CallbackState::default();
    context.receive(u32::MAX, -1);
    context.receive(ADD, 0);
    assert!(context.outcome().is_err());
    let context = CallbackState::default();
    context.receive(ADD | 1, 0);
    assert!(context.outcome().unwrap());
    context.receive(0, 0);
    context.receive(ADD, 0);
    assert!(context.outcome().is_err());
}

#[tokio::test]
#[ignore = "requires the real macOS mDNSResponder and permission to register a LAN service"]
async fn system_registration_confirms_add_and_close_joins() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut publisher = Bonjour::start(listener.local_addr().unwrap().port(), TXT.into()).unwrap();
    tokio::time::timeout(START_TIMEOUT + LIMIT, publisher.ready.wait())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(LIMIT, publisher.close())
        .await
        .unwrap()
        .unwrap();
    publisher.close().await.unwrap();
    assert!(publisher.done.completed().unwrap().is_ok());
}
