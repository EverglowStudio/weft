//! A single thread owns DNS-SD and its callback context until deregistration.
use weft_core::{CancellationToken, task::Owned};
type Result<T> = std::result::Result<T, ConnectError>;
type Completion = Owned<Result<()>>;
fn invalid(message: &'static str) -> ConnectError {
    ConnectError::invalid_argument(message)
}
fn unavailable(message: &'static str) -> ConnectError {
    ConnectError::unavailable(message)
}
fn task_lost() -> Result<()> {
    Err(unavailable("DNS-SD owner stopped without a result"))
}
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::sync::{Arc, Mutex};
use std::{
    cell::Cell,
    ffi::{c_char, c_void},
    os::{fd::BorrowedFd, unix::net::UnixStream},
    ptr::NonNull,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use weft_core::ConnectError;

mod ffi;
#[cfg(any(test, feature = "test-support"))]
pub mod tests;

const START_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_TXT_BYTES: usize = 1024;
const ADD: u32 = 0x2;

pub struct Bonjour {
    // Closing the only write peer produces EOF, waking poll without writing or
    // waiting for socket capacity. Only the owner thread touches the DNS-SD fd.
    stop: Option<UnixStream>,
    pub ready: Completion,
    pub done: Completion,
}

impl Bonjour {
    pub fn start(port: u16, txt: Vec<u8>) -> Result<Self> {
        Self::start_with(port, txt, ffi::SYSTEM, START_TIMEOUT)
    }

    fn start_with(port: u16, txt: Vec<u8>, api: ffi::Api, timeout: Duration) -> Result<Self> {
        validate(port, &txt)?;
        let (stop, wake) = UnixStream::pair()
            .map_err(|_| unavailable("Bonjour stop socket could not be created"))?;
        let (announce, confirmation) = oneshot::channel();
        let announced = Arc::new(Mutex::new(Some(announce)));
        let ready = Completion::spawn(
            CancellationToken::new(),
            async move { confirmation.await.unwrap_or_else(|_| task_lost()) },
            task_lost,
        );
        let (exited, exit) = oneshot::channel();
        let startup = announced.clone();
        let thread = std::thread::Builder::new()
            .name("weft-bonjour".into())
            .spawn(move || {
                let result = run(port, &txt, wake, startup, api, timeout);
                // run has dropped the registration and context before notifying.
                // Unwinding also closes this channel so the join is still owned.
                let _ = exited.send(());
                result
            })
            .map_err(|_| unavailable("Bonjour owner thread could not start"))?;
        let done = Completion::spawn(
            CancellationToken::new(),
            async move {
                let _ = exit.await;
                // The thread has exited or is returning. Join off the Tokio worker;
                // this owned task survives dropped ready/close observers and handles.
                let result = match tokio::task::spawn_blocking(move || thread.join()).await {
                    Ok(Ok(result)) => result,
                    _ => Err(unavailable("Bonjour owner thread failed")),
                };
                if let Some(announce) = announced.lock().expect("Bonjour announcement").take() {
                    let _ =
                        announce.send(Err(result.as_ref().err().cloned().unwrap_or_else(|| {
                            unavailable("Bonjour stopped before registration")
                        })));
                }
                result
            },
            task_lost,
        );
        Ok(Self {
            stop: Some(stop),
            ready,
            done,
        })
    }

    pub async fn close(&mut self) -> Result<()> {
        drop(self.stop.take());
        self.done.wait().await
    }
}

fn validate(port: u16, txt: &[u8]) -> Result<()> {
    if port == 0 || txt.is_empty() || txt.len() > MAX_TXT_BYTES {
        return Err(invalid("invalid Bonjour port or TXT length"));
    }
    let mut rest = txt;
    while let Some((&length, bytes)) = rest.split_first() {
        rest = bytes
            .get(usize::from(length)..)
            .ok_or_else(|| invalid("invalid Bonjour TXT framing"))?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum CallbackFailure {
    System,
    Removed,
}

#[derive(Default)]
struct CallbackState {
    added: Cell<bool>,
    failure: Cell<Option<CallbackFailure>>,
}
impl CallbackState {
    fn receive(&self, flags: u32, error: i32) {
        if self.failure.get().is_some() {
            return;
        }
        // The SDK leaves flags and returned strings undefined on an error.
        if error != 0 {
            self.failure.set(Some(CallbackFailure::System));
        } else if flags & ADD == 0 {
            self.failure.set(Some(CallbackFailure::Removed));
        } else {
            self.added.set(true);
        }
    }

    fn outcome(&self) -> Result<bool> {
        match self.failure.get() {
            Some(CallbackFailure::System) => {
                Err(unavailable("Bonjour registration callback failed"))
            }
            Some(CallbackFailure::Removed) => {
                Err(unavailable("Bonjour registration was removed unexpectedly"))
            }
            None => Ok(self.added.get()),
        }
    }
}

unsafe extern "C" fn registered(
    _service: ffi::ServiceRef,
    flags: u32,
    error: i32,
    _name: *const c_char,
    _regtype: *const c_char,
    _domain: *const c_char,
    context: *mut c_void,
) {
    // SAFETY: Registration passes its stable Box<CallbackState>, retains it
    // through Deallocate, and only calls ProcessResult on this same thread.
    // This shared reference changes only Cells. There is no allocation, panic,
    // user callback, synchronization or dereference of SDK-owned strings here.
    let state = unsafe { &*context.cast::<CallbackState>() };
    state.receive(flags, error);
}

struct Registration {
    reference: NonNull<ffi::Service>,
    context: Box<CallbackState>,
    api: ffi::Api,
}
impl Registration {
    fn new(port: u16, txt: &[u8], api: ffi::Api) -> Result<Self> {
        validate(port, txt)?;
        let context = Box::<CallbackState>::default();
        let mut reference = std::ptr::null_mut();
        // SAFETY: Signatures match dns_sd.h; all inputs remain live for the
        // call, which copies them. TXT framing/length and nonzero port are
        // validated. Context is a stable allocation retained until Deallocate.
        // The callback runs only on this owner thread, without a dispatch queue.
        let error = unsafe {
            (api.register)(
                &mut reference,
                0,
                0,
                std::ptr::null(),
                c"_weft-peer._tcp".as_ptr(),
                c"local.".as_ptr(),
                std::ptr::null(),
                port.to_be(),
                txt.len() as u16,
                txt.as_ptr().cast(),
                Some(registered),
                (&*context as *const CallbackState).cast_mut().cast(),
            )
        };
        if error != 0 {
            // The SDK explicitly leaves reference uninitialized on failure and
            // never invokes the callback. There is no foreign resource to free.
            return Err(unavailable("Bonjour registration could not start"));
        }
        Ok(Self {
            reference: NonNull::new(reference)
                .ok_or_else(|| unavailable("Bonjour registration returned no reference"))?,
            context,
            api,
        })
    }

    fn socket(&self) -> Result<BorrowedFd<'_>> {
        // SAFETY: This live reference was initialized by Register and belongs
        // exclusively to this thread. The SDK retains ownership of its socket.
        let fd = unsafe { (self.api.socket)(self.reference.as_ptr()) };
        if fd < 0 {
            return Err(unavailable("Bonjour registration socket is unavailable"));
        }
        // SAFETY: DNS-SD keeps fd open until Deallocate. This borrow is tied to
        // self, never closes the fd, and is dropped before Registration's Drop.
        Ok(unsafe { BorrowedFd::borrow_raw(fd) })
    }

    fn process(&self) -> Result<()> {
        // SAFETY: Only the owner calls this, after poll reports readable. There
        // is no other reader or dispatch queue; the context is still allocated.
        if unsafe { (self.api.process)(self.reference.as_ptr()) } != 0 {
            return Err(unavailable("Bonjour response processing failed"));
        }
        Ok(())
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        // SAFETY: Unique initialized reference, on its original thread, after
        // poll borrows expire and ProcessResult returns. Deallocate deregisters
        // and closes the fd; it does not invoke our callback. Context drops next.
        unsafe { (self.api.deallocate)(self.reference.as_ptr()) };
    }
}

fn run(
    port: u16,
    txt: &[u8],
    stop: UnixStream,
    ready: Arc<Mutex<Option<oneshot::Sender<Result<()>>>>>,
    api: ffi::Api,
    timeout: Duration,
) -> Result<()> {
    let registration = Registration::new(port, txt, api)?;
    let started = Instant::now();
    let mut announced = false;
    loop {
        if registration.context.outcome()? && !announced {
            if let Some(confirm) = ready.lock().expect("Bonjour announcement").take() {
                let _ = confirm.send(Ok(()));
            }
            announced = true;
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        if !announced && remaining.is_zero() {
            return Err(ConnectError::deadline_exceeded(
                "Bonjour registration timed out",
            ));
        }
        let deadline = (!announced).then(|| Timespec {
            tv_sec: remaining.as_secs() as _,
            tv_nsec: remaining.subsec_nanos().into(),
        });
        // Both poll borrows end before processing, returning, or deallocation.
        let (stopped, service) = {
            let mut fds = [
                PollFd::new(&stop, PollFlags::IN),
                PollFd::from_borrowed_fd(registration.socket()?, PollFlags::IN),
            ];
            match poll(&mut fds, deadline.as_ref()) {
                Ok(_) => (fds[0].revents(), fds[1].revents()),
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => return Err(unavailable("Bonjour socket poll failed")),
            }
        };
        if stopped.intersects(PollFlags::ERR | PollFlags::NVAL) {
            return Err(unavailable("Bonjour stop socket failed"));
        }
        if stopped.intersects(PollFlags::IN | PollFlags::HUP) {
            return Ok(());
        }
        if service.intersects(PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL) {
            return Err(unavailable("Bonjour registration socket closed"));
        }
        if service.contains(PollFlags::IN) {
            registration.process()?;
        }
    }
}
