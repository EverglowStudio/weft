//! OPFS handles belong exclusively to the Dedicated Worker selected by the SharedWorker.
//! Initialization survives individual call cancellation; the VFS is released only after the connection closes, following the siuper-core ownership model.
use crate::StoreError;
use futures::{
    FutureExt,
    future::{LocalBoxFuture, Shared},
};
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_vfs::sahpool::{OpfsSAHError, OpfsSAHPoolCfg, OpfsSAHPoolUtil, install};
use std::{cell::RefCell, rc::Rc, time::Duration};
use uniffi_core::async_runtime::{self as rt, current_context};

type Opening = Shared<LocalBoxFuture<'static, Result<(), StoreError>>>;
#[derive(Default)]
struct State {
    pool: Option<Rc<OpfsSAHPoolUtil>>,
    opening: Option<Opening>,
    leases: usize,
}
thread_local! {
    static STATE: RefCell<State> = RefCell::new(State::default());
}

struct Waiter(Option<Opening>);
impl Drop for Waiter {
    fn drop(&mut self) {
        if let Some(opening) = self.0.take() {
            let cleanup = async move {
                let _ = opening.await;
                let _ = pause_if_idle();
            };
            if let Some(context) = current_context() {
                let _ = context.defer_cleanup(cleanup);
            } else {
                drop(rt::spawn(cleanup));
            }
        }
    }
}

pub(crate) struct Lease(bool);
impl Lease {
    pub(crate) async fn acquire() -> Result<Self, StoreError> {
        STATE.with(|state| state.borrow_mut().leases += 1);
        let lease = Self(true);
        let opening = STATE.with(|state| {
            let mut state = state.borrow_mut();
            if let Some(opening) = &state.opening {
                return Some(opening.clone());
            }
            if state.pool.as_ref().is_some_and(|pool| !pool.is_paused()) {
                return None;
            }
            let pool = state.pool.clone();
            let task = rt::spawn(async move {
                let result = install_or_resume(pool).await;
                STATE.with(|state| {
                    let mut state = state.borrow_mut();
                    state.opening = None;
                    match result {
                        Ok(pool) => {
                            state.pool = Some(pool);
                            Ok(())
                        }
                        Err(error) => Err(error),
                    }
                })
            });
            let opening = (Box::pin(async move {
                task.wait().await.map_err(|_| StoreError::BrowserStorage)?
            }) as LocalBoxFuture<'static, Result<(), StoreError>>)
                .shared();
            state.opening = Some(opening.clone());
            Some(opening)
        });
        if let Some(opening) = opening {
            let mut waiter = Waiter(Some(opening.clone()));
            let result = opening.await;
            waiter.0 = None;
            result?;
        }
        Ok(lease)
    }

    pub(crate) fn release(mut self) -> Result<(), StoreError> {
        self.0 = false;
        STATE.with(|state| state.borrow_mut().leases -= 1);
        pause_if_idle()
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if self.0 {
            STATE.with(|state| state.borrow_mut().leases -= 1);
            let _ = pause_if_idle();
        }
    }
}

async fn install_or_resume(
    pool: Option<Rc<OpfsSAHPoolUtil>>,
) -> Result<Rc<OpfsSAHPoolUtil>, StoreError> {
    for attempt in 0..=4 {
        let result = if let Some(pool) = &pool {
            pool.unpause_vfs().await.map(|()| Rc::clone(pool))
        } else {
            let config = OpfsSAHPoolCfg {
                directory: ".weft-demo-sqlite".into(),
                ..Default::default()
            };
            install::<WasmOsCallback>(&config, true).await.map(Rc::new)
        };
        match result {
            Ok(pool) => return Ok(pool),
            Err(error) => {
                let busy = matches!(&error, OpfsSAHError::CreateSyncAccessHandle(cause)
                    if js_sys::Reflect::get(cause, &"name".into()).ok()
                        .and_then(|name| name.as_string()).as_deref() == Some("NoModificationAllowedError"));
                // The browser may release the file lock shortly after a tab is destroyed; retry only this transient failure.
                if busy && attempt < 4 {
                    rt::sleep(Duration::from_millis(100 << attempt)).await;
                } else {
                    return Err(StoreError::BrowserStorage);
                }
            }
        }
    }
    Err(StoreError::BrowserStorage)
}

fn pause_if_idle() -> Result<(), StoreError> {
    STATE.with(|state| {
        let state = state.borrow();
        if state.leases == 0 && state.opening.is_none() {
            if let Some(pool) = &state.pool {
                pool.pause_vfs().map_err(|_| StoreError::BrowserStorage)?;
            }
        }
        Ok(())
    })
}
