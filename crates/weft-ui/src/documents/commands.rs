//! I/O driver. Every job keeps the exact work issued by the store and its typed return path.
use super::{
    Editor, UiError,
    saves::{Command, Intent, Reply, Write, interrupted},
};
use rust_runtime::{BoxFuture, CancellationToken, SendOutsideWasm};
use rust_state::{Effect, Input as Event, TaskId};
use std::sync::Arc;
use tokio::sync::oneshot;
use weft_core::{ConnectError, items::ItemBatchReceipt};

pub(super) struct Input<R> {
    pub command: Command,
    pub cancel: CancellationToken,
    pub reply: oneshot::Sender<Result<R, UiError>>,
}

pub(super) struct SaveCompletion<R> {
    pub result: Result<R, UiError>,
    pub reply: oneshot::Sender<Result<R, UiError>>,
    pub event: Event<Intent, Reply>,
    pub cleanup: Result<(), UiError>,
}

pub(super) fn dispatch<R: SendOutsideWasm + 'static>(
    input: Input<R>,
    stop: CancellationToken,
    editor: Arc<Editor>,
    id: TaskId,
    work: Write,
    write: BoxFuture<'static, Result<R, ConnectError>>,
    receipt: fn(&R) -> &ItemBatchReceipt,
) -> BoxFuture<'static, SaveCompletion<R>> {
    let field = work.field;
    let task = weft_core::spawn(async move {
        let cancel = async {
            tokio::select! {
                _ = stop.cancelled() => {},
                _ = input.cancel.cancelled() => {},
            }
        };
        let mut write = write;
        tokio::select! { biased;
            _ = cancel => {
                let step = editor.dispatch(Event::Send(Intent::Cancel { field, id }));
                match step.effects.as_slice() {
                    [Effect::Cancel { id: retired }] if *retired == id => {
                        drop(write);
                        None
                    }
                    _ => Some(write.await.map_err(UiError::write)),
                }
            }
            result = &mut write => Some(result.map_err(UiError::write)),
        }
    });
    Box::pin(async move {
        // Don't retire a cancelled slot until the runtime has drained CallContext cleanup.
        let outcome = task.wait_outcome().await;
        let (result, event) = match outcome
            .business
            .unwrap_or_else(|_| Some(Err(interrupted())))
        {
            Some(result) => {
                let reply = Reply {
                    write: work,
                    result: result
                        .as_ref()
                        .map(|v| receipt(v).clone())
                        .map_err(Clone::clone),
                };
                (result, Event::Receive { id, reply })
            }
            None => (
                Err(interrupted()),
                Event::Send(Intent::Drained {
                    field: work.field,
                    id,
                }),
            ),
        };
        SaveCompletion {
            result,
            reply: input.reply,
            cleanup: outcome.cleanup.map_err(super::cleanup_error),
            event,
        }
    })
}
