use super::{ItemBatchReceipt, ItemDocumentSaveState, ItemDocumentUiOutcome, ItemVersion};
use crate::UiError;
use tokio::sync::oneshot;
use uniffi_core::async_runtime::{BoxFuture, CancellationToken, SendOutsideWasm};
use weft_core::ConnectError;

#[derive(Clone)]
pub(super) struct Edit {
    pub command_id: String,
    pub expected_version: Option<ItemVersion>,
    pub value: String,
}
impl Edit {
    pub fn new(command_id: String, expected_version: Option<ItemVersion>, value: String) -> Self {
        Self {
            command_id,
            expected_version,
            value,
        }
    }
    fn same_request(&self, other: &Self) -> bool {
        // Version order is part of validation: an invalid reordered vector is not an identical retry.
        self.command_id == other.command_id
            && self.expected_version == other.expected_version
            && self.value == other.value
    }
}
pub(super) struct Input<R> {
    pub edit: Edit,
    pub cancel: CancellationToken,
    pub reply: oneshot::Sender<Result<R, UiError>>,
}
pub(super) struct SaveCompletion<R> {
    pub result: Result<R, UiError>,
    pub reply: oneshot::Sender<Result<R, UiError>>,
    retry_unknown: bool,
}

pub(super) fn prepare<R>(
    input: &Input<R>,
    state: &mut ItemDocumentSaveState,
    last_edit: &mut Option<Edit>,
    restriction: Option<UiError>,
) -> Result<bool, UiError> {
    let retry_unknown = state.outcome == ItemDocumentUiOutcome::OutcomeUnknown;
    let identical = last_edit
        .as_ref()
        .is_some_and(|old| old.same_request(&input.edit));
    let rejection = if input.cancel.is_cancelled() {
        Some(UiError::cancelled())
    } else if state.pending != 0 {
        Some(busy())
    } else if retry_unknown && !identical {
        Some(UiError::unknown(
            "上一条提交结果不确定；仅可显式重试原 ID、版本和内容",
        ))
    } else if input.edit.expected_version.is_none() {
        Some(UiError::new("Unavailable", "尚未观察到保存所需的版本"))
    } else if input.edit.command_id.is_empty()
        || input.edit.command_id.len() > 128
        || input.edit.command_id.contains('\0')
    {
        Some(UiError::new(
            "InvalidArgument",
            "命令 ID 须为 1..128 UTF-8 字节且不包含 NUL",
        ))
    } else if !identical {
        restriction
    } else {
        // A receipt may already exist even after deletion. The store checks it before liveness.
        None
    };
    if let Some(error) = rejection {
        if state.pending == 0 && !retry_unknown {
            state.error = Some(error.clone());
            state.outcome = ItemDocumentUiOutcome::Failure;
        }
        return Err(error);
    }
    state.last_command_id = input.edit.command_id.clone();
    state.last_expected_version = input.edit.expected_version.clone();
    *last_edit = Some(input.edit.clone());
    state.last_ack = None;
    if !retry_unknown {
        state.error = None;
        state.outcome = ItemDocumentUiOutcome::Idle;
    }
    state.pending = 1;
    Ok(retry_unknown)
}

pub(super) fn dispatch<R: SendOutsideWasm + 'static>(
    input: Input<R>,
    stop: CancellationToken,
    retry_unknown: bool,
    write: BoxFuture<'static, Result<R, ConnectError>>,
) -> BoxFuture<'static, SaveCompletion<R>> {
    let task = weft_core::spawn(async move {
        tokio::select! { biased;
            _ = stop.cancelled() => Err(interrupted()),
            _ = input.cancel.cancelled() => Err(interrupted()),
            result = write => result.map_err(UiError::write),
        }
    });
    Box::pin(async move {
        // Task completion includes CallContext cancellation/cleanup, before accepting another command.
        let result = task.wait().await.map_err(|_| interrupted()).and_then(|v| v);
        SaveCompletion {
            result,
            reply: input.reply,
            retry_unknown,
        }
    })
}

pub(super) fn finish<R>(
    state: &mut ItemDocumentSaveState,
    done: &SaveCompletion<R>,
    receipt: impl FnOnce(&R) -> &ItemBatchReceipt,
) {
    state.pending = 0;
    match &done.result {
        Ok(value) => {
            state.last_ack = Some(receipt(value).clone());
            state.outcome = ItemDocumentUiOutcome::Acknowledged;
            state.error = None;
        }
        Err(error) => {
            state.outcome = if done.retry_unknown || error.code == "OutcomeUnknown" {
                ItemDocumentUiOutcome::OutcomeUnknown
            } else if error.code == "Conflict" {
                ItemDocumentUiOutcome::Conflict
            } else {
                ItemDocumentUiOutcome::Failure
            };
            state.error = Some(if done.retry_unknown {
                interrupted()
            } else {
                error.clone()
            });
        }
    }
}
pub(super) fn busy() -> UiError {
    UiError::new("ResourceExhausted", "文档保存通道容量已满")
}
fn interrupted() -> UiError {
    UiError::unknown("提交结果不确定；保留原 ID、版本与内容，不自动重发")
}
