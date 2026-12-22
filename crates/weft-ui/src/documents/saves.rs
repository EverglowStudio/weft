//! One store per document in a parent session. Pending and uncertain writes are shared.
//! A confirmed receipt belongs only to the child that issued the command.
use super::{
    ItemBatchReceipt, ItemDocumentSaveState, ItemDocumentUiOutcome as Outcome, ItemVersion,
};
use crate::UiError;
use rust_state::{Context, Feature, Input, Step, TaskId};
use std::{collections::BTreeMap, sync::Arc};

pub(super) type Child = u64;

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocumentField {
    Title,
    Body,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DocumentSaveMetric {
    pub field: DocumentField,
    pub outcome: Outcome,
    pub over_one_second: bool,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Edit {
    pub command_id: String,
    pub draft_id: Option<String>,
    pub expected_version: Option<ItemVersion>,
    pub value: Arc<str>,
}

impl Edit {
    pub fn new(command_id: String, expected_version: Option<ItemVersion>, value: String) -> Self {
        Self {
            command_id,
            draft_id: None,
            expected_version,
            value: value.into(),
        }
    }
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Write {
    pub child: Child,
    pub field: DocumentField,
    pub edit: Edit,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Command {
    Save(Edit),
    Draft(Edit),
    Retry,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Intent {
    Submit {
        child: Child,
        field: DocumentField,
        command: Command,
        version: Option<ItemVersion>,
        restriction: Option<UiError>,
        cancelled: bool,
    },
    Cancel {
        field: DocumentField,
        id: TaskId,
    },
    Drained {
        field: DocumentField,
        id: TaskId,
    },
    Leave(Child),
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Reply {
    pub write: Write,
    pub result: Result<ItemBatchReceipt, UiError>,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Fact {
    Rejected(UiError),
    Finished(DocumentSaveMetric),
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
struct Flight {
    id: TaskId,
    write: Write,
    started: u64,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq, Default)]
struct Lane {
    running: Option<Flight>,
    unknown: Option<Edit>,
    completed: BTreeMap<Child, (Option<Edit>, ItemDocumentSaveState)>,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq, Default)]
pub(super) struct Saves {
    lanes: [Lane; 2],
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq, Default)]
pub(super) struct LaneView {
    shared: Option<ItemDocumentSaveState>,
    private: BTreeMap<Child, ItemDocumentSaveState>,
}

impl LaneView {
    pub fn for_child(&self, child: Child, ready: bool, editable: bool) -> ItemDocumentSaveState {
        let mut state = self
            .shared
            .as_ref()
            .or_else(|| self.private.get(&child))
            .cloned()
            .unwrap_or_default();
        state.can_retry = ready && state.pending == 0 && state.outcome == Outcome::OutcomeUnknown;
        state.can_edit = ready && editable && self.shared.is_none();
        state
    }
}

pub(super) type Views = [LaneView; 2];

pub(super) fn busy() -> UiError {
    UiError::new("ResourceExhausted", "文档保存通道容量已满")
}
pub(super) fn interrupted() -> UiError {
    UiError::unknown("提交结果不确定；仅可显式重试原 ID、版本与内容")
}

impl Edit {
    fn state(&self) -> ItemDocumentSaveState {
        ItemDocumentSaveState {
            last_command_id: self.command_id.clone(),
            last_draft_id: self.draft_id.clone(),
            last_expected_version: self.expected_version.clone(),
            ..Default::default()
        }
    }
}

impl Lane {
    fn view(&self) -> LaneView {
        let shared = self
            .unknown
            .as_ref()
            .or_else(|| self.running.as_ref().map(|r| &r.write.edit));
        LaneView {
            shared: shared.map(|edit| {
                let mut state = edit.state();
                state.pending = u32::from(self.running.is_some());
                if self.unknown.is_some() {
                    state.outcome = Outcome::OutcomeUnknown;
                    state.error = Some(interrupted());
                }
                state
            }),
            private: self
                .completed
                .iter()
                .map(|(id, (_, state))| (*id, state.clone()))
                .collect(),
        }
    }

    fn admit(
        &self,
        child: Child,
        command: &Command,
        version: &Option<ItemVersion>,
        restriction: &Option<UiError>,
    ) -> Result<Edit, UiError> {
        if self.running.is_some() {
            return Err(busy());
        }
        let previous = self.unknown.as_ref().or_else(|| {
            self.completed
                .get(&child)
                .and_then(|(edit, _)| edit.as_ref())
        });
        let mut edit = match command {
            Command::Retry => {
                return self
                    .unknown
                    .clone()
                    .ok_or_else(|| UiError::new("FailedPrecondition", "没有待确认的原命令"));
            }
            // New drafts never acknowledge an unknown write. Only an explicit retry can do so.
            Command::Draft(_) if self.unknown.is_some() => return Err(interrupted()),
            Command::Draft(edit) => {
                let mut next = edit.clone();
                if let Some(old) = previous
                    && old.expected_version == edit.expected_version
                    && old.value == edit.value
                {
                    next.command_id.clone_from(&old.command_id);
                }
                next
            }
            Command::Save(edit) => edit.clone(),
        };
        if edit.expected_version.is_none() {
            edit.expected_version = match previous {
                Some(old) if old.command_id == edit.command_id => old.expected_version.clone(),
                _ => version.clone(),
            };
        }
        if self.unknown.is_some() && self.unknown.as_ref() != Some(&edit) {
            return Err(interrupted());
        }
        if edit.expected_version.is_none() {
            return Err(UiError::new("Unavailable", "尚未观察到保存所需的版本"));
        }
        if edit.command_id.is_empty()
            || edit.command_id.len() > 128
            || edit.command_id.contains('\0')
        {
            return Err(UiError::new(
                "InvalidArgument",
                "命令 ID 须为 1..128 UTF-8 字节且不包含 NUL",
            ));
        }
        // A receipt may already exist after deletion. The store checks it before liveness.
        if previous != Some(&edit)
            && let Some(error) = restriction
        {
            return Err(error.clone());
        }
        Ok(edit)
    }

    fn settle(
        &mut self,
        result: &Result<ItemBatchReceipt, UiError>,
        cx: &mut Context<Write, Fact>,
    ) {
        let flight = self.running.take().expect("only live writes can finish");
        let Write { field, child, edit } = flight.write;
        let mut state = edit.state();
        match result {
            Ok(ack) if ack.durable && ack.applied => {
                self.unknown = None;
                state.outcome = Outcome::Acknowledged;
                state.last_ack = Some(ack.clone());
            }
            Err(error) if self.unknown.is_none() && error.code != "OutcomeUnknown" => {
                state.outcome = if error.code == "Conflict" {
                    Outcome::Conflict
                } else {
                    Outcome::Failure
                };
                state.error = Some(error.clone());
            }
            _ => {
                state.outcome = Outcome::OutcomeUnknown;
                self.unknown = Some(edit.clone());
            }
        }
        cx.fact(Fact::Finished(DocumentSaveMetric {
            field,
            outcome: state.outcome,
            over_one_second: cx.now_ms() - flight.started > 1000,
        }));
        if self.unknown.is_none() {
            self.completed.insert(child, (Some(edit), state));
        }
    }
}

impl Saves {
    pub fn has_unknown(&self) -> bool {
        self.lanes.iter().any(|lane| lane.unknown.is_some())
    }

    pub fn needs_recovery(&self) -> bool {
        self.lanes
            .iter()
            .any(|lane| lane.unknown.is_some() || lane.running.is_some())
    }
}

impl Feature for Saves {
    const SCHEMA: &'static str = "weft.document.saves.v2";
    type Intent = Intent;
    type Reply = Reply;
    type Work = Write;
    type Fact = Fact;
    type View = Views;
    type Metric = DocumentSaveMetric;

    fn view(&self) -> Views {
        self.lanes.each_ref().map(Lane::view)
    }

    type ExpectedReply = (Child, DocumentField);

    fn expected(work: &Write) -> Self::ExpectedReply {
        (work.child, work.field)
    }

    fn accepts(&self, id: TaskId, expected: &Self::ExpectedReply, reply: &Reply) -> bool {
        if (reply.write.child, reply.write.field) != *expected {
            return false;
        }
        // The lane already pins the exact version, command and value. Do not
        // duplicate private edit data in the framework's task credential.
        self.lanes[reply.write.field as usize]
            .running
            .as_ref()
            .is_some_and(|flight| flight.id == id && flight.write == reply.write)
    }

    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Context<Write, Fact>) {
        match input {
            Input::Send(Intent::Submit {
                child,
                field,
                command,
                version,
                restriction,
                cancelled,
            }) => {
                let lane = &mut self.lanes[*field as usize];
                if *cancelled {
                    cx.fact(Fact::Rejected(UiError::cancelled()));
                    return;
                }
                match lane.admit(*child, command, version, restriction) {
                    Err(error) => {
                        if lane.running.is_none() && lane.unknown.is_none() {
                            let (_, state) = lane.completed.entry(*child).or_default();
                            state.error = Some(error.clone());
                            state.outcome = Outcome::Failure;
                        }
                        cx.fact(Fact::Rejected(error));
                    }
                    Ok(edit) => {
                        let write = Write {
                            child: *child,
                            field: *field,
                            edit,
                        };
                        lane.running = Some(Flight {
                            id: cx.run(write.clone()),
                            write,
                            started: cx.now_ms(),
                        });
                    }
                }
            }
            Input::Receive { reply, .. } => {
                self.lanes[reply.write.field as usize].settle(&reply.result, cx);
            }
            Input::Send(Intent::Cancel { field, id }) => {
                let lane = &mut self.lanes[*field as usize];
                if lane.running.as_ref().is_some_and(|r| r.id == *id) {
                    // Retire the task before notifying the driver. Its slot stays busy until all
                    // CallContext cleanup has finished, even if the caller already disconnected.
                    cx.drain(*id);
                }
            }
            Input::Send(Intent::Drained { field, id }) => {
                let lane = &mut self.lanes[*field as usize];
                if lane.running.as_ref().is_some_and(|r| r.id == *id) && cx.drained(*id) {
                    lane.settle(&Err(interrupted()), cx);
                }
            }
            Input::Send(Intent::Leave(child)) => {
                for lane in &mut self.lanes {
                    lane.completed.remove(child);
                }
            }
        }
    }

    fn metrics(
        &self,
        _: &Input<Intent, Reply>,
        step: &Step<Write, Fact>,
    ) -> Vec<DocumentSaveMetric> {
        match step.facts.as_slice() {
            [Fact::Finished(event)] => vec![*event],
            _ => vec![],
        }
    }
}

#[cfg(test)]
mod tests;
