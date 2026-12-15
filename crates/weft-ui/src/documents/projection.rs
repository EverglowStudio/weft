//! Admission retains only local revisions, never document contents or a second UI frame.
use super::{
    Command, DocumentField, Intent, ItemBodyAvailability, ItemBodySnapshot, ItemDocumentUiState,
    UiError, UiPhase,
    observe::{Channel, Update},
    saves::{Child, Views},
    validate_document,
};
use rust_state::{Context, Feature, Input, Store};
use std::convert::Infallible;

#[derive(Clone, Default, PartialEq, Eq)]
enum Observation {
    #[default]
    Connecting,
    Ready,
    Failed {
        error: UiError,
        exhausted: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Revision {
    peer: Option<u64>,
    head: u64,
}

impl From<&ItemBodySnapshot> for Revision {
    fn from(value: &ItemBodySnapshot) -> Self {
        Self {
            peer: value.state.peer_id,
            head: value.state.head,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Signal {
    Metadata(u64),
    Body(Revision),
    Acknowledged(Revision),
    Failed {
        channel: Channel,
        error: UiError,
        exhausted: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Replace;

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Watches {
    metadata: Observation,
    body: Observation,
    head: u64,
    revision: Option<Revision>,
}

impl Watches {
    pub fn opened(head: u64) -> Self {
        Self {
            head,
            ..Self::default()
        }
    }

    fn error<'a>(
        &'a self,
        title: Option<&'a UiError>,
        body: Option<&'a UiError>,
    ) -> Option<&'a UiError> {
        if let Some(save) = title.or(body) {
            return Some(save);
        }
        match (&self.metadata, &self.body) {
            (Observation::Failed { error, .. }, _) | (_, Observation::Failed { error, .. }) => {
                Some(error)
            }
            _ => None,
        }
    }
}

impl Feature for Watches {
    const SCHEMA: &'static str = "weft.document.watches.v2";
    type Intent = Signal;
    type Reply = Infallible;
    type Work = Infallible;
    type Fact = Replace;
    type View = UiPhase;
    type Metric = Infallible;

    fn view(&self) -> UiPhase {
        use Observation::{Connecting, Failed, Ready};
        match (&self.metadata, &self.body) {
            (
                Failed {
                    exhausted: true, ..
                },
                _,
            )
            | (
                _,
                Failed {
                    exhausted: true, ..
                },
            ) => UiPhase::Disconnected,
            (Failed { .. }, _) | (_, Failed { .. }) => UiPhase::Reconnecting,
            (Connecting, _) | (_, Connecting) => UiPhase::Connecting,
            (Ready, Ready) => UiPhase::Ready,
        }
    }

    fn reduce(&mut self, input: &Input<Signal, Infallible>, cx: &mut Context<Infallible, Replace>) {
        let signal = match input {
            Input::Send(signal) => signal,
            Input::Receive { reply, .. } => match *reply {},
        };
        match signal {
            Signal::Metadata(head) => {
                self.metadata = Observation::Ready;
                if *head >= self.head {
                    self.head = *head;
                    cx.fact(Replace);
                }
            }
            Signal::Body(next) | Signal::Acknowledged(next) => {
                let observed = matches!(signal, Signal::Body(_));
                if observed {
                    self.body = Observation::Ready;
                }
                // Only the watch can establish a new journal incarnation.
                if let Some(old) = self.revision {
                    if old.peer == next.peer {
                        if next.head < old.head {
                            return;
                        }
                    } else if !observed {
                        return;
                    }
                }
                self.revision = Some(*next);
                cx.fact(Replace);
            }
            Signal::Failed {
                channel,
                error,
                exhausted,
            } => {
                let status = match channel {
                    Channel::Metadata => &mut self.metadata,
                    Channel::Body => &mut self.body,
                };
                *status = Observation::Failed {
                    error: error.clone(),
                    exhausted: *exhausted,
                };
            }
        }
    }
}

impl ItemDocumentUiState {
    pub(super) fn observe(&mut self, watches: &mut Store<Watches>, update: Update) {
        let signal = match &update {
            Update::Metadata(value) => Signal::Metadata(value.state.head),
            Update::Body(value) => Signal::Body(value.into()),
            Update::Failed {
                channel,
                error,
                exhausted,
            } => Signal::Failed {
                channel: *channel,
                error: error.clone(),
                exhausted: *exhausted,
            },
        };
        let transition = watches.send(signal);
        self.phase = transition.view;
        if !transition.step.facts.is_empty() {
            match update {
                Update::Metadata(value) => self.metadata = Some(value),
                Update::Body(value) => self.body = Some(value),
                Update::Failed { .. } => unreachable!(),
            }
        }
    }

    pub(super) fn acknowledge(&mut self, watches: &mut Store<Watches>, value: &ItemBodySnapshot) {
        if !watches
            .send(Signal::Acknowledged(value.into()))
            .step
            .facts
            .is_empty()
        {
            self.body = Some(value.clone());
        }
    }

    pub(super) fn project(&mut self, child: Child, views: &Views, watches: &Watches) {
        let ready = self.phase == UiPhase::Ready;
        let can_title = self.restriction(false).is_none();
        let can_body = self.restriction(true).is_none();
        self.title_save = views[DocumentField::Title as usize].for_child(child, ready, can_title);
        self.body_save = views[DocumentField::Body as usize].for_child(child, ready, can_body);
        self.sequence += 1;
        self.error = watches
            .error(
                self.title_save.error.as_ref(),
                self.body_save.error.as_ref(),
            )
            .cloned();
    }

    fn restriction(&self, body: bool) -> Option<UiError> {
        let Some(metadata) = &self.metadata else {
            return Some(UiError::new("Unavailable", "尚未观察到 Item 元数据"));
        };
        if let Err(error) = validate_document(metadata, &self.key) {
            return Some(error);
        }
        if body
            && !self.body.as_ref().is_some_and(|v| {
                v.state.availability == ItemBodyAvailability::Ready && v.text.is_some()
            })
        {
            return Some(UiError::new("FailedPrecondition", "Item 正文尚未初始化"));
        }
        None
    }

    pub(super) fn submission(
        &self,
        child: Child,
        field: DocumentField,
        command: Command,
        cancelled: bool,
    ) -> Intent {
        let version = match field {
            DocumentField::Title => self
                .metadata
                .as_ref()
                .map(|v| v.state.applied_version.clone()),
            DocumentField::Body => self.body.as_ref().map(|v| v.state.applied_version.clone()),
        };
        Intent::Submit {
            child,
            field,
            command,
            version,
            restriction: self.restriction(field == DocumentField::Body),
            cancelled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;
    use std::num::NonZeroUsize;

    #[test]
    fn readiness_and_recovery_require_both_watches() {
        let mut watches = TestStore::new(Watches::opened(4), UiPhase::Connecting);
        let body = Revision {
            peer: Some(1),
            head: 5,
        };
        watches.send(Signal::Body(body), |e| {
            e.state.body = Observation::Ready;
            e.state.revision = Some(body);
            e.fact(Replace);
        });
        // A stale heartbeat restores connectivity without replacing a newer snapshot.
        watches.send(Signal::Metadata(3), |e| {
            e.state.metadata = Observation::Ready;
            *e.view = UiPhase::Ready;
        });
        let metadata = UiError::new("Unavailable", "metadata watch ended");
        let body = UiError::new("Unavailable", "body watch ended");
        watches.send(
            Signal::Failed {
                channel: Channel::Metadata,
                error: metadata.clone(),
                exhausted: false,
            },
            |e| {
                e.state.metadata = Observation::Failed {
                    error: metadata,
                    exhausted: false,
                };
                *e.view = UiPhase::Reconnecting;
            },
        );
        watches.send(
            Signal::Failed {
                channel: Channel::Body,
                error: body.clone(),
                exhausted: true,
            },
            |e| {
                e.state.body = Observation::Failed {
                    error: body,
                    exhausted: true,
                };
                *e.view = UiPhase::Disconnected;
            },
        );
        watches.send(Signal::Metadata(6), |e| {
            e.state.metadata = Observation::Ready;
            e.state.head = 6;
            e.fact(Replace);
        });
        watches.finish();
    }

    #[test]
    fn save_errors_survive_simultaneous_watch_failures() {
        let title = Some(UiError::new("Conflict", "title"));
        let body = Some(UiError::new("Conflict", "body"));
        let failed = |label| Observation::Failed {
            error: UiError::new("Unavailable", label),
            exhausted: true,
        };
        let mut watches = Watches {
            metadata: failed("metadata"),
            body: failed("text"),
            ..Watches::default()
        };
        assert_eq!(watches.error(title.as_ref(), body.as_ref()), title.as_ref());
        assert_eq!(watches.error(None, body.as_ref()), body.as_ref());
        assert_eq!(watches.error(None, None).unwrap().message, "metadata");
        watches.metadata = Observation::Ready;
        assert_eq!(watches.error(None, None).unwrap().message, "text");
    }

    #[test]
    fn late_receipts_neither_rewind_a_body_nor_reopen_a_replaced_peer() {
        let revision = |peer, head| Revision {
            peer: Some(peer),
            head,
        };
        let tape = TestStore::record(
            Watches::default(),
            UiPhase::Connecting,
            NonZeroUsize::new(10).unwrap(),
            |s| {
                s.send(Signal::Body(revision(2, 8)), |e| {
                    e.state.body = Observation::Ready;
                    e.state.revision = Some(revision(2, 8));
                    e.fact(Replace);
                });
                s.send(Signal::Acknowledged(revision(2, 7)), |_| {});
                s.send(Signal::Acknowledged(revision(2, 9)), |e| {
                    e.state.revision = Some(revision(2, 9));
                    e.fact(Replace);
                });
                s.send(Signal::Body(revision(2, 8)), |_| {});
                s.send(Signal::Body(revision(3, 1)), |e| {
                    e.state.revision = Some(revision(3, 1));
                    e.fact(Replace);
                });
                s.send(Signal::Acknowledged(revision(2, 10)), |_| {});
            },
        );
        assert!(tape.replay().unwrap().revision == Some(revision(3, 1)));
    }
}
