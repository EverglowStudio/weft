//! Lossless typed protobuf conversion. Missing required fields are errors.
use crate::{api as p, *};

pub(crate) trait Wire: Sized {
    type Message;
    fn encode(self) -> Self::Message;
    fn decode(message: Self::Message) -> Result<Self>;
}

trait Field: Sized {
    type Message;
    fn put(self) -> Self::Message;
    fn get(value: Self::Message) -> Result<Self>;
}

fn missing() -> MountError {
    MountError::invalid("missing or invalid mount protocol field")
}

macro_rules! scalar {
    ($($t:ty),* $(,)?) => { $(impl Field for $t {
        type Message = Self;
        fn put(self) -> Self { self }
        fn get(value: Self) -> Result<Self> { Ok(value) }
    })* };
}
scalar!(
    String,
    u32,
    u64,
    i64,
    bool,
    Vec<u8>,
    Vec<u64>,
    Vec<String>,
    Option<String>,
    Option<u32>,
    Option<u64>,
    Option<i64>
);

macro_rules! message_field {
    ($t:ty) => {
        impl Field for $t {
            // The frozen, non-recursive mount messages use buffa's generated
            // Inline storage; MessageField<T>'s handwritten default is Box<T>.
            type Message = buffa::MessageField<
                <Self as Wire>::Message,
                buffa::Inline<<Self as Wire>::Message>,
            >;
            fn put(self) -> Self::Message {
                self.encode().into()
            }
            fn get(value: Self::Message) -> Result<Self> {
                Self::decode(value.into_option().ok_or_else(missing)?)
            }
        }
        impl Field for Option<$t> {
            type Message =
                buffa::MessageField<<$t as Wire>::Message, buffa::Inline<<$t as Wire>::Message>>;
            fn put(self) -> Self::Message {
                self.map(Wire::encode).into()
            }
            fn get(value: Self::Message) -> Result<Self> {
                value.into_option().map(<$t>::decode).transpose()
            }
        }
    };
}

macro_rules! record {
    ($t:ident { $($field:ident),* $(,)? }) => {
        impl Wire for $t {
            type Message = p::$t;
            fn encode(self) -> Self::Message {
                p::$t { $($field: self.$field.put(),)* ..Default::default() }
            }
            fn decode(value: Self::Message) -> Result<Self> {
                Ok(Self { $($field: Field::get(value.$field)?,)* })
            }
        }
        message_field!($t);
    };
}

macro_rules! enumeration {
    ($t:ident { $($variant:ident = $number:literal),* $(,)? }) => {
        impl Field for $t {
            type Message = buffa::EnumValue<p::$t>;
            fn put(self) -> Self::Message {
                let number: i32 = match self { $(Self::$variant => $number,)* };
                number.into()
            }
            fn get(value: Self::Message) -> Result<Self> {
                match value.to_i32() { $($number => Ok(Self::$variant),)* _ => Err(missing()) }
            }
        }
    };
}
enumeration!(FailureCode {
    InvalidArgument=1, NotFound=2, AlreadyExists=3, NotDirectory=4, IsDirectory=5,
    NotEmpty=6, PermissionDenied=7, NoAttribute=8, TooLarge=9, NoSpace=10,
    Capacity=11, Conflict=12, Stale=13, Closed=14, Unavailable=15,
    DeadlineExceeded=16, ReplyLost=17, Io=18, Internal=19, Unsupported=20,
    NameTooLong=21, InvalidDirectoryCookie=22,
});
enumeration!(EntryKind { File=1, Directory=2, CycleLink=3, GenerationLink=4 });
enumeration!(XattrPolicy { Upsert=1, Create=2, Replace=3, Delete=4 });
enumeration!(OpenMode { Read=1, Write=2 });
enumeration!(CallbackDirection { Forward=1, Revert=2 });

impl Wire for MountError {
    type Message = p::Failure;
    fn encode(self) -> Self::Message {
        // Resource diagnostics are local to the native bridge. Connect carries
        // only the original business code and bounded message in either direction.
        let Self::Failure { code, message, .. } = self;
        p::Failure {
            code: code.put(),
            message,
            ..Default::default()
        }
    }
    fn decode(value: Self::Message) -> Result<Self> {
        Ok(Self::new(Field::get(value.code)?, value.message))
    }
}
message_field!(MountError);
record!(MountSession {
    mount_id,
    session_id
});
record!(ExtensionProcess {
    pid,
    start_identity,
    launch_nonce
});
record!(BootstrapRequest { mount_id, process });
record!(AttachRequest {
    mount_id,
    path,
    process
});
record!(VolumeStatistics {
    block_size,
    total_bytes,
    free_bytes,
    available_bytes,
    total_files,
    free_files
});
record!(ItemFile {
    hash,
    size,
    media_type
});
record!(ItemIdentity {
    occurrence_id,
    file_id
});
record!(Entry {
    occurrence_id,
    file_id,
    parent,
    entry_id,
    canonical_item_id,
    name,
    kind,
    file,
    link_target,
    revision,
    content_revision,
    present
});
record!(Attributes {
    mode,
    uid,
    gid,
    flags,
    size,
    allocated_size,
    link_count,
    access_time_ns,
    modify_time_ns,
    change_time_ns,
    birth_time_ns,
    added_time_ns,
    backup_time_ns
});
record!(Snapshot {
    entry,
    attributes,
    parent_file_id,
    native_incarnation,
    sequence,
    retain_id
});
record!(AttributeUpdate {
    mode,
    uid,
    gid,
    flags,
    size,
    access_time_ns,
    modify_time_ns,
    birth_time_ns,
    added_time_ns,
    backup_time_ns
});
record!(MountInfo {
    session,
    root,
    volume_uuid,
    volume_name,
    statistics
});
record!(ItemRequest {
    session,
    item,
    native_incarnation
});
record!(ReclaimRequest { target, retain_id });
record!(LookupRequest { target, name });
record!(PageRequest {
    target,
    through,
    limit,
    lease_id,
    include_dots
});
record!(BeginDirectoryRequest { target, lease_id });
record!(DirectoryLease {
    lease_id,
    generation
});
record!(EndDirectoryRequest { session, lease_id });
record!(WatchLiveDirectoriesRequest { session, after });
record!(LiveDirectoryChanges {
    revision,
    roots,
    first_alias
});
impl Field for Vec<Snapshot> {
    type Message = Vec<p::Snapshot>;
    fn put(self) -> Self::Message {
        self.into_iter().map(Wire::encode).collect()
    }
    fn get(value: Self::Message) -> Result<Self> {
        if value.len() > MAX_PAGE_ENTRIES as usize {
            return Err(missing());
        }
        value.into_iter().map(Snapshot::decode).collect()
    }
}
record!(DirectoryDots { current, parent });
record!(DirectoryPage {
    entries,
    through,
    has_more,
    dots
});
record!(SetAttributesRequest {
    target,
    operation_id,
    update
});
record!(XattrRequest { target, name });
record!(SetXattrRequest {
    target,
    operation_id,
    name,
    value,
    policy
});
record!(OpenRequest {
    target,
    handle_id,
    mode
});
record!(HandleRequest { session, handle_id });
record!(OpenedHandle {
    handle_id,
    immutable_reader,
    snapshot
});
record!(ReadRequest {
    handle,
    offset,
    length
});
record!(ReadResult { data, snapshot });
record!(WriteRequest {
    handle,
    operation_id,
    offset,
    data
});
record!(WriteResult { written, snapshot });
record!(TruncateRequest {
    handle,
    operation_id,
    size
});
record!(CreateRequest {
    session,
    operation_id,
    parent,
    name,
    kind,
    attributes
});
record!(EntryStamp {
    occurrence_id,
    revision
});
record!(RenameRequest {
    session,
    operation_id,
    source,
    destination_parent,
    name,
    replace
});
record!(RemoveRequest {
    session,
    operation_id,
    expected
});
record!(CallbackTicket {
    session_id,
    operation_id,
    step,
    direction
});
record!(CaptureCallbackRequest { session, actual });
record!(CallbackTicketRequest {
    session,
    operation_id
});
record!(BeginCallbackRequest {
    session,
    reply_id,
    ticket,
    actual
});
record!(PublicationReceipt {
    operation_id,
    occurrence_id,
    file_id,
    catalog_revision
});
record!(MutationResult {
    item,
    source_directory,
    destination_directory,
    over_item
});
record!(CompleteCallbackRequest { begin, outcome });

impl Wire for ActualCallback {
    type Message = p::ActualCallback;
    fn encode(self) -> Self::Message {
        use p::actual_callback::Actual;
        let actual = match self {
            Self::Create {
                parent,
                name,
                kind,
                link_target,
            } => Actual::Create(Box::new(p::CallbackCreate {
                parent,
                name,
                kind: kind.put(),
                link_target,
                ..Default::default()
            })),
            Self::Rename {
                file_id,
                native_incarnation,
                source_parent,
                source_name,
                destination_parent,
                destination_name,
                over_file_id,
                over_native_incarnation,
            } => Actual::Rename(Box::new(p::CallbackRename {
                file_id,
                native_incarnation,
                source_parent,
                source_name,
                destination_parent,
                destination_name,
                over_file_id,
                over_native_incarnation,
                ..Default::default()
            })),
            Self::Remove {
                file_id,
                native_incarnation,
                parent,
                name,
            } => Actual::Remove(Box::new(p::CallbackRemove {
                file_id,
                native_incarnation,
                parent,
                name,
                ..Default::default()
            })),
        };
        p::ActualCallback {
            actual: Some(actual),
            ..Default::default()
        }
    }
    fn decode(value: Self::Message) -> Result<Self> {
        use p::actual_callback::Actual;
        Ok(match value.actual.ok_or_else(missing)? {
            Actual::Create(v) => Self::Create {
                parent: v.parent,
                name: v.name,
                kind: Field::get(v.kind)?,
                link_target: v.link_target,
            },
            Actual::Rename(v) => Self::Rename {
                file_id: v.file_id,
                native_incarnation: v.native_incarnation,
                source_parent: v.source_parent,
                source_name: v.source_name,
                destination_parent: v.destination_parent,
                destination_name: v.destination_name,
                over_file_id: v.over_file_id,
                over_native_incarnation: v.over_native_incarnation,
            },
            Actual::Remove(v) => Self::Remove {
                file_id: v.file_id,
                native_incarnation: v.native_incarnation,
                parent: v.parent,
                name: v.name,
            },
        })
    }
}
message_field!(ActualCallback);

impl Wire for CallbackDelivery {
    type Message = p::CallbackDelivery;
    fn encode(self) -> Self::Message {
        use p::callback_delivery::Outcome;
        let outcome = match self {
            Self::Applied {
                entry,
                receipt,
                mutation,
            } => Outcome::Applied(Box::new(p::AppliedDelivery {
                entry: entry.map(|snapshot| *snapshot).put(),
                receipt: receipt.put(),
                mutation: (*mutation).put(),
                ..Default::default()
            })),
            Self::Failed { error } => Outcome::Failed(Box::new(error.encode())),
        };
        p::CallbackDelivery {
            outcome: Some(outcome),
            ..Default::default()
        }
    }
    fn decode(value: Self::Message) -> Result<Self> {
        use p::callback_delivery::Outcome;
        Ok(match value.outcome.ok_or_else(missing)? {
            Outcome::Applied(v) => Self::Applied {
                entry: <Option<Snapshot> as Field>::get(v.entry)?.map(Box::new),
                receipt: Field::get(v.receipt)?,
                mutation: Box::new(Field::get(v.mutation)?),
            },
            Outcome::Failed(v) => Self::Failed {
                error: MountError::decode(*v)?.with_host_origin(),
            },
        })
    }
}
message_field!(CallbackDelivery);

impl Wire for NativeReplyOutcome {
    type Message = p::NativeReplyOutcome;
    fn encode(self) -> Self::Message {
        use p::native_reply_outcome::Outcome;
        p::NativeReplyOutcome {
            outcome: Some(match self {
                Self::Replied => Outcome::Replied(true),
                Self::Failed { error } => Outcome::Failed(Box::new(error.encode())),
            }),
            ..Default::default()
        }
    }
    fn decode(value: Self::Message) -> Result<Self> {
        use p::native_reply_outcome::Outcome;
        match value.outcome.ok_or_else(missing)? {
            Outcome::Replied(true) => Ok(Self::Replied),
            Outcome::Failed(v) => Ok(Self::Failed {
                error: MountError::decode(*v)?,
            }),
            Outcome::Replied(false) => Err(missing()),
        }
    }
}
message_field!(NativeReplyOutcome);

impl Wire for String {
    type Message = p::MountKey;
    fn encode(self) -> Self::Message {
        p::MountKey {
            mount_id: self,
            ..Default::default()
        }
    }
    fn decode(value: Self::Message) -> Result<Self> {
        Ok(value.mount_id)
    }
}

pub(crate) trait Reply: Sized {
    type Output;
    fn pack(result: Result<Self::Output>) -> Self;
    fn unpack(self) -> Result<Self::Output>;
}
macro_rules! reply {
    ($p:ident, $t:ty) => {
        impl Reply for p::$p {
            type Output = $t;
            fn pack(result: Result<Self::Output>) -> Self {
                match result {
                    Ok(value) => Self {
                        value: value.put(),
                        ..Default::default()
                    },
                    Err(error) => Self {
                        error: error.put(),
                        ..Default::default()
                    },
                }
            }
            fn unpack(self) -> Result<Self::Output> {
                if let Some(error) = self.error.into_option() {
                    return Err(MountError::decode(error)?.with_host_origin());
                }
                Field::get(self.value)
            }
        }
    };
}
reply!(SnapshotReply, Snapshot);
reply!(MountInfoReply, MountInfo);
reply!(StatisticsReply, VolumeStatistics);
reply!(PageReply, DirectoryPage);
reply!(DirectoryLeaseReply, DirectoryLease);
reply!(LiveDirectoryChangesReply, LiveDirectoryChanges);
reply!(OpenReply, OpenedHandle);
reply!(ReadReply, ReadResult);
reply!(WriteReply, WriteResult);
reply!(MutationReply, MutationResult);
reply!(DeliveryReply, CallbackDelivery);
reply!(TicketReply, CallbackTicket);
reply!(OptionalTicketReply, Option<CallbackTicket>);
reply!(StringReply, String);
reply!(BytesReply, Vec<u8>);
reply!(NamesReply, Vec<String>);
impl Reply for p::UnitReply {
    type Output = ();
    fn pack(result: Result<()>) -> Self {
        Self {
            error: result.err().put(),
            ..Default::default()
        }
    }
    fn unpack(self) -> Result<()> {
        match self.error.into_option() {
            Some(e) => Err(MountError::decode(e)?.with_host_origin()),
            None => Ok(()),
        }
    }
}
