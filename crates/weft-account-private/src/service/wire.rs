//! Bounded protobuf conversion; storage remains authoritative for causal state.
use super::*;
use crate::proto::weft::account_private::v1 as pb;
use weft_storage::items::ItemSpaceKey;

fn invalid() -> ConnectError {
    ConnectError::invalid_argument("invalid account-private message")
}
fn uuid(value: &str) -> Result<(), ConnectError> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value) {
        Ok(())
    } else {
        Err(invalid())
    }
}
fn required<T>(value: Option<T>) -> Result<T, ConnectError> {
    value.ok_or_else(invalid)
}
fn scope(value: AccountPrivateScope) -> pb::PrivateScope {
    pb::PrivateScope {
        space: Some(pb::PrivateSpace {
            app_id: value.space.app_id,
            workspace_id: value.space.workspace_id,
            ..Default::default()
        })
        .into(),
        account_id: value.account_id,
        ..Default::default()
    }
}
fn read_scope(value: pb::PrivateScope) -> Result<AccountPrivateScope, ConnectError> {
    uuid(&value.account_id)?;
    let space = required(value.space.into_option())?;
    if [&space.app_id, &space.workspace_id]
        .into_iter()
        .any(|s| s.is_empty() || s.len() > 128 || s.contains('\0'))
    {
        return Err(invalid());
    }
    Ok(AccountPrivateScope {
        space: ItemSpaceKey {
            app_id: space.app_id,
            workspace_id: space.workspace_id,
        },
        account_id: value.account_id,
    })
}
fn binding(value: AccountBinding) -> pb::PrivateBinding {
    pb::PrivateBinding {
        provider: value.provider,
        remote_id: value.remote_id,
        ..Default::default()
    }
}
fn read_binding(value: pb::PrivateBinding) -> AccountBinding {
    AccountBinding {
        provider: value.provider,
        remote_id: value.remote_id,
    }
}
fn cursor(value: PrivateCursor) -> pb::PrivateCursor {
    pb::PrivateCursor {
        epoch: value.epoch,
        position: value.position,
        ..Default::default()
    }
}
fn read_cursor(value: pb::PrivateCursor) -> Result<PrivateCursor, ConnectError> {
    uuid(&value.epoch)?;
    if value.position > i64::MAX as u64 {
        return Err(invalid());
    }
    Ok(PrivateCursor {
        epoch: value.epoch,
        position: value.position,
    })
}
fn dot(value: Dot) -> pb::PrivateDot {
    pb::PrivateDot {
        writer: value.writer,
        counter: value.counter,
        ..Default::default()
    }
}
fn read_dot(value: pb::PrivateDot) -> Result<Dot, ConnectError> {
    if value.counter == 0 || value.counter > i32::MAX as u32 {
        return Err(invalid());
    }
    Ok(Dot {
        writer: value.writer,
        counter: value.counter,
    })
}
fn read_clock(value: Vec<pb::PrivateDot>) -> Result<Clock, ConnectError> {
    if value.len() > MAX_CLOCK_WRITERS {
        return Err(error(PrivateError::Capacity));
    }
    let result = value
        .into_iter()
        .map(read_dot)
        .collect::<Result<Clock, _>>()?;
    if result
        .windows(2)
        .any(|pair| pair[0].writer >= pair[1].writer)
    {
        return Err(invalid());
    }
    Ok(result)
}
fn state(value: PrivateState) -> pb::PrivateState {
    pb::PrivateState {
        scope: Some(scope(value.key.scope)).into(),
        binding: Some(binding(value.binding)).into(),
        resource: value.key.resource,
        clock: value.clock.into_iter().map(dot).collect(),
        delete_clock: value.delete_clock.into_iter().map(dot).collect(),
        candidates: value
            .candidates
            .into_iter()
            .map(|v| pb::PrivateCandidate {
                dot: Some(dot(v.dot)).into(),
                delete_clock_seen: v.delete_clock_seen.into_iter().map(dot).collect(),
                payload: v.payload,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}
fn read_state(value: pb::PrivateState) -> Result<PrivateState, ConnectError> {
    if value.candidates.len() > MAX_CANDIDATES {
        return Err(error(PrivateError::Capacity));
    }
    let candidates = value
        .candidates
        .into_iter()
        .map(|v| {
            if v.payload.len() > MAX_PAYLOAD_BYTES {
                return Err(error(PrivateError::Capacity));
            }
            Ok(Candidate {
                dot: read_dot(required(v.dot.into_option())?)?,
                delete_clock_seen: read_clock(v.delete_clock_seen)?,
                payload: v.payload.to_vec(),
            })
        })
        .collect::<Result<Vec<_>, ConnectError>>()?;
    Ok(PrivateState {
        key: PrivateKey {
            scope: read_scope(required(value.scope.into_option())?)?,
            resource: value.resource,
        },
        binding: read_binding(required(value.binding.into_option())?),
        clock: read_clock(value.clock)?,
        delete_clock: read_clock(value.delete_clock)?,
        candidates,
    })
}

pub(crate) fn page_request(value: PagePrivate) -> pb::PrivatePageRequest {
    pb::PrivatePageRequest {
        scope: Some(scope(value.scope)).into(),
        binding: Some(binding(value.binding)).into(),
        resources: value.resources,
        after: value.after.map(cursor).into(),
        limit: value.limit as u32,
        ..Default::default()
    }
}
impl TryFrom<pb::PrivatePageRequest> for PagePrivate {
    type Error = ConnectError;
    fn try_from(value: pb::PrivatePageRequest) -> Result<Self, Self::Error> {
        if value.limit == 0
            || value.limit as usize > MAX_PAGE_ENTRIES
            || value.resources.is_empty()
            || value.resources.len() > MAX_RESOURCES
        {
            return Err(invalid());
        }
        Ok(Self {
            scope: read_scope(required(value.scope.into_option())?)?,
            binding: read_binding(required(value.binding.into_option())?),
            resources: value.resources,
            after: value.after.into_option().map(read_cursor).transpose()?,
            limit: value.limit as usize,
        })
    }
}
impl From<PrivatePage> for pb::PrivatePage {
    fn from(value: PrivatePage) -> Self {
        Self {
            scope: Some(scope(value.scope)).into(),
            binding: Some(binding(value.binding)).into(),
            entries: value
                .entries
                .into_iter()
                .map(|v| pb::PrivateEntry {
                    state: Some(state(v.state)).into(),
                    position: v.position,
                    digest: v.digest,
                    ..Default::default()
                })
                .collect(),
            through: Some(cursor(value.through)).into(),
            head: Some(cursor(value.head)).into(),
            reset: value.reset,
            has_more: value.has_more,
            ..Default::default()
        }
    }
}
impl TryFrom<pb::PrivatePage> for PrivatePage {
    type Error = ConnectError;
    fn try_from(value: pb::PrivatePage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_PAGE_ENTRIES {
            return Err(error(PrivateError::Capacity));
        }
        let scope = read_scope(required(value.scope.into_option())?)?;
        let binding = read_binding(required(value.binding.into_option())?);
        let through = read_cursor(required(value.through.into_option())?)?;
        let head = read_cursor(required(value.head.into_option())?)?;
        let entries = value
            .entries
            .into_iter()
            .map(|v| {
                Ok(PrivateEntry {
                    state: read_state(required(v.state.into_option())?)?,
                    position: v.position,
                    digest: v.digest,
                })
            })
            .collect::<Result<Vec<_>, ConnectError>>()?;
        if head.epoch != through.epoch
            || through.position > head.position
            || entries.iter().any(|v| {
                v.state.key.scope != scope
                    || v.state.binding != binding
                    || v.position == 0
                    || v.position > through.position
            })
            || entries
                .windows(2)
                .any(|pair| pair[0].position >= pair[1].position)
        {
            return Err(invalid());
        }
        Ok(Self {
            scope,
            binding,
            entries,
            through,
            head,
            reset: value.reset,
            has_more: value.has_more,
        })
    }
}
fn ack(value: PrivateAck) -> pb::PrivateReceipt {
    pb::PrivateReceipt {
        resource: value.key.resource,
        source: Some(cursor(value.cursor)).into(),
        digest: value.digest,
        ..Default::default()
    }
}
fn read_ack(
    value: pb::PrivateReceipt,
    scope: &AccountPrivateScope,
) -> Result<PrivateAck, ConnectError> {
    Ok(PrivateAck {
        key: PrivateKey {
            scope: scope.clone(),
            resource: value.resource,
        },
        cursor: read_cursor(required(value.source.into_option())?)?,
        digest: value.digest,
    })
}
pub(crate) fn receipt(value: PrivateReceiveReceipt) -> pb::PrivateAcceptance {
    pb::PrivateAcceptance {
        receiver_epoch: value.receiver_epoch,
        through: Some(cursor(value.through)).into(),
        receipts: value.acknowledgements.into_iter().map(ack).collect(),
        changed: value.changed,
        ..Default::default()
    }
}
pub(crate) fn read_receipt(
    value: pb::PrivateAcceptance,
    scope: &AccountPrivateScope,
) -> Result<PrivateReceiveReceipt, ConnectError> {
    uuid(&value.receiver_epoch)?;
    if value.receipts.len() > MAX_PAGE_ENTRIES {
        return Err(error(PrivateError::Capacity));
    }
    Ok(PrivateReceiveReceipt {
        receiver_epoch: value.receiver_epoch,
        through: read_cursor(required(value.through.into_option())?)?,
        acknowledgements: value
            .receipts
            .into_iter()
            .map(|v| read_ack(v, scope))
            .collect::<Result<_, _>>()?,
        changed: value.changed,
    })
}
pub(crate) fn ack_request(value: AckPrivate) -> pb::PrivateAckRequest {
    pb::PrivateAckRequest {
        scope: Some(scope(value.scope)).into(),
        binding: Some(binding(value.binding)).into(),
        receipts: value.acknowledgements.into_iter().map(ack).collect(),
        ..Default::default()
    }
}
impl TryFrom<pb::PrivateAckRequest> for AckPrivate {
    type Error = ConnectError;
    fn try_from(value: pb::PrivateAckRequest) -> Result<Self, Self::Error> {
        if value.receipts.len() > MAX_PAGE_ENTRIES {
            return Err(error(PrivateError::Capacity));
        }
        let scope = read_scope(required(value.scope.into_option())?)?;
        Ok(Self {
            binding: read_binding(required(value.binding.into_option())?),
            acknowledgements: value
                .receipts
                .into_iter()
                .map(|v| read_ack(v, &scope))
                .collect::<Result<_, _>>()?,
            scope,
        })
    }
}
pub(crate) fn ack_result(value: Vec<AckOutcome>) -> pb::PrivateAckResult {
    pb::PrivateAckResult {
        current: value
            .into_iter()
            .map(|v| v == AckOutcome::Confirmed)
            .collect(),
        ..Default::default()
    }
}
