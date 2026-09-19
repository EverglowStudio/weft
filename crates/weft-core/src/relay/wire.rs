use super::*;

fn missing() -> ConnectError {
    ConnectError::invalid_argument("required relay field is missing")
}
pub(super) fn malformed() -> ConnectError {
    ConnectError::data_loss("invalid relay response")
}

impl From<RelayTarget> for pb::RelayTarget {
    fn from(value: RelayTarget) -> Self {
        Self {
            app_id: value.app_id,
            workspace_id: value.workspace_id,
            node_id: value.node_id,
            ..Default::default()
        }
    }
}
impl TryFrom<pb::RelayTarget> for RelayTarget {
    type Error = ConnectError;
    fn try_from(value: pb::RelayTarget) -> Result<Self, Self::Error> {
        let result = Self {
            app_id: value.app_id,
            workspace_id: value.workspace_id,
            node_id: value.node_id,
        };
        result.validate().map_err(error)?;
        Ok(result)
    }
}
impl From<RelayCommand> for pb::RelayCommand {
    fn from(value: RelayCommand) -> Self {
        Self {
            target: Some(value.target.into()).into(),
            command_id: value.command_id,
            digest: value.digest.into(),
            ..Default::default()
        }
    }
}
impl TryFrom<pb::RelayCommand> for RelayCommand {
    type Error = ConnectError;
    fn try_from(value: pb::RelayCommand) -> Result<Self, Self::Error> {
        let result = Self {
            target: value.target.into_option().ok_or_else(missing)?.try_into()?,
            command_id: value.command_id,
            digest: value.digest.to_vec(),
        };
        result.validate().map_err(error)?;
        Ok(result)
    }
}
impl From<RelayEnvelope> for pb::RelayEnvelope {
    fn from(value: RelayEnvelope) -> Self {
        Self {
            command: Some(value.command.into()).into(),
            context: value.context.into(),
            payload: value.payload.into(),
            ..Default::default()
        }
    }
}
impl TryFrom<pb::RelayEnvelope> for RelayEnvelope {
    type Error = ConnectError;
    fn try_from(value: pb::RelayEnvelope) -> Result<Self, Self::Error> {
        let result = Self {
            command: value
                .command
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            context: value.context.to_vec(),
            payload: value.payload.to_vec(),
        };
        result.validate().map_err(error)?;
        Ok(result)
    }
}
impl From<RelayReceipt> for pb::RelayReceipt {
    fn from(value: RelayReceipt) -> Self {
        Self {
            command: Some(value.command.into()).into(),
            sequence: value.sequence,
            revision: value.revision,
            withdrawn: value.withdrawn,
            acknowledged_revision: value.acknowledged_revision,
            ..Default::default()
        }
    }
}
impl TryFrom<pb::RelayReceipt> for RelayReceipt {
    type Error = ConnectError;
    fn try_from(value: pb::RelayReceipt) -> Result<Self, Self::Error> {
        let result = Self {
            command: value
                .command
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            sequence: value.sequence,
            revision: value.revision,
            withdrawn: value.withdrawn,
            acknowledged_revision: value.acknowledged_revision,
        };
        result.validate().map_err(|_| malformed())?;
        Ok(result)
    }
}
impl From<PullRelay> for pb::PullRelay {
    fn from(value: PullRelay) -> Self {
        Self {
            target: Some(value.target.into()).into(),
            after: value.after,
            limit: value.limit,
            ..Default::default()
        }
    }
}
impl TryFrom<pb::PullRelay> for PullRelay {
    type Error = ConnectError;
    fn try_from(value: pb::PullRelay) -> Result<Self, Self::Error> {
        let result = Self {
            target: value.target.into_option().ok_or_else(missing)?.try_into()?,
            after: value.after,
            limit: value.limit,
        };
        result.validate().map_err(error)?;
        Ok(result)
    }
}
impl From<AcknowledgeRelay> for pb::AcknowledgeRelay {
    fn from(value: AcknowledgeRelay) -> Self {
        Self {
            command: Some(value.command.into()).into(),
            revision: value.revision,
            ..Default::default()
        }
    }
}
impl TryFrom<pb::AcknowledgeRelay> for AcknowledgeRelay {
    type Error = ConnectError;
    fn try_from(value: pb::AcknowledgeRelay) -> Result<Self, Self::Error> {
        let result = Self {
            command: value
                .command
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            revision: value.revision,
        };
        result.validate().map_err(error)?;
        Ok(result)
    }
}
impl From<RelayPage> for pb::RelayPage {
    fn from(value: RelayPage) -> Self {
        Self {
            entries: value
                .entries
                .into_iter()
                .map(|entry| {
                    let body = match (entry.context, entry.payload) {
                        (Some(context), Some(payload)) => Some(pb::RelayBody {
                            context: context.into(),
                            payload: payload.into(),
                            ..Default::default()
                        }),
                        _ => None,
                    };
                    pb::RelayDelivery {
                        receipt: Some(entry.receipt.into()).into(),
                        body: body.into(),
                        ..Default::default()
                    }
                })
                .collect(),
            through: value.through,
            has_more: value.has_more,
            ..Default::default()
        }
    }
}
impl TryFrom<pb::RelayPage> for RelayPage {
    type Error = ConnectError;
    fn try_from(value: pb::RelayPage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_RELAY_PAGE_ENTRIES as usize {
            return Err(malformed());
        }
        let mut bytes = 0;
        let entries = value
            .entries
            .into_iter()
            .map(|entry| {
                let (context, payload) = match entry.body.into_option() {
                    Some(body) => (Some(body.context.to_vec()), Some(body.payload.to_vec())),
                    None => (None, None),
                };
                let result = RelayDelivery {
                    receipt: entry
                        .receipt
                        .into_option()
                        .ok_or_else(malformed)?
                        .try_into()?,
                    context,
                    payload,
                };
                bytes += result.bounded_bytes();
                if bytes > MAX_RELAY_PAGE_BYTES {
                    return Err(malformed());
                }
                result.validate().map_err(|_| malformed())?;
                Ok(result)
            })
            .collect::<Result<_, ConnectError>>()?;
        Ok(Self {
            entries,
            through: value.through,
            has_more: value.has_more,
        })
    }
}

pub(super) fn check_receipt(
    value: &RelayReceipt,
    expected: &RelayCommand,
) -> Result<(), ConnectError> {
    if &value.command != expected {
        return Err(malformed());
    }
    Ok(())
}
pub(super) fn check_page(value: &RelayPage, request: &PullRelay) -> Result<(), ConnectError> {
    if value.entries.len() > request.limit as usize || (value.has_more && value.entries.is_empty())
    {
        return Err(malformed());
    }
    let mut through = request.after;
    for entry in &value.entries {
        if entry.receipt.command.target != request.target || entry.receipt.revision <= through {
            return Err(malformed());
        }
        through = entry.receipt.revision;
    }
    if through != value.through {
        return Err(malformed());
    }
    Ok(())
}
