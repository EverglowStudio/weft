//! Relay identities and budgets are independent of application command semantics.

pub const MAX_RELAY_PAYLOAD_BYTES: usize = 256 * 1024;
pub const MAX_RELAY_CONTEXT_BYTES: usize = 16 * 1024;
pub const MAX_RELAY_PAGE_ENTRIES: u32 = 64;
pub const MAX_RELAY_PAGE_BYTES: usize = 1024 * 1024;
pub const MAX_RELAY_COMMANDS: i64 = 100_000;
pub const MAX_RELAY_RETAINED_BYTES: i64 = 256 * 1024 * 1024;
// Covers bounded identities, digest, receipt fields, and wire framing per entry.
pub const RELAY_ENTRY_OVERHEAD: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RelayError {
    #[error("invalid relay identity, digest, or request")]
    InvalidRequest,
    #[error("relay command identity already has different content or target")]
    Conflict,
    #[error("relay command not found for this target")]
    NotFound,
    #[error("relay resource budget exceeded")]
    Capacity,
    #[error("relay schema or stored state is unsupported")]
    Schema,
    #[error("relay database writer epoch is fenced")]
    Fenced,
    #[error("relay database operation failed")]
    Database(#[from] crate::DatabaseError),
    #[error(transparent)]
    Rollback(#[from] crate::ledger::Rollback<RelayError>),
}
impl From<sea_orm::DbErr> for RelayError {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Database(error.into())
    }
}
pub type RelayResult<T> = Result<T, RelayError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayTarget {
    pub app_id: String,
    pub workspace_id: String,
    pub node_id: String,
}
impl RelayTarget {
    pub fn validate(&self) -> RelayResult<()> {
        for value in [&self.app_id, &self.workspace_id, &self.node_id] {
            identifier(value)?;
        }
        Ok(())
    }
}

/// A command ID is unique within app/workspace, and permanently bound to one target and digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayCommand {
    pub target: RelayTarget,
    pub command_id: String,
    pub digest: Vec<u8>,
}
impl RelayCommand {
    pub fn validate(&self) -> RelayResult<()> {
        self.target.validate()?;
        identifier(&self.command_id)?;
        if self.digest.len() != 32 {
            return Err(RelayError::InvalidRequest);
        }
        Ok(())
    }
}

/// Both byte fields are opaque. The relay never deserializes application constraints or commands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayEnvelope {
    pub command: RelayCommand,
    pub context: Vec<u8>,
    pub payload: Vec<u8>,
}
impl RelayEnvelope {
    pub fn new(
        target: RelayTarget,
        command_id: String,
        context: Vec<u8>,
        payload: Vec<u8>,
    ) -> RelayResult<Self> {
        let mut value = Self {
            command: RelayCommand {
                target,
                command_id,
                digest: vec![0; 32],
            },
            context,
            payload,
        };
        value.command.validate()?;
        value.validate_size()?;
        value.command.digest = value.digest();
        Ok(value)
    }
    pub fn validate(&self) -> RelayResult<()> {
        self.command.validate()?;
        self.validate_size()?;
        if self.command.digest != self.digest() {
            return Err(RelayError::InvalidRequest);
        }
        Ok(())
    }
    fn validate_size(&self) -> RelayResult<()> {
        if self.payload.len() > MAX_RELAY_PAYLOAD_BYTES
            || self.context.len() > MAX_RELAY_CONTEXT_BYTES
        {
            return Err(RelayError::Capacity);
        }
        Ok(())
    }
    fn digest(&self) -> Vec<u8> {
        let mut digest = blake3::Hasher::new();
        digest.update(b"weft-relay-envelope-v1");
        for bytes in [
            self.command.target.app_id.as_bytes(),
            self.command.target.workspace_id.as_bytes(),
            self.command.command_id.as_bytes(),
            self.command.target.node_id.as_bytes(),
            &self.context,
            &self.payload,
        ] {
            digest.update(&(bytes.len() as u64).to_le_bytes());
            digest.update(bytes);
        }
        digest.finalize().as_bytes().to_vec()
    }
}

/// Transport facts only: withdrawal stops forwarding, but never proves that execution did not start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayReceipt {
    pub command: RelayCommand,
    /// First durable acceptance, including a withdrawal that arrived before its envelope.
    pub sequence: u64,
    /// Latest deliverable state; a withdrawal always receives a new revision.
    pub revision: u64,
    /// A permanent tombstone, never an application execution result.
    pub withdrawn: bool,
    /// The exact revision acknowledged as durably received by the target.
    pub acknowledged_revision: u64,
}
impl RelayReceipt {
    pub fn state(&self) -> crate::ledger::ReceiptState {
        crate::ledger::ReceiptState {
            sequence: self.sequence as i64,
            revision: self.revision as i64,
            withdrawn: self.withdrawn,
            acknowledged: self.acknowledged_revision as i64,
        }
    }

    pub fn validate(&self) -> RelayResult<()> {
        self.command.validate()?;
        if self.sequence == 0
            || self.sequence > self.revision
            || self.revision > i64::MAX as u64
            || (self.acknowledged_revision != 0
                && self.acknowledged_revision != self.sequence
                && self.acknowledged_revision != self.revision)
            || (!self.withdrawn && self.sequence != self.revision)
        {
            return Err(RelayError::Schema);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayDelivery {
    pub receipt: RelayReceipt,
    pub context: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
}
impl RelayDelivery {
    pub fn validate(&self) -> RelayResult<()> {
        self.receipt.validate()?;
        if self.receipt.acknowledged_revision == self.receipt.revision {
            return Err(RelayError::Schema);
        }
        match (&self.context, &self.payload, self.receipt.withdrawn) {
            (None, None, true) => Ok(()),
            (Some(context), Some(payload), false) => RelayEnvelope {
                command: self.receipt.command.clone(),
                context: context.clone(),
                payload: payload.clone(),
            }
            .validate(),
            _ => Err(RelayError::Schema),
        }
    }
    pub fn bounded_bytes(&self) -> usize {
        RELAY_ENTRY_OVERHEAD
            + self.context.as_ref().map_or(0, Vec::len)
            + self.payload.as_ref().map_or(0, Vec::len)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PullRelay {
    pub target: RelayTarget,
    /// Paging position, not an acknowledgement. Restart at zero to retry unacknowledged deliveries.
    pub after: u64,
    pub limit: u32,
}
impl PullRelay {
    pub fn validate(&self) -> RelayResult<()> {
        self.target.validate()?;
        if self.after > i64::MAX as u64 || !(1..=MAX_RELAY_PAGE_ENTRIES).contains(&self.limit) {
            return Err(RelayError::InvalidRequest);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayPage {
    pub entries: Vec<RelayDelivery>,
    /// Last included revision, or the request's after cursor for an empty page.
    pub through: u64,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcknowledgeRelay {
    pub command: RelayCommand,
    pub revision: u64,
}
impl AcknowledgeRelay {
    pub fn validate(&self) -> RelayResult<()> {
        self.command.validate()?;
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(RelayError::InvalidRequest);
        }
        Ok(())
    }
}

fn identifier(value: &str) -> RelayResult<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    {
        return Err(RelayError::InvalidRequest);
    }
    Ok(())
}
