use crate::*;
use buffa::Message;

pub fn check_control(value: &impl Message) -> Result<(), ConnectError> {
    match value.try_encoded_len() {
        Ok(size) if size as usize <= MAX_CONTROL_BYTES => Ok(()),
        _ => Err(ConnectError::resource_exhausted(
            "plugin control message exceeds 1 MiB",
        )),
    }
}

pub fn check_invocation(value: &Invocation) -> Result<(), ConnectError> {
    if value.request_id.is_empty() || value.request_id.len() > 256 || value.attempt == 0 {
        return Err(ConnectError::invalid_argument(
            "request ID and nonzero attempt required",
        ));
    }
    Ok(())
}

pub fn check_manifest(value: &Manifest) -> Result<(), ConnectError> {
    check_control(value)?;
    if value.protocol_version != PROTOCOL_VERSION {
        return Err(ConnectError::failed_precondition(
            "unsupported plugin protocol version",
        ));
    }
    if value.plugin_id.is_empty()
        || value.plugin_id.len() > 256
        || value.artifact.is_empty()
        || value.artifact.len() > 256
        || value.instance_id.is_empty()
        || value.instance_id.len() > 256
        || value.capabilities.is_empty()
        || value.capabilities.len() > 4
    {
        return Err(ConnectError::invalid_argument("invalid plugin manifest"));
    }
    if value.metadata.len() > MAX_MANIFEST_METADATA_BYTES {
        return Err(ConnectError::resource_exhausted(
            "plugin manifest metadata exceeds 16 KiB",
        ));
    }
    if !value.metadata.is_empty() && std::str::from_utf8(&value.metadata).is_err() {
        return Err(ConnectError::invalid_argument(
            "invalid plugin manifest metadata",
        ));
    }
    for (index, capability) in value.capabilities.iter().enumerate() {
        if !matches!(
            capability.as_str(),
            "discover" | "resolve" | "read" | "action"
        ) || value.capabilities[..index].contains(capability)
        {
            return Err(ConnectError::invalid_argument("invalid plugin capability"));
        }
    }
    Ok(())
}

pub fn check_action_request(value: &ActionRequest) -> Result<(), ConnectError> {
    check_control(value)?;
    if value.action.is_empty() || value.action.len() > MAX_ACTION_NAME_BYTES {
        return Err(ConnectError::invalid_argument("invalid plugin action name"));
    }
    Ok(())
}

pub fn check_action_response(value: &ActionResponse) -> Result<(), ConnectError> {
    check_control(value)
}

pub fn check_target(value: &Target) -> Result<(), ConnectError> {
    check_control(value)?;
    if value.id.is_empty() || value.id.len() > 4096 {
        return Err(ConnectError::invalid_argument(
            "invalid provider target identity",
        ));
    }
    Ok(())
}

pub fn check_page(value: &DiscoverResponse, limit: u32) -> Result<(), ConnectError> {
    check_control(value)?;
    if limit == 0 || limit as usize > MAX_PAGE_RECORDS || value.targets.len() > limit as usize {
        return Err(ConnectError::resource_exhausted(
            "plugin discovery page exceeds requested limit",
        ));
    }
    for target in &value.targets {
        check_target(target)?;
    }
    Ok(())
}

/// Validates a complete read, including range accounting and terminal framing.
/// Stream completion is a transport result, never a durable ingest receipt.
pub struct ReadValidator {
    invocation: Invocation,
    sequence: u64,
    offset: u64,
    end: Option<u64>,
    complete: bool,
    progress: ProgressValidator,
}

impl ReadValidator {
    pub fn new(request: &ReadRequest) -> Result<Self, ConnectError> {
        check_control(request)?;
        let invocation = request
            .invocation
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("invocation required"))?;
        check_invocation(invocation)?;
        let target = request
            .target
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("target required"))?;
        check_target(target)?;
        if target.directory
            || target.version.is_empty()
            || target.size.is_some_and(|size| request.offset > size)
        {
            return Err(ConnectError::invalid_argument(
                "read requires a pinned file version and valid range",
            ));
        }
        let end = match request.length {
            Some(length) => Some(
                request
                    .offset
                    .checked_add(length)
                    .ok_or_else(|| ConnectError::out_of_range("read range overflow"))?,
            ),
            None => target.size,
        };
        if end.zip(target.size).is_some_and(|(end, size)| end > size) {
            return Err(ConnectError::out_of_range("read range exceeds target size"));
        }
        Ok(Self {
            invocation: invocation.clone(),
            sequence: 0,
            offset: request.offset,
            end,
            complete: false,
            progress: ProgressValidator::default(),
        })
    }

    pub fn accept(&mut self, frame: &ReadFrame) -> Result<(), ConnectError> {
        check_control(frame)?;
        check_echo(frame.invocation.as_option(), &self.invocation)?;
        if self.complete
            || self.sequence.checked_add(1) != Some(frame.sequence)
            || frame.offset != self.offset
        {
            return Err(ConnectError::data_loss(
                "invalid plugin frame order or offset",
            ));
        }
        let alternatives = usize::from(!frame.data.is_empty())
            + usize::from(frame.progress.is_set())
            + usize::from(frame.complete);
        if alternatives != 1 || frame.data.len() > MAX_CHUNK_BYTES {
            return Err(ConnectError::resource_exhausted(
                "invalid plugin frame payload or chunk bound",
            ));
        }
        let next = self
            .offset
            .checked_add(frame.data.len() as u64)
            .ok_or_else(|| ConnectError::out_of_range("read offset overflow"))?;
        if self
            .end
            .is_some_and(|end| next > end || (frame.complete && next != end))
        {
            return Err(ConnectError::data_loss(
                "plugin returned an incomplete or excessive range",
            ));
        }
        if let Some(progress) = frame.progress.as_option() {
            self.progress.accept(progress)?;
            check_progress_frame(
                &ProgressFrame {
                    invocation: frame.invocation.clone(),
                    sequence: frame.sequence,
                    progress: frame.progress.clone(),
                    ..Default::default()
                },
                &self.invocation,
            )?;
        }
        self.sequence = frame.sequence;
        self.offset = next;
        self.complete = frame.complete;
        Ok(())
    }

    pub fn finish(&self) -> Result<(), ConnectError> {
        if self.complete {
            Ok(())
        } else {
            Err(ConnectError::data_loss(
                "plugin stream ended without completion",
            ))
        }
    }
}

pub fn check_echo(actual: Option<&Invocation>, expected: &Invocation) -> Result<(), ConnectError> {
    if actual.is_none_or(|actual| {
        actual.request_id != expected.request_id
            || actual.attempt != expected.attempt
            || actual.lease_id != expected.lease_id
            || actual.instance_id != expected.instance_id
    }) {
        return Err(ConnectError::aborted("stale or mismatched plugin attempt"));
    }
    Ok(())
}
