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
    if let Some(value) = &value.account_ref
        && !uuid::Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == *value)
    {
        return Err(ConnectError::invalid_argument(
            "account reference requires a canonical nonnil UUID",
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
        || value.capabilities.len() > 3
        || value.max_concurrent_jobs == Some(0)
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
        if !matches!(capability.as_str(), "discover" | "read" | "action")
            || value.capabilities[..index].contains(capability)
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

pub fn check_release_request(request: &ReleaseRequest) -> Result<(), ConnectError> {
    check_control(request)?;
    let invocation = request
        .invocation
        .as_option()
        .ok_or_else(|| ConnectError::invalid_argument("release invocation required"))?;
    check_invocation(invocation)?;
    let target = request
        .target
        .as_option()
        .ok_or_else(|| ConnectError::invalid_argument("release target required"))?;
    check_target(target)?;
    if invocation.discovery_listing
        || target.directory
        || target.release_lease_id == 0
        || target.release_lease_id == invocation.lease_id
    {
        return Err(ConnectError::invalid_argument(
            "release requires a file with a separate Describe lease",
        ));
    }
    Ok(())
}

pub fn check_discovery_support(
    manifest: &Manifest,
    request: &DiscoverRequest,
) -> Result<(), ConnectError> {
    if request.incremental.is_set() && !manifest.incremental_discovery {
        return Err(ConnectError::unimplemented(
            "incremental discovery unavailable",
        ));
    }
    Ok(())
}

pub struct DiscoveryValidator {
    invocation: Invocation,
    limit: usize,
    describe_only: bool,
    incremental: bool,
    sequence: u64,
    cursor: Vec<u8>,
    entry: Option<Target>,
    finished: bool,
}

impl DiscoveryValidator {
    pub fn new(request: &DiscoverRequest) -> Result<Self, ConnectError> {
        check_control(request)?;
        let invocation = request
            .invocation
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("discovery invocation required"))?;
        check_invocation(invocation)?;
        if request.page_size == 0 || request.page_size as usize > MAX_PAGE_RECORDS {
            return Err(ConnectError::invalid_argument(
                "invalid discovery page size",
            ));
        }
        if let Some(incremental) = request.incremental.as_option() {
            use incremental_discovery::Start;
            let invalid_start = match &incremental.start {
                Some(Start::Checkpoint(checkpoint)) => checkpoint.is_empty(),
                Some(Start::Backfill(range)) => range.after.is_empty() || range.through.is_empty(),
                None => false,
            };
            if request.describe_only || invalid_start {
                return Err(ConnectError::invalid_argument(
                    "invalid incremental listing bounds",
                ));
            }
        }
        Ok(Self {
            invocation: invocation.clone(),
            limit: request.page_size as usize,
            describe_only: request.describe_only,
            incremental: request.incremental.is_set(),
            sequence: 0,
            cursor: request.cursor.clone(),
            entry: None,
            finished: false,
        })
    }

    pub fn accept(&mut self, frame: &DiscoveryFrame) -> Result<(), ConnectError> {
        check_control(frame)?;
        check_echo(frame.invocation.as_option(), &self.invocation)?;
        let entry = frame
            .entry
            .as_option()
            .ok_or_else(|| ConnectError::data_loss("discovery entry missing"))?;
        check_target(entry)?;
        if entry.release_lease_id != 0
            && (!self.describe_only
                || entry.directory
                || entry.release_lease_id != self.invocation.lease_id)
        {
            return Err(ConnectError::data_loss("invalid Describe release lease"));
        }
        if (!self.incremental
            && (!frame.candidate_checkpoint.is_empty() || !frame.checkpoints.is_empty()))
            || (self.incremental && !entry.directory)
            || (!frame.r#final && !frame.candidate_checkpoint.is_empty())
        {
            return Err(ConnectError::data_loss(
                "invalid incremental discovery result",
            ));
        }
        if self.finished
            || self.sequence.checked_add(1) != Some(frame.sequence)
            || frame.targets.len() > self.limit
            || self
                .entry
                .as_ref()
                .is_some_and(|previous| previous != entry)
            || frame.r#final != frame.cursor.is_empty()
            || (!frame.r#final && frame.cursor == self.cursor)
            || ((self.describe_only || !entry.directory)
                && (!frame.r#final || !frame.targets.is_empty() || frame.confirmed_skips != 0))
        {
            return Err(ConnectError::data_loss(
                "invalid discovery batch or continuation",
            ));
        }
        for target in &frame.targets {
            check_target(target)?;
            if target.release_lease_id != 0 {
                return Err(ConnectError::data_loss("release lease on listed target"));
            }
        }
        SkipCounts::from_page(frame.confirmed_skips, &frame.skip_counts)?;
        check_target_checkpoints(frame)?;
        if self.entry.is_none() {
            self.entry = Some(entry.clone());
        }
        self.cursor.clone_from(&frame.cursor);
        self.sequence = frame.sequence;
        self.finished = frame.r#final;
        Ok(())
    }

    pub fn finish(&self) -> Result<(), ConnectError> {
        if self.finished {
            Ok(())
        } else {
            Err(ConnectError::data_loss(
                "discovery ended without a final batch",
            ))
        }
    }
}

/// Each boundary attests to one projectable target (file or metadata-bearing work
/// directory) in this page. The provider owns both the position and the opaque
/// resume token; a cursor cannot substitute for it.
pub fn check_target_checkpoints(frame: &DiscoveryFrame) -> Result<(), ConnectError> {
    if frame.checkpoints.len() > frame.targets.len() {
        return Err(ConnectError::data_loss("too many target checkpoints"));
    }
    for (index, boundary) in frame.checkpoints.iter().enumerate() {
        if boundary.checkpoint.is_empty()
            || !frame.targets.iter().any(|target| {
                (!target.directory || !target.public_metadata.is_empty())
                    && target.id == boundary.target_id
            })
            || frame.checkpoints[..index].iter().any(|other| {
                other.target_id == boundary.target_id
                    || (other.position == boundary.position
                        && other.checkpoint != boundary.checkpoint)
            })
        {
            return Err(ConnectError::data_loss("invalid target checkpoint"));
        }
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
            || actual.account_ref != expected.account_ref
    }) {
        return Err(ConnectError::aborted("stale or mismatched plugin attempt"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_marker_belongs_only_to_the_described_file() {
        let invocation = Invocation {
            request_id: "describe".into(),
            attempt: 1,
            lease_id: 7,
            ..Default::default()
        };
        let file = |lease| Target {
            id: "file".into(),
            release_lease_id: lease,
            ..Default::default()
        };
        let directory = |lease| Target {
            directory: true,
            ..file(lease)
        };
        let accept = |describe_only, entry, targets| {
            DiscoveryValidator::new(&DiscoverRequest {
                invocation: Some(invocation.clone()).into(),
                page_size: 1,
                describe_only,
                ..Default::default()
            })
            .unwrap()
            .accept(&DiscoveryFrame {
                invocation: Some(invocation.clone()).into(),
                entry: Some(entry).into(),
                targets,
                r#final: true,
                sequence: 1,
                ..Default::default()
            })
        };
        accept(true, file(7), vec![]).unwrap();
        accept(true, file(0), vec![]).unwrap();
        for invalid in [
            accept(true, file(6), vec![]),
            accept(true, directory(7), vec![]),
            accept(false, file(7), vec![]),
            accept(false, directory(0), vec![file(7)]),
        ] {
            assert_eq!(invalid.unwrap_err().code, ErrorCode::DataLoss);
        }
        let release = |target| {
            check_release_request(&ReleaseRequest {
                invocation: Some(invocation.clone()).into(),
                target: Some(target).into(),
                ..Default::default()
            })
        };
        release(file(6)).unwrap();
        for invalid in [file(0), file(7), directory(6), Target::default()] {
            assert_eq!(
                release(invalid).unwrap_err().code,
                ErrorCode::InvalidArgument
            );
        }
    }

    #[test]
    fn checkpoints_belong_to_files_and_equal_positions_share_one_token() {
        let request = DiscoverRequest {
            invocation: Some(Invocation {
                request_id: "checkpoints".into(),
                attempt: 1,
                ..Default::default()
            })
            .into(),
            target: "root".into(),
            page_size: 3,
            incremental: Some(Default::default()).into(),
            ..Default::default()
        };
        let target = |id: &str, directory| Target {
            id: id.into(),
            display_name: id.into(),
            directory,
            ..Default::default()
        };
        let boundary = |id: &str, token: &[u8]| TargetCheckpoint {
            target_id: id.into(),
            position: u64::MAX,
            checkpoint: token.to_vec(),
            ..Default::default()
        };
        let mut frame = DiscoveryFrame {
            invocation: request.invocation.clone(),
            entry: Some(target("root", true)).into(),
            targets: vec![target("a", false), target("b", false), target("dir", true)],
            cursor: vec![9],
            sequence: 1,
            ..Default::default()
        };
        let mut stream = DiscoveryValidator::new(&request).unwrap();
        for invalid in [
            vec![boundary("a", &[])],
            vec![boundary("absent", &[1])],
            vec![boundary("dir", &[1])],
            vec![boundary("a", &[1]), boundary("a", &[1])],
            vec![boundary("a", &[1]), boundary("b", &[2])],
        ] {
            frame.checkpoints = invalid;
            assert_eq!(stream.accept(&frame).unwrap_err().code, ErrorCode::DataLoss);
        }
        frame.checkpoints = vec![boundary("b", &[1]), boundary("a", &[1])];
        let mut plain_request = request.clone();
        plain_request.incremental = Default::default();
        let mut plain = DiscoveryValidator::new(&plain_request).unwrap();
        assert_eq!(plain.accept(&frame).unwrap_err().code, ErrorCode::DataLoss);
        let listing = DiscoveryFrame {
            checkpoints: vec![],
            confirmed_skips: 1,
            skip_counts: vec![DiscoverySkip {
                unit: SkipUnit::Record.into(),
                reason: SkipReason::FilteredOut.into(),
                count: 1,
                ..Default::default()
            }],
            ..frame.clone()
        };
        assert!(
            plain
                .accept(&DiscoveryFrame {
                    confirmed_skips: 2,
                    ..listing.clone()
                })
                .is_err()
        );
        plain.accept(&listing).unwrap();
        stream.accept(&frame).unwrap();
        frame.sequence = 2;
        frame.r#final = true;
        frame.cursor.clear();
        let mut metadata_work = target("work-meta", true);
        metadata_work.public_metadata = br#"{"kind":"pure-work"}"#.to_vec();
        frame.targets = vec![target("c", false), metadata_work, target("plain-dir", true)];
        frame.checkpoints = vec![boundary("plain-dir", &[1])];
        assert_eq!(stream.accept(&frame).unwrap_err().code, ErrorCode::DataLoss);
        frame.checkpoints = vec![boundary("c", &[1]), boundary("work-meta", &[1])];
        frame.candidate_checkpoint = vec![33];
        stream.accept(&frame).unwrap();
        stream.finish().unwrap();
    }
}
