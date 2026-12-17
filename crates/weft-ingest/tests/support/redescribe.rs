use super::*;
use weft_core::files::CHUNK_SIZE;

// Each harness owns a fresh plugin process. No ordering is assumed between files.
static DESCRIBES: [AtomicUsize; 2] = [const { AtomicUsize::new(0) }; 2];

impl Fixture {
    pub(super) fn redescribe_discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let mut entry = target(&request.target);
        let mut targets = Vec::new();
        let mut candidate_checkpoint = Vec::new();
        let mut gate = None;
        if !request.describe_only {
            assert_eq!(entry.id, "root");
            match self.mode.as_str() {
                "redescribe-manual" => assert!(request.incremental.is_unset()),
                "redescribe-backfill" => assert!(matches!(
                    request.incremental.start.as_ref(),
                    Some(incremental_discovery::Start::Backfill(range))
                        if range.after == b"lo" && range.through == b"hi"
                )),
                _ => assert!(matches!(
                    request.incremental.start.as_ref(),
                    Some(incremental_discovery::Start::Checkpoint(value)) if value == b"before"
                )),
            }
            targets.push(target("a"));
            if self.mode == "redescribe-two" {
                targets.push(target("b"));
            }
            if request.incremental.is_set() {
                candidate_checkpoint = b"after".to_vec();
            }
        } else if !entry.directory {
            let index = usize::from(entry.id == "b");
            let n = if self.mode == "redescribe-recovered" && call.invocation.attempt == 1 {
                0
            } else {
                DESCRIBES[index].fetch_add(1, Ordering::SeqCst) + 1
            };
            self.mark(&format!("{} describe {n}", entry.id));
            match (n, self.mode.as_str()) {
                (2, "redescribe-wait") => {
                    let mut error = ConnectError::deadline_exceeded("wait for provider");
                    error
                        .trailers_mut()
                        .insert("retry-after", "97".parse().unwrap());
                    return Err(error);
                }
                (2, "redescribe-hard") => return Err(ConnectError::not_found("file removed")),
                (2, "redescribe-second-read") => {}
                (2, _) => return Err(ConnectError::deadline_exceeded("retry Describe timed out")),
                (3, "redescribe-exhausted") => {
                    return Err(ConnectError::unavailable("still offline"));
                }
                (3, "redescribe-changed") => entry.version = "v2".into(),
                (3, "redescribe-corrupt") => gate = Some(self.marker.with_extension("damage")),
                _ => {}
            }
            // Only a fresh Describe can supply this private Read metadata.
            entry.metadata = vec![n as u8];
        }
        Ok(Box::pin(async_stream::try_stream! {
            if let Some(gate) = gate {
                wait_for_checkpoint(&gate).await;
            }
            yield DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(entry).into(),
                targets,
                candidate_checkpoint,
                r#final: true,
                sequence: 1,
                ..Default::default()
            };
        }))
    }

    pub(super) fn redescribe_read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> Result<PluginStream, ConnectError> {
        let generation = request.target.metadata[0];
        self.mark(&format!(
            "{} read {generation} {}",
            request.target.id, request.offset
        ));
        assert_eq!(request.target.version, "v1");
        assert_eq!(request.length, Some(SIZE - request.offset));
        let seed = u64::from(request.target.id == "b");
        let end = match (generation, self.mode.as_str()) {
            (0, "redescribe-recovered") => CHUNK_SIZE as u64,
            (1, "redescribe-recovered") => request.offset,
            (1, "redescribe-short") => TAIL,
            (1, _) => (seed + 1) * CHUNK_SIZE as u64 + TAIL,
            (2, "redescribe-second-read") => 2 * CHUNK_SIZE as u64 + TAIL,
            (3, "redescribe-read-again") => 2 * CHUNK_SIZE as u64 + TAIL,
            _ => SIZE,
        };
        Ok(Box::pin(async_stream::try_stream! {
            let mut offset = request.offset;
            let mut sequence = 1;
            while offset < end {
                let count = (end - offset).min(MAX_CHUNK_BYTES as u64) as usize;
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence, offset, data: bytes(seed + offset, count), ..Default::default()
                };
                offset += count as u64;
                sequence += 1;
            }
            if generation == 0 {
                call.cancelled.cancelled().await;
            }
            if end < SIZE {
                Err(ConnectError::unavailable("interrupted Read"))?;
            }
            yield ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence, offset, complete: true, ..Default::default()
            };
        }))
    }
}
