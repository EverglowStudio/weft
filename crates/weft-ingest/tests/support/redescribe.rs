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
        if !request.describe_only {
            assert_eq!(entry.id, "root");
            assert!(matches!(
                request.incremental.start.as_ref(),
                Some(incremental_discovery::Start::Checkpoint(value)) if value == b"before"
            ));
            targets.push(target("a"));
            if self.mode == "redescribe-two" {
                targets.push(target("b"));
            }
            candidate_checkpoint = b"after".to_vec();
        } else if !entry.directory {
            let index = usize::from(entry.id == "b");
            let n = DESCRIBES[index].fetch_add(1, Ordering::SeqCst) + 1;
            self.mark(&format!("{} describe {n}", entry.id));
            if n == 2 {
                return Err(ConnectError::deadline_exceeded("retry Describe timed out"));
            }
            // Only a fresh Describe can supply this private Read metadata.
            entry.metadata = vec![n as u8];
        }
        Ok(Box::pin(async_stream::try_stream! {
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
        let end = if generation == 1 {
            (seed + 1) * CHUNK_SIZE as u64 + TAIL
        } else {
            SIZE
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
            if generation == 1 {
                Err(ConnectError::unavailable("interrupted Read"))?;
            }
            yield ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence, offset, complete: true, ..Default::default()
            };
        }))
    }
}
