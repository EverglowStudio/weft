#![cfg(target_arch = "wasm32")]

use std::{cell::Cell, rc::Rc};
use weft_media::*;

// A compile-time contract for a host adapter retaining realm-local objects.
// This does not execute browser I/O or assert browser media support.
struct RealmSource(Rc<Cell<u64>>);

impl MediaSource for RealmSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "file-snapshot".into(),
                version: "opaque-version".into(),
            },
            size: 1,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        _offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        let local = self.0.clone();
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            local.set(local.get() + 1);
            Ok(SourceRead {
                source: self.descriptor(),
                bytes: vec![0; length].into(),
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async {
            self.0.set(0);
            Ok(())
        })
    }
}

#[test]
fn realm_local_objects_and_futures_satisfy_the_source_contract() {
    fn accepts_source<T: MediaSource>() {}
    accepts_source::<RealmSource>();
}
