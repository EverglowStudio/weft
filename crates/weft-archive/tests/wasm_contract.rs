#![cfg(target_arch = "wasm32")]

use std::{cell::Cell, rc::Rc, sync::Arc};
use weft_archive::*;
use weft_media::*;

// Compile-time adapter contract, not a claim that browser I/O or rendering ran.
struct RealmSource(Rc<Cell<u64>>);
impl MediaSource for RealmSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "web-file".into(),
                version: "1".into(),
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
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            self.0.set(self.0.get() + 1);
            Ok(SourceRead {
                source: self.descriptor(),
                bytes: vec![0; length].into(),
            })
        })
    }
    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[allow(dead_code)]
async fn realm_local_cbz_page_can_enter_the_same_m01_image_input_contract() -> ArchiveResult<()> {
    let source = Arc::new(RealmSource(Rc::new(Cell::new(0))));
    let archive = ArchiveSession::open(MediaSession::open(source)?, ArchiveFormat::Zip)?
        .wait()
        .await?;
    let page = archive
        .read_page(archive.page_info(0)?.id, WorkPriority::Visible)?
        .wait()
        .await?;
    let page_media = MediaSession::open(page.into_source()?)?;
    if let Some(error) = page_media.close().await?.first_error {
        return Err(error.into());
    }
    archive.close().await
}

#[test]
fn local_sources_are_accepted_and_native_backends_are_not_required() {
    fn accepts<T: MediaSource>() {}
    accepts::<RealmSource>();
    accepts::<ArchivePageSource>();
}
