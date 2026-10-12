use super::*;

#[tokio::test]
async fn receipt_projection_retains_publication_identity_and_never_promotes_pending_publish() {
    let fixture = Fixture::new(b"receipt source").await;
    let runtime = fixture.runtime().await;
    let handle = fixture.handle(&runtime).await;
    let dirty = runtime
        .snapshot(fixture.request.session_id.clone(), fixture.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(dirty.published_receipt().unwrap().is_none());
    handle
        .write_at(
            id(),
            0,
            Bytes::from_static(b"new"),
            CancellationToken::new(),
            fixture.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let receipt = handle
        .close(id(), CancellationToken::new(), fixture.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let published = runtime
        .snapshot(fixture.request.session_id.clone(), fixture.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        published.published_receipt().unwrap(),
        Some(receipt.clone())
    );
    for phase in [
        Phase::Initializing,
        Phase::Dirty,
        Phase::Applying,
        Phase::Sealing,
        Phase::PendingPublish,
    ] {
        let mut snapshot = published.clone();
        snapshot.phase = phase;
        assert!(snapshot.published_receipt().unwrap().is_none());
    }
    let mut retiring = published.clone();
    retiring.phase = Phase::Retiring;
    assert_eq!(retiring.published_receipt().unwrap(), Some(receipt.clone()));
    let mut malformed = published.clone();
    malformed.pending = None;
    assert!(matches!(
        malformed.published_receipt(),
        Err(Error::RecoveryRequired)
    ));
    let mut malformed = published;
    malformed.pending.as_mut().unwrap().catalog_revision = None;
    assert!(matches!(
        malformed.published_receipt(),
        Err(Error::RecoveryRequired)
    ));
    runtime
        .acknowledge(
            fixture.request.session_id.clone(),
            receipt.clone(),
            fixture.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let acknowledged = runtime
        .snapshot(fixture.request.session_id.clone(), fixture.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(acknowledged.published_receipt().unwrap(), Some(receipt));
    drop(handle);
    runtime.close().await.unwrap();
    fixture.store.connection().close_by_ref().await.unwrap();
}
