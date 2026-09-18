//! Fatal worker failures remain visible while Owner still completes cleanup.
#![cfg(not(target_arch = "wasm32"))]

use sea_orm::{
    ConnectionTrait, Database,
    sea_query::{Alias, Query},
};
use std::{sync::atomic::Ordering, time::Duration};
use weft_core::{ErrorCode, proto::weft::jobs::v1::*, service::Owner};

#[tokio::test]
async fn corrupt_job_notifies_host_and_close_preserves_error_after_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("failure.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let target = owner
        .job_node(NodeRequest::default())
        .await
        .unwrap()
        .node_id;
    owner
        .job_submit(SubmitJobRequest {
            key: Some(JobKey {
                namespace: "failure".into(),
                command_id: "job".into(),
                ..Default::default()
            })
            .into(),
            target_node: target,
            steps: 2,
            step_ms: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    // Corrupt only this temporary SQLite fixture. Claiming an invalid persisted
    // request is a schema failure, not a recoverable database connectivity error.
    let fault = Database::connect(&url).await.unwrap();
    fault
        .execute(
            Query::update()
                .table(Alias::new("weft_job"))
                .value(Alias::new("steps"), 0),
        )
        .await
        .unwrap();
    fault.close().await.unwrap();
    owner.start_job_workers(2).await.unwrap();
    let failure = tokio::time::timeout(Duration::from_secs(3), owner.job_worker_failure())
        .await
        .unwrap();
    assert_eq!(failure.code, ErrorCode::FailedPrecondition);
    for _ in 0..2 {
        let closed = tokio::time::timeout(Duration::from_secs(3), owner.close())
            .await
            .unwrap();
        assert_eq!(closed.unwrap_err().code, ErrorCode::FailedPrecondition);
        assert!(owner.lifetime().is_cancelled());
        assert_eq!(owner.stats.calls.load(Ordering::Relaxed), 0);
        assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(owner.stats.buffered.load(Ordering::Relaxed), 0);
    }
    assert_eq!(
        owner
            .doc_query(weft_core::proto::weft::documents::v1::DocumentKey {
                app_id: "platform".into(),
                workspace_id: "failure".into(),
                document_id: "closed".into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
}
