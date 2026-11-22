use super::support::*;
use futures::future::join_all;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::{files::FileError, managed_files::ManagedFileError};
use weft_plugin_host::{Endpoint, Executable, Registration};
use weft_storage::items::LocalFileStatus;

async fn concurrent_reclamation(url: Option<&str>) {
    let h = Harness::database("normal", WAIT, 2 << 20, url).await;
    let binary = std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap();
    let path = h.root.path().join("frames");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let contents = bytes(0, 8192);
    let retained = h.root.path().join("retained");
    std::fs::write(&retained, &contents).unwrap();
    let manifest = h.files.import_file(&retained).await.unwrap();
    let mut jobs = Vec::new();
    for id in 0..4 {
        let plugin_id = format!("reclamation-{id}");
        let mut exe = Executable::new(&binary);
        exe.env.extend([
            ("WEFT_FIXTURE_ID".into(), plugin_id.clone().into()),
            ("WEFT_FIXTURE_FILE_BYTES".into(), "8192".into()),
            ("WEFT_FIXTURE_CHUNK_BYTES".into(), "4096".into()),
            (
                "WEFT_FIXTURE_FRAME_GATE".into(),
                path.as_os_str().to_owned(),
            ),
        ]);
        let plugin = h
            .host
            .register(Registration {
                plugin_id: plugin_id.clone(),
                artifact: "fixture-v1".into(),
                endpoint: Endpoint::Executable(exe),
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            })
            .await
            .unwrap();
        for index in 0..2 {
            let mut request = h.request(&format!("file-{index}")).await;
            request.plugin_id.clone_from(&plugin_id);
            request.artifact = "fixture-v1".into();
            h.runtime.submit(request.clone()).await.unwrap();
            let run = h
                .runtime
                .start(&request.key, plugin.clone(), vec![])
                .await
                .unwrap();
            jobs.push((request, run));
        }
    }
    let mut gates = Vec::new();
    for _ in 0..jobs.len() {
        let (mut gate, _) = tokio::time::timeout(WAIT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(gate.read_u64().await.unwrap(), 4096);
        gate.write_u8(1).await.unwrap();
        gates.push(gate);
    }
    for gate in &mut gates {
        assert_eq!(gate.read_u64().await.unwrap(), 8192);
    }
    let probes = async {
        for _ in 0..64 {
            assert!(matches!(
                h.files.try_release_exact(&manifest).await,
                Err(ManagedFileError::File(FileError::Busy))
            ));
        }
    };
    let checkpoints = async {
        for (request, _) in &jobs {
            loop {
                let row = h
                    .runtime
                    .jobs()
                    .query(&request.key)
                    .await
                    .unwrap()
                    .into_full()
                    .unwrap();
                if row.transfer.bytes_done_total >= 4096 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
    };
    tokio::time::timeout(WAIT, async {
        tokio::join!(probes, checkpoints);
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::read(h.files.ready_path(&manifest.hash).await.unwrap()).unwrap(),
        contents
    );
    for gate in &mut gates {
        gate.write_u8(1).await.unwrap();
    }
    let results = join_all(jobs.iter().map(|(_, run)| run.wait())).await;
    for ((request, _), result) in jobs.iter().zip(results) {
        let record = result.unwrap();
        let target = h
            .runtime
            .jobs()
            .target(&request.key, record.root_target.as_deref().unwrap())
            .await
            .unwrap();
        let fact = h
            .store
            .item_local_file(&request.space, target.item_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (fact.status, fact.hash.as_str(), fact.verified_bytes),
            (LocalFileStatus::Ready, manifest.hash.as_str(), 8192)
        );
    }
    assert_eq!(
        std::fs::read(h.files.ready_path(&manifest.hash).await.unwrap()).unwrap(),
        contents
    );
    println!(
        "RECLAMATION jobs={} exclusive_attempts=64 granted=0 ready_references=8 contents=8192",
        jobs.len()
    );
    drop(jobs);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the separately built synthetic protocol fixture"]
async fn sqlite_reclamation_during_eight_transfers() {
    concurrent_reclamation(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the protocol fixture and an isolated PostgreSQL database"]
async fn postgres_reclamation_during_eight_transfers() {
    concurrent_reclamation(Some(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap())).await;
}
