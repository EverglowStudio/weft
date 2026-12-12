//! Exercise the actual Swift adapter and statically linked UniFFI bridge over
//! authenticated loopback. The pipes carry test barriers outside the mount RPCs.
use super::*;
use std::{process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
#[ignore = "requires the matching macOS 27 Swift directory contract executable"]
async fn generated_swift_directory_handoff() {
    tokio::time::timeout(Duration::from_secs(60), run())
        .await
        .expect("Swift directory handoff did not drain");
}

async fn run() {
    let executable = std::env::var_os("WEFT_FSKIT_DIRECTORY_CONTRACT")
        .expect("set WEFT_FSKIT_DIRECTORY_CONTRACT to the compiled Swift contract");
    let mut fixture = DirectoryFixture::with_count(130);
    let rows = &mut Arc::get_mut(&mut fixture).unwrap().rows;
    rows[1].entry.name = "片段.bin".into();
    rows[1].entry.kind = EntryKind::File;
    rows[1].entry.file_id = 0x1_0000_0005;
    rows[1].attributes.size = 42;
    rows[2].entry.kind = EntryKind::CycleLink;
    rows[2].entry.link_target = Some("..".into());
    rows[3].entry.kind = EntryKind::GenerationLink;
    rows[3].entry.link_target = Some("generation".into());
    let server = Server::start(fixture.clone()).await;
    let mut child = tokio::process::Command::new(executable)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let resource = format!(
        "weftfs://{}/?mount={}&token={TOKEN}\n",
        server.address, fixture.info.session.mount_id
    );
    input.write_all(resource.as_bytes()).await.unwrap();
    assert_eq!(output.next_line().await.unwrap().as_deref(), Some("ready"));
    assert!(lock(&fixture.leases).is_empty());

    for (stage, gate) in [
        ("begin", &fixture.acquired),
        ("page", &fixture.reading),
        ("end", &fixture.releasing),
    ] {
        let (entered, mut release) = gate.hold();
        input.write_all(b"enumerate\n").await.unwrap();
        entered.await.unwrap();
        assert_eq!(lock(&fixture.leases).len(), 1, "{stage}");
        input.write_all(b"cancel\n").await.unwrap();
        assert_eq!(
            output.next_line().await.unwrap().as_deref(),
            Some("cancelled")
        );
        if stage == "page" {
            // Ordinary page I/O must be interrupted even while the host is blocked.
            release.closed().await;
        } else {
            release.send(Ok(())).unwrap();
        }
        assert_eq!(
            output.next_line().await.unwrap().as_deref(),
            Some("returned")
        );
        assert!(
            lock(&fixture.leases).is_empty(),
            "lost lease during {stage}"
        );
    }

    // Fill every slot before detach can mask a lost lease.
    input.write_all(b"fill\n").await.unwrap();
    assert_eq!(output.next_line().await.unwrap().as_deref(), Some("full"));
    assert_eq!(lock(&fixture.leases).len(), MAX_DIRECTORY_LEASES);
    input.write_all(b"drain\n").await.unwrap();
    assert_eq!(
        output.next_line().await.unwrap().as_deref(),
        Some("drained")
    );
    assert!(lock(&fixture.leases).is_empty());

    let (reading, page) = fixture.reading.hold();
    let (releasing, end) = fixture.releasing.hold();
    input.write_all(b"fail\n").await.unwrap();
    reading.await.unwrap();
    page.send(Err(MountError::new(
        FailureCode::Capacity,
        "resource bridge_pending 7 8",
    )))
    .unwrap();
    releasing.await.unwrap();
    end.send(Err(MountError::new(FailureCode::Io, "lease return failed")))
        .unwrap();
    assert_eq!(output.next_line().await.unwrap().as_deref(), Some("failed"));
    assert_eq!(lock(&fixture.leases).len(), 1);
    input.write_all(b"detach\n").await.unwrap();
    assert!(child.wait().await.unwrap().success());
    assert!(lock(&fixture.leases).is_empty());
    assert!(lock(&fixture.retains).is_empty());
    server.stop.send(()).unwrap();
    server.task.await.unwrap();
}
