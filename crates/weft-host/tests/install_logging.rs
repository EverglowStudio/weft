#![cfg(unix)]

use std::{error::Error, fs, io};
use tokio::sync::oneshot;
use weft_host::install_logging;
use weft_host_logging::{ErrorId, Failure, InitError, Logging};

// A dedicated test process owns the one global tracing subscriber.
#[test]
fn rejected_install_joins_the_writer_and_retains_a_private_sync_failure() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let root = std::env::temp_dir().join(format!("weft-logging-{}", ErrorId::new()));
        fs::create_dir(&root).unwrap();
        let directory = root.join("private-directory-canary");
        let moved = root.join("moved");
        let owner = install_logging(&directory, "info").await.unwrap();
        owner.close().await.unwrap();
        assert!(matches!(
            install_logging(&directory, "info").await,
            Err(InitError::GlobalSubscriberInstalled)
        ));

        // Keep the next writer queued while open succeeds and close starts.
        let (entered, ready) = oneshot::channel();
        let (release, start) = oneshot::channel();
        let gate = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            start.blocking_recv().unwrap();
        });
        ready.await.unwrap();
        let mut install = Box::pin(install_logging(&directory, "info"));
        assert!(futures::poll!(install.as_mut()).is_pending());
        assert!(matches!(
            Logging::open(&directory, "info"),
            Err(InitError::AlreadyOwned)
        ));
        let original = fs::canonicalize(&directory).unwrap();
        fs::rename(&directory, &moved).unwrap();
        release.send(()).unwrap();
        gate.await.unwrap();

        let Err(error) = install.await else {
            panic!("the global subscriber was installed twice");
        };
        let InitError::InstallCleanup(both) = &error else {
            panic!("lost the writer failure");
        };
        assert!(matches!(both.install, InitError::GlobalSubscriberInstalled));
        let Failure::Output(output) = &both.cleanup else {
            panic!("lost the original I/O error");
        };
        assert_eq!(output.operation, "sync directory");
        assert_eq!(output.path, original);
        assert_eq!(output.source.kind(), io::ErrorKind::NotFound);
        assert_eq!(
            error.source().unwrap().to_string(),
            both.install.to_string()
        );
        assert!(!format!("{error} {error:?} {error:#?}").contains("private-directory-canary"));
        Logging::open(&moved, "info")
            .unwrap()
            .close()
            .await
            .unwrap();
        fs::remove_dir_all(root).unwrap();
    });
}
