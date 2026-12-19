use super::super::{config::ControllerEndpoint, controller::Controller};

#[test]
fn http_controller_builds_without_platform_certificates() {
    const CHILD: &str = "WEFT_TEST_HTTP_CONTROLLER_EMPTY_ROOTS";
    if std::env::var(CHILD).as_deref() == Ok("1") {
        assert!(
            Controller::from_endpoint(
                &ControllerEndpoint::Tcp("127.0.0.1:1".parse().unwrap()),
                "test-secret".into(),
            )
            .is_ok(),
            "loopback HTTP controller must build without platform certificates"
        );
        #[cfg(unix)]
        assert!(
            Controller::from_endpoint(
                &ControllerEndpoint::Unix(std::path::PathBuf::from("/tmp/weft-test-ctrl.sock")),
                "test-secret".into(),
            )
            .is_ok(),
            "unix socket HTTP controller must build without platform certificates"
        );
        return;
    }

    // Isolate certificate environment changes from other tests in this process.
    let directory = tempfile::tempdir().unwrap();
    let roots = directory.path().join("empty.pem");
    std::fs::write(&roots, []).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "routes::tests::controller::http_controller_builds_without_platform_certificates",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env("SSL_CERT_FILE", roots)
        .env("SSL_CERT_DIR", directory.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "isolated controller build failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
