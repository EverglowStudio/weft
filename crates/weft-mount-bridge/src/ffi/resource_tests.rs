use super::*;

mod directory;

const TOKEN: &str = "mount-contract-token-0123456789abcdef";
const MOUNT: &str = "6c81abae-f0fe-4b9d-a970-de78d3404d72";

#[test]
fn resource_scheme_is_checked_against_the_package_not_the_url() {
    for name in ["weftfs", "weftvq3"] {
        let expected = FileSystemType::parse(name.into()).unwrap();
        for (authority, origin) in [
            ("127.0.0.1:32123", "http://127.0.0.1:32123/"),
            ("[::1]:32123", "http://[::1]:32123/"),
        ] {
            let value = format!("{name}://{authority}/?token={TOKEN}&mount={MOUNT}");
            assert_eq!(
                resource(&value, &expected).unwrap(),
                (origin.into(), TOKEN.into(), MOUNT.into())
            );
            let other = FileSystemType::parse(
                if name == "weftfs" {
                    "weftvq3"
                } else {
                    "weftfs"
                }
                .into(),
            )
            .unwrap();
            assert!(resource(&value, &other).is_err());
        }
    }
}

#[test]
fn selecting_a_type_preserves_loopback_and_resource_guards() {
    let expected = FileSystemType::parse("weftvq3".into()).unwrap();
    for authority in [
        "localhost:32123",
        "192.0.2.1:32123",
        "127.0.0.1",
        "127.0.0.1:0",
        "user@127.0.0.1:32123",
    ] {
        assert!(
            resource(
                &format!("weftvq3://{authority}/?token={TOKEN}&mount={MOUNT}"),
                &expected,
            )
            .is_err()
        );
    }
    for suffix in [
        format!("/?token={TOKEN}"),
        format!("/?mount={MOUNT}"),
        format!("/?token={TOKEN}&mount="),
        format!("/?token={TOKEN}&token={TOKEN}&mount={MOUNT}"),
        format!("/?token={TOKEN}&mount={MOUNT}&mount={MOUNT}"),
        format!("/?token={TOKEN}&mount={MOUNT}&extra=x"),
        format!("/private?token={TOKEN}&mount={MOUNT}"),
        format!("/?token={TOKEN}&mount={MOUNT}#fragment"),
    ] {
        assert!(resource(&format!("weftvq3://127.0.0.1:32123{suffix}"), &expected).is_err());
    }
    for token in ["", "short", "bad\ncredential"] {
        assert!(MountClient::authenticated_loopback("http://127.0.0.1:32123/", token).is_err());
    }
}

#[tokio::test]
async fn connect_rejects_invalid_or_mismatched_expected_type_before_bootstrap() {
    let process = ExtensionProcess {
        pid: 1,
        start_identity: "1:0".into(),
        launch_nonce: MOUNT.into(),
    };
    for expected in ["", "WeftVQ3", "weftfs"] {
        let result = MountBridge::connect(
            format!("weftvq3://127.0.0.1:9/?token={TOKEN}&mount={MOUNT}"),
            expected.into(),
            process.clone(),
        )
        .await;
        assert!(matches!(
            result,
            Err(MountError::Failure {
                code: FailureCode::InvalidArgument,
                ..
            })
        ));
    }
}
