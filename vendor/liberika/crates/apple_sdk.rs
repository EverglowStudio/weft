//! SDK headers for libclang, including when Cargo is invoked outside Xcode.
use std::{env, process::Command};

pub fn clang_args() -> Vec<String> {
    if env::var("CARGO_CFG_TARGET_VENDOR").as_deref() != Ok("apple") {
        return Vec::new();
    }
    let target = env::var("TARGET").expect("Cargo target");
    let sdk = match target.as_str() {
        "aarch64-apple-ios-sim" | "x86_64-apple-ios" => "iphonesimulator",
        "aarch64-apple-ios" => "iphoneos",
        "aarch64-apple-tvos-sim" | "x86_64-apple-tvos" => "appletvsimulator",
        "aarch64-apple-tvos" => "appletvos",
        _ if target.ends_with("-apple-darwin") || target.ends_with("-macabi") => "macosx",
        _ => panic!("unsupported Apple SDK for {target}"),
    };
    println!("cargo:rerun-if-changed=../apple_sdk.rs");
    println!("cargo:rerun-if-env-changed=DEVELOPER_DIR");
    let query = |args: &[&str]| {
        let output = Command::new("xcrun")
            .args(["--sdk", sdk])
            .args(args)
            .output()
            .expect("xcrun is required for Apple builds");
        assert!(output.status.success(), "cannot locate {sdk} in Xcode");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    let sysroot = query(&["--show-sdk-path"]);
    let resource = query(&["clang", "-print-resource-dir"]);
    vec![
        "-isysroot".into(),
        sysroot.clone(),
        "-resource-dir".into(),
        resource,
        "-isystem".into(),
        format!("{sysroot}/usr/include/c++/v1"),
    ]
}
