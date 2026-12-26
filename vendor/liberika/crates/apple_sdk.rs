//! SDK headers for libclang, including when Cargo is invoked outside Xcode.
use std::{env, path::Path, process::Command};

pub fn configure_tools() {
    if env::var("CARGO_CFG_TARGET_VENDOR").as_deref() != Ok("apple") {
        return;
    }
    println!("cargo:rerun-if-changed=../apple_sdk.rs");
    println!("cargo:rerun-if-env-changed=DEVELOPER_DIR");
    let output = Command::new("xcrun")
        .args(["--find", "clang"])
        .output()
        .expect("xcrun is required for Apple builds");
    assert!(output.status.success(), "cannot locate Apple Clang");
    let clang = String::from_utf8(output.stdout).unwrap();
    let bin = Path::new(clang.trim()).parent().unwrap();
    let lib = bin.parent().unwrap().join("lib");
    assert!(
        lib.join("libclang.dylib").is_file(),
        "missing Apple libclang"
    );
    // SAFETY: Called only at the start of the single-threaded Cargo build
    // script, before bindgen loads a toolchain or cc starts worker threads.
    unsafe {
        env::set_var("CC", bin.join("clang"));
        env::set_var("CXX", bin.join("clang++"));
        env::set_var("LIBCLANG_PATH", lib);
    }
}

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
