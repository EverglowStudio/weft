fn main() {
    println!("cargo:rerun-if-changed=window.m");
    if std::env::var_os("CARGO_FEATURE_DESKTOP_PROBES").is_some()
        && std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos")
    {
        cc::Build::new()
            .file("window.m")
            .flag("-fobjc-arc")
            .compile("weft_test_window");
    }
}
