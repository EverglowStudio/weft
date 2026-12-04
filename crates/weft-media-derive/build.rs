fn main() {
    let mut hash = blake3::Hasher::new_derive_key("weft.media.derive.plugin.v1");
    for name in [
        "Cargo.toml",
        "build.rs",
        "src/lib.rs",
        "src/types.rs",
        "src/error.rs",
        "src/hwaccel.rs",
        "src/work.rs",
        "src/process.rs",
        "src/progress.rs",
        "src/ffmpeg_progress.rs",
        "src/ffmpeg_progress/parser.rs",
        "src/scratch.rs",
        "src/image.rs",
        "src/video.rs",
        "src/video_probe.rs",
        "src/provider.rs",
        "src/main.rs",
        "src/run.rs",
        "src/remote_candidate.rs",
    ] {
        println!("cargo:rerun-if-changed={name}");
        hash.update(name.as_bytes());
        hash.update(&std::fs::read(name).expect("read media derive source"));
    }
    println!(
        "cargo:rustc-env=WEFT_MEDIA_DERIVE_ARTIFACT={}",
        hash.finalize().to_hex()
    );
}
