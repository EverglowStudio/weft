fn main() {
    let mut hash = blake3::Hasher::new();
    for path in [
        "Cargo.toml",
        "Cargo.lock",
        "build.rs",
        "src/lib.rs",
        "src/main.rs",
        "src/work.rs",
        "src/source.rs",
        "src/discover.rs",
        "src/metadata.rs",
        "src/plist.rs",
        "src/xattr.rs",
    ] {
        println!("cargo:rerun-if-changed={path}");
        hash.update(path.as_bytes());
        match std::fs::read(path) {
            Ok(bytes) => {
                hash.update(&(bytes.len() as u64).to_le_bytes());
                hash.update(&bytes);
            }
            Err(error) if path == "Cargo.lock" && error.kind() == std::io::ErrorKind::NotFound => {
                hash.update(&0_u64.to_le_bytes());
            }
            Err(error) => panic!("cannot fingerprint local-import source {path}: {error}"),
        }
    }
    println!(
        "cargo:rustc-env=WEFT_LOCAL_IMPORT_ARTIFACT=local-import:{}",
        hash.finalize().to_hex()
    );
}
