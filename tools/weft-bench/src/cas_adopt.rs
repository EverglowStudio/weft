//! Adopt one externally frozen object through the native CAS publication API.

#[cfg(unix)]
fn run() -> Result<(), Box<dyn std::error::Error>> {
    use std::{ffi::OsString, path::Path};
    use weft_core::{
        CancellationToken,
        files::{Adoption, FileStore, Manifest},
    };

    const USAGE: &str = "Usage: cas_adopt CAS_ROOT IMMUTABLE_SOURCE BLAKE3 BYTES";
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    if args.len() == 1 && (args[0] == "--help" || args[0] == "-h") {
        println!("{USAGE}");
        println!(
            "Keep the source inode immutable while either store retains it. Retry the same object after interruption."
        );
        return Ok(());
    }
    let [root, source, hash, size] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let manifest = Manifest {
        hash: hash.to_str().ok_or("invalid BLAKE3")?.to_owned(),
        size: size.to_str().ok_or("invalid byte count")?.parse()?,
    };
    manifest.validate()?;
    let store = FileStore::open(root)?;
    let outcome =
        store.adopt_immutable_object(Path::new(source), &manifest, &CancellationToken::new())?;
    let status = match outcome {
        Adoption::Linked => "linked",
        Adoption::Reused => "reused",
    };
    println!(
        "{}",
        serde_json::json!({"outcome":status,"hash":manifest.hash,"size":manifest.size})
    );
    Ok(())
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cas_adopt: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("cas_adopt requires Unix hard links");
    std::process::ExitCode::FAILURE
}
