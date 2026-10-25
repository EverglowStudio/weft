//! Read-only archive evidence driver. It neither generates fixtures nor decodes
//! pixels. Timings end at encoded-page readiness, never screen presentation.

#[cfg(unix)]
mod native {
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::{io::Read, path::PathBuf, sync::Arc, time::Instant};
    use weft_archive::*;
    use weft_media::*;

    struct Args {
        format: ArchiveFormat,
        path: PathBuf,
        limit: u32,
    }

    fn args() -> Result<Option<Args>, String> {
        let mut args = std::env::args_os().skip(1);
        let Some(format) = args.next() else {
            return Err("expected FORMAT PATH [MAX_PAGES]".into());
        };
        if format == "--help" || format == "-h" {
            println!(
                "Usage: archive_probe zip|rar|7z PATH [MAX_PAGES]\nRead an existing archive, report JSON for at most 16 pages (default 4), then drain all resources. RAR/7z require native-libarchive. No image decoding or fixture generation."
            );
            return Ok(None);
        }
        let format = match format.to_str() {
            Some("zip") => ArchiveFormat::Zip,
            Some("rar") => ArchiveFormat::Rar,
            Some("7z") => ArchiveFormat::SevenZip,
            _ => return Err("FORMAT must be zip, rar or 7z".into()),
        };
        let path = args.next().map(PathBuf::from).ok_or("expected PATH")?;
        let limit = match args.next() {
            Some(value) => value
                .to_str()
                .and_then(|s| s.parse().ok())
                .ok_or("MAX_PAGES must be 1..16")?,
            None => 4,
        };
        if !(1..=16).contains(&limit) || args.next().is_some() {
            return Err("expected FORMAT PATH [MAX_PAGES in 1..16]".into());
        }
        Ok(Some(Args {
            format,
            path,
            limit,
        }))
    }

    fn budget(usage: BudgetUsage) -> Value {
        json!({"compressed_bytes": usage.compressed_bytes, "decoded_bytes": usage.decoded_bytes,
            "resources": usage.resources, "in_flight": usage.in_flight,
            "decoder_scratch_bytes": usage.decoder_scratch_bytes, "gpu_bytes": usage.gpu_bytes})
    }

    fn sha256_file(path: &std::path::Path) -> std::io::Result<String> {
        let mut file = std::fs::File::open(path)?;
        let mut hash = Sha256::new();
        let mut block = [0; 64 * 1024];
        loop {
            let n = file.read(&mut block)?;
            if n == 0 {
                break;
            }
            hash.update(&block[..n]);
        }
        Ok(format!("{:x}", hash.finalize()))
    }

    async fn run(args: Args) -> Result<Value, String> {
        // A full source hash is a separate preparation phase, not archive-open
        // or page-read cost. This driver is for explicitly selected fixtures.
        let hash_started = Instant::now();
        let path = args.path.clone();
        let hash = tokio::task::spawn_blocking(move || sha256_file(&path))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        let hash_us = hash_started.elapsed().as_micros();
        let started = Instant::now();
        let source = tokio::task::spawn_blocking(move || LocalFileSource::open(args.path))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        let media = MediaSession::open(Arc::new(source)).map_err(|e| e.to_string())?;
        let opening = match ArchiveSession::open(media.clone(), args.format) {
            Ok(task) => task.wait().await,
            Err(error) => Err(error),
        };
        let session = match opening {
            Ok(session) => session,
            Err(error) => {
                let cleanup = media.close().await;
                return Err(format!("{error}; close={cleanup:?}"));
            }
        };
        let open_us = started.elapsed().as_micros();
        let result: ArchiveResult<Value> = async {
            let info = session.info()?;
            let mut pages = Vec::new();
            // Backward order makes native replay cost explicit, even on fixtures
            // small enough to fit in the cache.
            for rank in (0..info.page_count).rev().take(args.limit as usize) {
                session.clear_cache();
                session.go_to(rank)?;
                let page = session.page_info(rank)?;
                let started = Instant::now();
                let buffer = session.read_page(page.id.clone(), WorkPriority::Visible)?.wait().await?;
                let read_us = started.elapsed().as_micros();
                let digest = format!("{:x}", Sha256::digest(buffer.bytes()?));
                let cost = buffer.cost().clone();
                let encoded_bytes = buffer.len();
                let source = buffer.into_source()?;
                let page_identity = source.descriptor().identity;
                // This is exactly `weft_media::images`'s MediaSession input contract. Opening it
                // is not an image probe, platform decoder, or presentation test.
                let page_media = MediaSession::open(source)?;
                if let Some(error) = page_media.close().await?.first_error {
                    return Err(error.into());
                }
                let hit = session.read_page(page.id.clone(), WorkPriority::Visible)?.wait().await?;
                pages.push(json!({"rank": rank, "entry": page.id.entry, "name": page.name,
                    "encoded_bytes": encoded_bytes, "sha256": digest, "page_source": format!("{page_identity:?}"),
                    "read_to_encoded_ready_us": read_us, "access": format!("{:?}", cost.access),
                    "source_bytes": cost.source_bytes, "discarded_bytes": cost.discarded_bytes,
                    "entries_visited": cost.entries_visited, "cached_read_source_bytes": hit.cost().source_bytes,
                    "observed_budget_after_page": budget(session.budget())}));
            }
            Ok(json!({"schema": 1, "status": "archive_bytes_verified_image_decode_not_run",
                "source_sha256": hash, "source_hash_preparation_us": hash_us, "source_bytes": info.source.size,
                "archive_key": info.archive_key, "format": format!("{:?}", info.format),
                "backend": info.backend, "access": format!("{:?}", info.access), "open_us": open_us,
                "index_source_bytes": info.index_source_bytes, "entry_count": info.entry_count,
                "page_count": info.page_count, "skipped_entries": info.skipped_entries,
                "decoder_scratch_bytes": info.decoder_scratch_bytes, "pages": pages,
                "image_probe": "not_run", "image_decode": "not_run", "presentation": "not_run",
                "budget_scope": "archive MediaSession only; page/image sessions are independent"}))
        }.await;
        let cleanup = session.close().await;
        match (result, cleanup) {
            (Ok(mut value), Ok(())) => {
                value["budget_after_close"] = budget(media.snapshot().budget);
                Ok(value)
            }
            (Err(error), cleanup) => Err(format!("{error}; close={cleanup:?}")),
            (_, Err(error)) => Err(format!("close: {error}")),
        }
    }

    pub fn main() -> std::process::ExitCode {
        let args = match args() {
            Ok(Some(args)) => args,
            Ok(None) => return std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}; use --help");
                return std::process::ExitCode::FAILURE;
            }
        };
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(2)
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                eprintln!("{error}");
                return std::process::ExitCode::FAILURE;
            }
        };
        match runtime.block_on(run(args)) {
            Ok(value) => {
                println!("{value}");
                std::process::ExitCode::SUCCESS
            }
            Err(error) => {
                println!(
                    "{}",
                    json!({"schema": 1, "status": "failed", "error": error})
                );
                std::process::ExitCode::FAILURE
            }
        }
    }
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    native::main()
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!(
        "The local-file evidence driver requires Unix; the ZIP library supports WASM host byte sources."
    );
    std::process::ExitCode::FAILURE
}
