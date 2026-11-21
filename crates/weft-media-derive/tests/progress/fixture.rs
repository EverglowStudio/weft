use crate::support::{Harness, env_path, proxy, sha256};
use serde_json::Value;
use std::{
    io::Read,
    path::{Path, PathBuf},
};
use weft_media_derive::ffmpeg_progress::{Parser, STREAM_BYTES};
use weft_media_derive::{CasSource, DerivationRequest, RECIPE_VERSION};

const RECIPE_SHA256: &str = "5c1028da1820749d903106727a04199ec63990b3fae13b13632bd1b76c75d682";

pub(super) struct PositiveFixture {
    path: PathBuf,
    bytes: u64,
}

fn check_file(path: &Path, reference: &Value, limit: u64) {
    assert_eq!(path.to_str().unwrap(), reference["path"].as_str().unwrap());
    let metadata = path.symlink_metadata().unwrap();
    assert!(metadata.is_file() && metadata.len() <= limit);
    assert_eq!(metadata.len(), reference["bytes"].as_u64().unwrap());
    assert_eq!(sha256(path), reference["sha256"].as_str().unwrap());
}

fn json(path: &Path) -> Value {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .unwrap()
        .take(65_537)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= 65_536, "bounded central receipt required");
    serde_json::from_slice(&bytes).unwrap()
}

impl PositiveFixture {
    // This gate runs before Harness::open: no DB, worker or implicit fixture run
    // is admitted without one pinned, successful positive-continue CLI receipt.
    pub(super) fn load() -> Self {
        let receipt_path = env_path("WEFT_M10_PROGRESS_RECEIPT");
        assert!(receipt_path.is_absolute());
        assert_eq!(receipt_path.file_name().unwrap(), "receipt.json");
        let receipt = json(&receipt_path);
        assert_eq!(
            sha256(&receipt_path),
            std::env::var("WEFT_M10_PROGRESS_RECEIPT_SHA256").unwrap()
        );
        assert_eq!(
            receipt["schema"],
            "p26-derive-progress-positive-continue-v1"
        );
        assert_eq!(receipt["recipe_sha256"], RECIPE_SHA256);
        for field in [
            "admitted",
            "evidence_complete",
            "inputs_unchanged",
            "sources_unchanged",
        ] {
            assert_eq!(receipt[field], true, "unmet CLI prerequisite: {field}");
        }
        let result = &receipt["result"];
        assert_eq!(result["exit_code"], 0);
        assert_eq!(result["actual_wait"], true);
        assert!(result["termination_reasons"].as_array().unwrap().is_empty());
        assert!(result["signal"].is_null());
        for pipe in ["stdout", "stderr"] {
            let pipe = &result["pipes"][pipe];
            assert_eq!(pipe["eof"], true);
            assert_eq!(pipe["observed_bytes"], pipe["stored_bytes"]);
        }
        for (name, variable) in [
            ("ffmpeg", "WEFT_M10_FFMPEG"),
            ("ffprobe", "WEFT_M10_FFPROBE"),
        ] {
            check_file(
                &env_path(variable),
                &receipt["tools"][name],
                64 * 1024 * 1024,
            );
        }
        let root = receipt_path.parent().unwrap();
        let manifest_path = root.join("fixture.json");
        check_file(&manifest_path, &receipt["fixture_manifest"], 65_536);
        let manifest = json(&manifest_path);
        assert_eq!(manifest["schema"], "p26-derive-progress-public-20s-v1");
        assert_eq!(manifest["recipe_sha256"], RECIPE_SHA256);
        assert_eq!(manifest["input"], receipt["input"]);
        assert_eq!(manifest["tools"], receipt["tools"]);
        let facts = &manifest["facts"];
        for (field, value) in [
            ("width", 3840),
            ("height", 2160),
            ("fps", 24),
            ("frame_count", 480),
            ("seconds", 20),
            ("video_stream", 0),
            ("audio_stream", 1),
        ] {
            assert_eq!(facts[field], value, "fixed public fixture: {field}");
        }
        let raw_path = root.join("transcode/transcode.stdout");
        check_file(&raw_path, &receipt["raw_stdout"], STREAM_BYTES as u64);
        let mut raw = std::fs::File::open(raw_path).unwrap();
        let mut parser = Parser::new();
        let mut positive_continue = false;
        let mut block = [0; 4096];
        loop {
            let count = raw.read(&mut block).unwrap();
            if count == 0 {
                break;
            }
            parser
                .push(&block[..count], |batch| {
                    positive_continue |= !batch.ended && batch.out_time_us.is_some_and(|n| n > 0);
                    Ok(())
                })
                .unwrap();
        }
        parser.finish().unwrap();
        assert!(
            positive_continue,
            "actual CLI positive_continue required; do not retry the business test"
        );
        let path = root.join("fixture/video-4k-progress-20s.mp4");
        check_file(&path, &manifest["input"], 64 * 1024 * 1024);
        Self {
            path,
            bytes: manifest["input"]["bytes"].as_u64().unwrap(),
        }
    }

    pub(super) async fn request(&self, h: &Harness) -> DerivationRequest {
        let imported = h.files.import_file(&self.path).await.unwrap();
        assert_eq!(imported.size, self.bytes);
        DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source: CasSource {
                hash: imported.hash,
                size: imported.size,
                version: "p26:video-4k-progress-20s:1".into(),
            },
            tools: h.identities.video.clone().unwrap(),
            operation: proxy(1280),
        }
    }
}
