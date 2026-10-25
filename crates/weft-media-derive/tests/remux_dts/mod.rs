//! Real leading-DTS coverage; the central queue alone runs these tools.
use super::support::{Harness, WAIT, sample, sha256};
use serde::Deserialize;
use std::{fs, path::Path};
use tokio::process::Command;
use weft_media_derive::{CasSource, Container, DerivationRequest, Operation, RECIPE_VERSION};

#[derive(Deserialize)]
struct Probe {
    streams: Vec<Stream>,
    packets: Vec<Packet>,
}

#[derive(Deserialize)]
struct Stream {
    index: u32,
    codec_type: String,
    time_base: String,
    has_b_frames: Option<u32>,
}

#[derive(Deserialize)]
struct Packet {
    stream_index: u32,
    pts: Option<i64>,
    dts: Option<i64>,
    duration: Option<i64>,
    data_hash: String,
}

async fn tool(mut command: Command, root: &Path, name: &str) -> Vec<u8> {
    let stdout = root.join(format!("{name}.stdout"));
    let stderr = root.join(format!("{name}.stderr"));
    let mut child = command
        .kill_on_drop(true)
        .stdout(fs::File::create(&stdout).unwrap())
        .stderr(fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let status = match tokio::time::timeout(WAIT, child.wait()).await {
        Ok(status) => status.unwrap(),
        Err(_) => {
            child.kill().await.unwrap();
            child.wait().await.unwrap();
            panic!("{name} timed out and was reaped");
        }
    };
    assert!(
        status.success(),
        "{name} failed: {}",
        fs::read_to_string(stderr).unwrap()
    );
    fs::read(stdout).unwrap()
}

async fn probe(h: &Harness, path: &Path, name: &str) -> Probe {
    let mut command = Command::new(h.config.tools.ffprobe.as_ref().unwrap());
    command.args([
        "-v", "error", "-threads", "2", "-show_streams", "-show_packets",
        "-show_data_hash", "sha256", "-show_entries",
        "stream=index,codec_type,time_base,has_b_frames:packet=stream_index,pts,dts,duration,data_hash",
        "-of", "json",
    ]).arg(path);
    serde_json::from_slice(&tool(command, h._root.path(), name).await).unwrap()
}

fn assert_time(before: i64, before_base: &str, after: i64, after_base: &str) {
    let rational = |base: &str| {
        let (n, d) = base.split_once('/').unwrap();
        (n.parse::<i128>().unwrap(), d.parse::<i128>().unwrap())
    };
    let (bn, bd) = rational(before_base);
    let (an, ad) = rational(after_base);
    assert!(
        (i128::from(before) * bn * ad - i128::from(after) * an * bd).abs() <= bn * ad + an * bd
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture, real B-frame synthesis, media derivation worker and SQLite/ingest"]
async fn real_b_frame_leading_dts_remux_to_ingest_ready() {
    let h = Harness::open(false).await;
    let template = sample("video-1080p");
    let template_hash = sha256(&template);
    let input = h._root.path().join("b-frames.mkv");
    // the synthetic media corpus itself uses -bf 0. Encode only this temporary, non-private derivative
    // with B frames; all production Remux options remain the existing recipe.
    let mut command = Command::new(h.config.tools.ffmpeg.as_ref().unwrap());
    command
        .args([
            "-nostdin", "-v", "error", "-xerror", "-n", "-threads", "2", "-i",
        ])
        .arg(&template)
        .args([
            "-map",
            "0:v:0",
            "-an",
            "-vf",
            "scale=320:-2,fps=25",
            "-filter_threads",
            "2",
            "-frames:v",
            "50",
            "-c:v",
            "libx264",
            "-preset",
            "medium",
            "-crf",
            "23",
            "-pix_fmt",
            "yuv420p",
            "-threads",
            "2",
            "-g",
            "50",
            "-bf",
            "2",
            "-x264-params",
            "b-adapt=0:b-pyramid=0:scenecut=0",
            "-f",
            "matroska",
        ])
        .arg(&input);
    tool(command, h._root.path(), "synthesize").await;
    let before = probe(&h, &input, "source-packets").await;
    assert_eq!(before.streams.len(), 1);
    let original = &before.streams[0];
    assert_eq!(original.codec_type, "video");
    assert!(original.has_b_frames.is_some_and(|count| count > 0));
    assert_eq!(before.packets.len(), 50);
    assert!(before.packets.iter().all(|packet| {
        packet.stream_index == original.index
            && packet.pts.is_some()
            && packet.duration.is_some_and(|duration| duration > 0)
    }));
    assert!(
        before
            .packets
            .windows(2)
            .any(|pair| pair[0].pts > pair[1].pts)
    );
    let leading = before
        .packets
        .iter()
        .take_while(|packet| packet.dts.is_none())
        .count();
    assert!(
        leading > 0 && leading < before.packets.len(),
        "fixture must exercise a real missing DTS prefix and known source anchor"
    );
    assert!(
        before.packets[leading..]
            .iter()
            .all(|packet| packet.dts.is_some())
    );

    let input_hash = sha256(&input);
    let manifest = h.files.import_file(&input).await.unwrap();
    let request = DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: CasSource {
            version: manifest.hash.clone(),
            hash: manifest.hash,
            size: manifest.size,
        },
        tools: h.identities.video.clone().unwrap(),
        operation: Operation::Remux {
            container: Container::Mp4,
            streams: vec![original.index],
        },
    };
    let ready = h.run(&request).await;
    assert!(!ready.reused && ready.report.is_some());
    assert_eq!(ready.job.state, weft_ingest::JobState::Completed);
    assert_eq!(ready.request, request);
    let output = h.files.ready_path(&ready.file.hash).await.unwrap();
    let after = probe(&h, &output, "output-packets").await;
    assert_eq!(after.streams.len(), 1);
    let target = &after.streams[0];
    assert_eq!(target.codec_type, "video");
    assert_eq!(after.packets.len(), before.packets.len());
    for (before, after) in before.packets.iter().zip(&after.packets) {
        assert_eq!(after.stream_index, target.index);
        assert_eq!(before.data_hash, after.data_hash);
        assert_time(
            before.pts.unwrap(),
            &original.time_base,
            after.pts.unwrap(),
            &target.time_base,
        );
        assert_time(
            before.duration.unwrap(),
            &original.time_base,
            after.duration.unwrap(),
            &target.time_base,
        );
        if let Some(dts) = before.dts {
            assert_time(
                dts,
                &original.time_base,
                after.dts.unwrap(),
                &target.time_base,
            );
        }
    }
    let mut expected = before.packets[leading].dts.unwrap();
    for ordinal in (0..leading).rev() {
        expected = expected
            .checked_sub(before.packets[ordinal].duration.unwrap())
            .unwrap();
        let generated = after.packets[ordinal]
            .dts
            .expect("MP4 must expose the formerly missing DTS");
        assert_time(expected, &original.time_base, generated, &target.time_base);
        assert!(expected <= before.packets[ordinal].pts.unwrap());
        assert!(generated <= after.packets[ordinal].pts.unwrap());
    }
    assert_eq!(sha256(&template), template_hash);
    assert_eq!(sha256(&input), input_hash);
    let original_cas = h.files.ready_path(&request.source.hash).await.unwrap();
    assert_eq!(sha256(&original_cas), input_hash);
    println!(
        "{}",
        serde_json::json!({
            "case": "real-b-frame-leading-dts-remux", "packets": before.packets.len(),
            "missing_source_dts_prefix": leading, "source_time_base": original.time_base,
            "output_time_base": target.time_base, "completed": true,
        })
    );
    h.close(false).await;
}
