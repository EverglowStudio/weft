use crate::ffmpeg_progress::{FFMPEG_ARGS, Stage};
use crate::{
    Container, DerivationRequest, Error, MAX_INPUT_PIXELS, Operation, Preset, Result,
    VideoStreamInfo, VideoStreamKind,
    process::{self, Directory, ToolPaths},
    work::Stop,
};
use serde::Deserialize;
use std::{fs::File, path::Path};
use weft_plugin_sdk::ProgressPhase;

const MAX_PACKETS: usize = 16_384;

#[derive(Deserialize)]
pub(crate) struct Probe {
    streams: Vec<Stream>,
    #[serde(default)]
    packets: Vec<Packet>,
}
#[derive(Deserialize)]
struct Stream {
    index: u32,
    codec_name: String,
    codec_type: String,
    time_base: String,
    width: Option<u32>,
    height: Option<u32>,
    pix_fmt: Option<String>,
    sample_rate: Option<String>,
    channels: Option<u32>,
    channel_layout: Option<String>,
    color_transfer: Option<String>,
    color_primaries: Option<String>,
    #[serde(default)]
    side_data_list: Vec<serde_json::Value>,
}
#[derive(Deserialize)]
struct Packet {
    stream_index: u32,
    pts: Option<i64>,
    dts: Option<i64>,
    duration: Option<i64>,
    data_hash: Option<String>,
}

fn probe(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    file: &str,
    packets: bool,
    stop: &Stop,
) -> Result<Probe> {
    probe_with_pid(tools, lock, directory, file, packets, "tool.pid", stop)
}

fn probe_with_pid(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    file: &str,
    packets: bool,
    pid_file: &'static str,
    stop: &Stop,
) -> Result<Probe> {
    let mut args: Vec<String> = [
        "-v",
        "error",
        "-max_alloc",
        "67108864",
        "-cpucount",
        "2",
        "-protocol_whitelist",
        "file",
        "-format_whitelist",
        "mov,matroska,webm",
        "-threads",
        "2",
        "-show_streams",
        "-of",
        "json",
    ]
    .into_iter()
    .map(Into::into)
    .collect();
    if packets {
        args.extend(
            ["-show_packets", "-show_data_hash", "sha256"]
                .into_iter()
                .map(Into::into),
        );
    }
    args.extend(["-show_entries".into(),
        "stream=index,codec_name,codec_type,time_base,width,height,pix_fmt,sample_rate,channels,channel_layout,color_transfer,color_primaries:stream_side_data=rotation:packet=stream_index,pts,dts,duration,data_hash".into(), file.into()]);
    let bytes = process::run(
        tools,
        "ffprobe",
        &args,
        Some(Directory::with_pid_file(directory, lock, pid_file)),
        stop,
        process::CAPTURE_BYTES,
    )?;
    let value: Probe = serde_json::from_slice(&bytes).map_err(|_| Error::Media("ffprobe JSON"))?;
    if value.streams.is_empty() || value.streams.len() > 128 || value.packets.len() > MAX_PACKETS {
        return Err(Error::Capacity);
    }
    for stream in &value.streams {
        time_base(&stream.time_base)?;
        if stream.codec_type == "video" {
            let (width, height) = dimensions(stream)?;
            if u64::from(width) * u64::from(height) > MAX_INPUT_PIXELS {
                return Err(Error::Capacity);
            }
        }
    }
    Ok(value)
}

pub(crate) fn inspect(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    stop: &Stop,
) -> Result<Vec<VideoStreamInfo>> {
    stream_facts(probe(tools, lock, directory, "input", false, stop)?)
}

fn stream_facts(probe: Probe) -> Result<Vec<VideoStreamInfo>> {
    let streams = probe
        .streams
        .into_iter()
        .map(|stream| {
            Ok(VideoStreamInfo {
                index: stream.index,
                kind: match stream.codec_type.as_str() {
                    "video" => VideoStreamKind::Video,
                    "audio" => VideoStreamKind::Audio,
                    "subtitle" => VideoStreamKind::Subtitle,
                    _ => VideoStreamKind::Other,
                },
                codec: stream.codec_name,
                time_base: stream.time_base,
                width: stream.width,
                height: stream.height,
                sample_rate: stream
                    .sample_rate
                    .map(|value| {
                        value
                            .parse()
                            .map_err(|_| Error::Media("stream sample rate"))
                    })
                    .transpose()?,
                channels: stream.channels,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    validate_streams(&streams)?;
    Ok(streams)
}

pub(crate) fn validate_streams(streams: &[VideoStreamInfo]) -> Result<()> {
    if streams.is_empty() || streams.len() > 128 {
        return Err(Error::Capacity);
    }
    let mut indices = std::collections::BTreeSet::new();
    for stream in streams {
        if !indices.insert(stream.index) || stream.codec.is_empty() || stream.codec.contains('\0') {
            return Err(Error::Media("stream identity"));
        }
        time_base(&stream.time_base)?;
        if stream.kind == VideoStreamKind::Video {
            match (stream.width, stream.height) {
                (Some(width), Some(height)) if width > 0 && height > 0 => {
                    if u64::from(width) * u64::from(height) > MAX_INPUT_PIXELS {
                        return Err(Error::Capacity);
                    }
                }
                _ => return Err(Error::Media("missing video dimensions")),
            }
        }
    }
    Ok(())
}

fn input_args() -> Vec<String> {
    [
        "-nostdin",
        "-v",
        "error",
        "-xerror",
        "-n",
        "-max_alloc",
        "67108864",
        "-cpucount",
        "2",
        "-filter_threads",
        "2",
        "-filter_complex_threads",
        "2",
        "-protocol_whitelist",
        "file",
        "-format_whitelist",
        "mov,matroska,webm",
        "-threads",
        "2",
        "-i",
        "input",
    ]
    .into_iter()
    .map(Into::into)
    .collect()
}

fn stream(probe: &Probe, index: u32) -> Result<&Stream> {
    probe
        .streams
        .iter()
        .find(|stream| stream.index == index)
        .ok_or(Error::Media("selected stream is absent"))
}

fn movie_timescale(source: &Probe, streams: &[u32]) -> Result<i128> {
    let (first, rest) = streams.split_first().ok_or(Error::Invalid(
        "select one to eight sorted distinct stream indices",
    ))?;
    let mut maximum = time_base(&stream(source, *first)?.time_base)?.1;
    for index in rest {
        maximum = maximum.max(time_base(&stream(source, *index)?.time_base)?.1);
    }
    Ok(maximum)
}

pub(crate) fn generate(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &DerivationRequest,
    stop: &Stop,
    defer_progress: bool,
) -> Result<(Probe, bool)> {
    let mut probing = Stage::unknown(
        (!defer_progress)
            .then_some(stop.progress.as_ref())
            .flatten(),
        ProgressPhase::Probe,
    )?;
    let source = probe(tools, lock, directory, "input", true, stop)?;
    probing.finish()?;
    let mut args = input_args();
    args.splice(0..0, FFMPEG_ARGS.into_iter().map(Into::into));
    match &request.operation {
        Operation::Remux { container, streams } => {
            for index in streams {
                if !matches!(
                    stream(&source, *index)?.codec_type.as_str(),
                    "video" | "audio" | "subtitle"
                ) {
                    return Err(Error::Media(
                        "remux supports explicitly selected video/audio/subtitle streams",
                    ));
                }
                args.extend(["-map".into(), format!("0:{index}")]);
            }
            args.extend(
                [
                    "-c",
                    "copy",
                    "-copyts",
                    "-avoid_negative_ts",
                    "disabled",
                    "-fflags",
                    "+bitexact",
                    "-map_metadata",
                    "-1",
                    "-map_chapters",
                    "-1",
                    "-f",
                ]
                .into_iter()
                .map(Into::into),
            );
            args.push(
                match container {
                    Container::Mp4 => "mp4",
                    Container::Matroska => "matroska",
                }
                .into(),
            );
            if *container == Container::Mp4 {
                // Keep MP4 edit-list rounding within the selected streams' tick precision.
                args.extend([
                    "-movie_timescale".into(),
                    movie_timescale(&source, streams)?.to_string(),
                ]);
            }
        }
        Operation::H264Proxy {
            video_stream,
            audio,
            max_edge,
            crf,
            preset,
        } => {
            let video = stream(&source, *video_stream)?;
            if video.codec_type != "video"
                || video
                    .color_transfer
                    .as_deref()
                    .is_some_and(|value| matches!(value, "smpte2084" | "arib-std-b67"))
                || video.color_primaries.as_deref() == Some("bt2020")
            {
                return Err(Error::Media(
                    "proxy recipe requires SDR video; no implicit tone mapping",
                ));
            }
            args.extend(["-map".into(), format!("0:{video_stream}")]);
            if let Some(audio) = audio {
                let original = stream(&source, audio.stream)?;
                let (rate, channels) = audio_format(original)?;
                // The native AAC encoder clamps above 6144 bits/channel/frame.
                // Reject that request instead of silently changing its bitrate.
                if audio.bitrate_kbps * 1000 > rate * channels * 6 {
                    return Err(Error::Media(
                        "requested AAC bitrate exceeds the source format limit",
                    ));
                }
                args.extend([
                    "-map".into(),
                    format!("0:{}", audio.stream),
                    "-c:a".into(),
                    "aac".into(),
                    "-b:a".into(),
                    format!("{}k", audio.bitrate_kbps),
                    "-ar".into(),
                    rate.to_string(),
                    "-aac_coder".into(),
                    "twoloop".into(),
                    "-profile:a".into(),
                    "aac_low".into(),
                ]);
            }
            args.extend(["-c:v".into(), "libx264".into(), "-preset".into(), match preset { Preset::Veryfast => "veryfast", Preset::Medium => "medium" }.into(),
                "-crf".into(), crf.to_string(), "-pix_fmt".into(), "yuv420p".into(), "-bf".into(), "0".into(),
                "-vf".into(), format!("scale=w='min(iw,{max_edge})':h='min(ih,{max_edge})':force_original_aspect_ratio=decrease:force_divisible_by=2:flags=lanczos"),
                "-fps_mode".into(), "passthrough".into(), "-copyts".into(), "-avoid_negative_ts".into(), "disabled".into(),
                "-map_metadata".into(), "-1".into(), "-map_chapters".into(), "-1".into(), "-f".into(), "mp4".into()]);
        }
        _ => return Err(Error::Invalid("video operation required")),
    }
    args.extend([
        "-threads".into(),
        "2".into(),
        "-max_muxing_queue_size".into(),
        "128".into(),
        "-muxing_queue_data_threshold".into(),
        "1048576".into(),
        format!("output.{}", request.operation.extension()),
    ]);
    // copyts uses a tool-specific report baseline. Until the pinned tool's
    // normalization is proven, report raw microseconds with an unknown total.
    let phase = if matches!(request.operation, Operation::Remux { .. }) {
        ProgressPhase::Remux
    } else {
        ProgressPhase::Transcode
    };
    let reported = process::run_progress(
        tools,
        &args,
        Directory::new(directory, lock),
        stop,
        phase,
        defer_progress,
    )?;
    Ok((source, reported))
}

fn ffmpeg_supports_demux_time_base(tools: &crate::ToolIdentity) -> bool {
    let crate::ToolIdentity::Ffmpeg { ffmpeg, .. } = tools else {
        return false;
    };
    let Some(rest) = ffmpeg.version.strip_prefix("ffmpeg version ") else {
        return false;
    };
    let major = rest.split(['.', '-', ' ']).next().unwrap_or("");
    major.parse::<u32>().is_ok_and(|value| value >= 7)
}

pub(crate) fn verify(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &DerivationRequest,
    source: &Probe,
    stop: &Stop,
) -> Result<()> {
    let file = format!("output.{}", request.operation.extension());
    if ffmpeg_supports_demux_time_base(&request.tools) {
        return stop
            .parallel(
                |stop| {
                    let output =
                        probe_with_pid(tools, lock, directory, &file, true, "probe.pid", stop)?;
                    validate_output(request, source, &output)
                },
                |stop| decode_verify(tools, lock, directory, &file, None, stop),
            )
            .map(|_| ());
    }
    let output = probe(tools, lock, directory, &file, true, stop)?;
    validate_output(request, source, &output)?;
    let mut videos: Vec<_> = output
        .streams
        .iter()
        .filter(|stream| stream.codec_type == "video")
        .collect();
    // Match the video-only order selected by -map 0:v?.
    videos.sort_by_key(|stream| stream.index);
    let bases: Vec<_> = videos
        .into_iter()
        .map(|stream| stream.time_base.as_str())
        .collect();
    decode_verify(tools, lock, directory, &file, Some(&bases), stop)
}

fn validate_output(request: &DerivationRequest, source: &Probe, output: &Probe) -> Result<()> {
    match &request.operation {
        Operation::Remux { streams, .. } => {
            if output.streams.len() != streams.len() {
                return Err(Error::Media("remux stream count changed"));
            }
            for (index, target) in streams.iter().zip(&output.streams) {
                let original = stream(source, *index)?;
                if (
                    original.codec_name.as_str(),
                    original.codec_type.as_str(),
                    original.width,
                    original.height,
                    &original.sample_rate,
                    original.channels,
                ) != (
                    target.codec_name.as_str(),
                    target.codec_type.as_str(),
                    target.width,
                    target.height,
                    &target.sample_rate,
                    target.channels,
                ) {
                    return Err(Error::Media("remux stream properties changed"));
                }
                let before: Vec<_> = source
                    .packets
                    .iter()
                    .filter(|packet| packet.stream_index == *index)
                    .collect();
                let after: Vec<_> = output
                    .packets
                    .iter()
                    .filter(|packet| packet.stream_index == target.index)
                    .collect();
                remux_packets(original, target, &before, &after)?;
            }
        }
        Operation::H264Proxy {
            video_stream,
            audio,
            max_edge,
            ..
        } => {
            let video = output
                .streams
                .first()
                .ok_or(Error::Media("missing proxy video"))?;
            let (width, height) = dimensions(video)?;
            if output.streams.len() != 1 + usize::from(audio.is_some())
                || video.codec_name != "h264"
                || video.pix_fmt.as_deref() != Some("yuv420p")
                || width.max(height) > *max_edge
                || !width.is_multiple_of(2)
                || !height.is_multiple_of(2)
                || video.side_data_list.iter().any(|value| {
                    value
                        .get("rotation")
                        .and_then(serde_json::Value::as_i64)
                        .is_some_and(|rotation| rotation != 0)
                })
            {
                return Err(Error::Media("proxy codec, dimensions, tracks or rotation"));
            }
            if let Some(audio) = audio {
                let original = stream(source, audio.stream)?;
                let target = output
                    .streams
                    .get(1)
                    .ok_or(Error::Media("missing proxy audio"))?;
                let (rate, _) = audio_format(original)?;
                if target.codec_name != "aac"
                    || audio_format(target)? != audio_format(original)?
                    || target.channel_layout != original.channel_layout
                {
                    return Err(Error::Media(
                        "proxy audio codec, rate or channel layout changed",
                    ));
                }
                let before = audio_span(source, original.index)?;
                let after = audio_span(output, target.index)?;
                // AAC uses 1024 samples of encoder priming and a final partial
                // frame. Permit at most two AAC frames plus muxer tick rounding.
                for (before, after) in [(before.0, after.0), (before.1, after.1)] {
                    time_with_tolerance(
                        Some(before),
                        &original.time_base,
                        Some(after),
                        &target.time_base,
                        2048,
                        rate,
                    )?;
                }
            }
            // Preserve one packet/frame per source video picture with passthrough timing.
            // The actual decode below verifies the finished bitstream as well.
            let original = stream(source, *video_stream)?;
            let before: Vec<_> = source
                .packets
                .iter()
                .filter(|packet| packet.stream_index == *video_stream)
                .collect();
            let after: Vec<_> = output
                .packets
                .iter()
                .filter(|packet| packet.stream_index == video.index)
                .collect();
            if before.is_empty() || before.len() != after.len() {
                return Err(Error::Media("proxy video truncated or duplicated"));
            }
            // Packet storage order differs for input B frames; compare the display timeline.
            let mut before_pts: Vec<_> = before.iter().map(|packet| packet.pts).collect();
            let mut after_pts: Vec<_> = after.iter().map(|packet| packet.pts).collect();
            before_pts.sort();
            after_pts.sort();
            for (before, after) in before_pts.into_iter().zip(after_pts) {
                same_time(before, &original.time_base, after, &video.time_base)?;
            }
        }
        _ => return Err(Error::Invalid("video verification operation")),
    }
    Ok(())
}

fn decode_verify(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    file: &str,
    time_bases: Option<&[&str]>,
    stop: &Stop,
) -> Result<()> {
    let mut args = [
        "-nostdin",
        "-v",
        "error",
        "-xerror",
        "-max_alloc",
        "67108864",
        "-cpucount",
        "2",
        "-filter_threads",
        "2",
        "-protocol_whitelist",
        "file",
        "-format_whitelist",
        "mov,matroska,webm",
        "-threads",
        "2",
        "-i",
        file,
        "-map",
        "0:v?",
        "-map",
        "0:a?",
        "-threads",
        "2",
        // Preserve every decoded video frame in the demuxer time base.
        // A frame-rate time base can merge distinct VFR timestamps in the null sink.
        "-fps_mode:v",
        "passthrough",
    ]
    .into_iter()
    .map(Into::into)
    .collect::<Vec<_>>();
    match time_bases {
        Some(bases) => {
            for (ordinal, base) in bases.iter().enumerate() {
                args.extend([format!("-enc_time_base:v:{ordinal}"), (*base).to_owned()]);
            }
        }
        None => {
            args.extend(["-enc_time_base:v".into(), "demux".into()]);
        }
    }
    args.extend(["-f".into(), "null".into(), "-".into()]);
    process::run(
        tools,
        "ffmpeg",
        &args,
        Some(Directory::new(directory, lock)),
        stop,
        64 * 1024,
    )?;
    Ok(())
}

fn remux_packets(
    original: &Stream,
    target: &Stream,
    before: &[&Packet],
    after: &[&Packet],
) -> Result<()> {
    if before.is_empty() || before.len() != after.len() {
        return Err(Error::Media("remux packet count changed"));
    }
    let leading = before
        .iter()
        .take_while(|packet| packet.dts.is_none())
        .count();
    let generated = original.codec_type == "video"
        && after[..leading].iter().any(|packet| packet.dts.is_some());
    for (ordinal, (before, after)) in before.iter().zip(after).enumerate() {
        if before.data_hash.is_none() || before.data_hash != after.data_hash {
            return Err(Error::Media("remux packet payload changed"));
        }
        same_time(
            before.pts,
            &original.time_base,
            after.pts,
            &target.time_base,
        )?;
        if !generated || ordinal >= leading {
            same_time(
                before.dts,
                &original.time_base,
                after.dts,
                &target.time_base,
            )?;
        }
        // Matroska may omit packet durations; compare whenever both containers expose one.
        if before.duration.is_some() && after.duration.is_some() {
            same_time(
                before.duration,
                &original.time_base,
                after.duration,
                &target.time_base,
            )?;
        }
    }
    if generated {
        // AVPacket permits absent DTS. Prove only a leading video prefix from
        // the first known source DTS, never from output timestamps or a rate.
        let mut expected = before
            .get(leading)
            .and_then(|packet| packet.dts)
            .ok_or(Error::Media("remux leading video DTS has no source anchor"))?;
        for (before, after) in before[..leading].iter().zip(&after[..leading]).rev() {
            let duration = before
                .duration
                .filter(|value| *value > 0)
                .ok_or(Error::Media(
                    "remux leading video DTS requires positive source durations",
                ))?;
            let pts = before
                .pts
                .ok_or(Error::Media("remux leading video DTS requires source PTS"))?;
            expected = expected
                .checked_sub(duration)
                .ok_or(Error::Media("remux leading video DTS overflow"))?;
            if expected > pts {
                return Err(Error::Media("remux leading video DTS exceeds PTS"));
            }
            if let Some(dts) = after.dts {
                same_time(
                    Some(expected),
                    &original.time_base,
                    Some(dts),
                    &target.time_base,
                )?;
                if !after.pts.is_some_and(|pts| dts <= pts) {
                    return Err(Error::Media("remux leading video DTS exceeds PTS"));
                }
            }
        }
    }
    Ok(())
}

fn dimensions(stream: &Stream) -> Result<(u32, u32)> {
    match (stream.width, stream.height) {
        (Some(width), Some(height)) if width > 0 && height > 0 => Ok((width, height)),
        _ => Err(Error::Media("missing video dimensions")),
    }
}

fn audio_format(stream: &Stream) -> Result<(u32, u32)> {
    let rate = stream
        .sample_rate
        .as_deref()
        .and_then(|value| value.parse().ok());
    match (stream.codec_type.as_str(), rate, stream.channels) {
        ("audio", Some(rate), Some(channels))
            if [
                96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000,
                7350,
            ]
            .contains(&rate)
                && (1..=8).contains(&channels) =>
        {
            Ok((rate, channels))
        }
        _ => Err(Error::Media(
            "proxy requires an AAC-supported source rate and 1..8 channels",
        )),
    }
}

fn audio_span(probe: &Probe, index: u32) -> Result<(i64, i64)> {
    let mut start = i64::MAX;
    let mut end = i64::MIN;
    for packet in probe
        .packets
        .iter()
        .filter(|packet| packet.stream_index == index)
    {
        let pts = packet
            .pts
            .ok_or(Error::Media("missing audio presentation timestamp"))?;
        let duration = packet
            .duration
            .filter(|value| *value > 0)
            .ok_or(Error::Media("missing audio packet duration"))?;
        start = start.min(pts);
        end = end.max(
            pts.checked_add(duration)
                .ok_or(Error::Media("audio timestamp overflow"))?,
        );
    }
    if start >= end {
        return Err(Error::Media("proxy audio is empty or truncated"));
    }
    Ok((start, end))
}

fn time_base(value: &str) -> Result<(i128, i128)> {
    let (numerator, denominator) = value
        .split_once('/')
        .ok_or(Error::Media("stream time base"))?;
    let numerator = numerator
        .parse::<i128>()
        .map_err(|_| Error::Media("stream time base"))?;
    let denominator = denominator
        .parse::<i128>()
        .map_err(|_| Error::Media("stream time base"))?;
    if !(1..=1_000_000_000).contains(&numerator) || !(1..=1_000_000_000).contains(&denominator) {
        return Err(Error::Media("stream time base bounds"));
    }
    Ok((numerator, denominator))
}

fn same_time(
    before: Option<i64>,
    before_base: &str,
    after: Option<i64>,
    after_base: &str,
) -> Result<()> {
    time_with_tolerance(before, before_base, after, after_base, 0, 1)
}

fn time_with_tolerance(
    before: Option<i64>,
    before_base: &str,
    after: Option<i64>,
    after_base: &str,
    samples: u32,
    sample_rate: u32,
) -> Result<()> {
    match (before, after) {
        (None, None) => Ok(()),
        (Some(before), Some(after)) => {
            let (bn, bd) = time_base(before_base)?;
            let (an, ad) = time_base(after_base)?;
            // i64 timestamps and <=1e9 rational terms fit i128. One tick in
            // each time base permits only the muxer's integer rescaling error.
            let delta = (i128::from(before) * bn * ad - i128::from(after) * an * bd).abs();
            let padding = i128::from(samples) * bd * ad / i128::from(sample_rate);
            if delta <= bn * ad + an * bd + padding {
                Ok(())
            } else {
                Err(Error::Media("packet timestamp changed"))
            }
        }
        _ => Err(Error::Media("packet timestamp availability changed")),
    }
}

#[cfg(test)]
mod remux_tests;

#[cfg(test)]
mod probe_tests {
    use super::*;

    #[test]
    fn facts_keep_actual_sparse_indices_kinds_and_optional_properties() {
        let probe: Probe = serde_json::from_value(serde_json::json!({"streams": [
            {"index": 9, "codec_name": "h264", "codec_type": "video", "time_base": "1/90000", "width": 1920, "height": 1080},
            {"index": 3, "codec_name": "aac", "codec_type": "audio", "time_base": "1/48000", "sample_rate": "48000", "channels": 2},
            {"index": 17, "codec_name": "subrip", "codec_type": "subtitle", "time_base": "1/1000"},
            {"index": 4, "codec_name": "bin_data", "codec_type": "data", "time_base": "1/1000"}
        ]})).unwrap();
        let facts = stream_facts(probe).unwrap();
        assert_eq!(
            facts.iter().map(|stream| stream.index).collect::<Vec<_>>(),
            [9, 3, 17, 4]
        );
        assert_eq!(
            facts.iter().map(|stream| stream.kind).collect::<Vec<_>>(),
            [
                VideoStreamKind::Video,
                VideoStreamKind::Audio,
                VideoStreamKind::Subtitle,
                VideoStreamKind::Other
            ]
        );
        assert_eq!((facts[0].width, facts[0].height), (Some(1920), Some(1080)));
        assert_eq!(facts[0].codec, "h264");
        assert_eq!(facts[0].time_base, "1/90000");
        assert_eq!(facts[0].sample_rate, None);
        assert_eq!(
            (facts[1].sample_rate, facts[1].channels),
            (Some(48000), Some(2))
        );
        assert_eq!((facts[1].width, facts[1].height), (None, None));
        assert_eq!(facts[2].codec, "subrip");
        assert_eq!(facts[3].channels, None);
        let mut duplicate = facts.clone();
        duplicate[1].index = duplicate[0].index;
        assert!(matches!(
            validate_streams(&duplicate),
            Err(Error::Media("stream identity"))
        ));
        let mut invalid = facts;
        invalid[0].time_base = "0/0".into();
        assert!(validate_streams(&invalid).is_err());
    }

    #[test]
    fn invalid_sample_rate_is_rejected_without_inventing_audio_facts() {
        let probe: Probe = serde_json::from_value(serde_json::json!({"streams": [
            {"index": 7, "codec_name": "aac", "codec_type": "audio", "time_base": "1/48000", "sample_rate": "unknown"}
        ]})).unwrap();
        assert!(matches!(
            stream_facts(probe),
            Err(Error::Media("stream sample rate"))
        ));
    }

    #[test]
    fn demux_time_base_detection_matches_ffmpeg_7_plus() {
        let make = |version: &str| {
            let fp = crate::ToolFingerprint {
                version: version.into(),
                executable_blake3: "a".repeat(64),
                version_output_blake3: "b".repeat(64),
            };
            crate::ToolIdentity::Ffmpeg {
                ffmpeg: fp.clone(),
                ffprobe: fp,
            }
        };
        assert!(!ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version 5.1.9-0+deb12u1 Copyright (c) 2000-2026"
        )));
        assert!(!ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version 6.1.1 Copyright (c) 2000-2024"
        )));
        assert!(!ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version N-118000-gabcdef"
        )));
        assert!(ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version 7.0 Copyright (c) 2000-2024"
        )));
        assert!(ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version 7.1.1-Jellyfin Copyright (c) 2000-2024"
        )));
        assert!(ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version 8.1 Copyright (c) 2000-2026"
        )));
        assert!(ffmpeg_supports_demux_time_base(&make(
            "ffmpeg version 9.0.2 Copyright (c) 2000-2026"
        )));
    }
}
