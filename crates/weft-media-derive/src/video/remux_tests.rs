use super::{Error, Packet, Result, Stream, remux_packets};

struct Case {
    original: Stream,
    target: Stream,
    before: Vec<Packet>,
    after: Vec<Packet>,
}

impl Case {
    fn verify(&self) -> Result<()> {
        remux_packets(
            &self.original,
            &self.target,
            &self.before.iter().collect::<Vec<_>>(),
            &self.after.iter().collect::<Vec<_>>(),
        )
    }

    fn rejects(&self, expected: &str) {
        match self.verify() {
            Err(Error::Media(reason)) => assert_eq!(reason, expected),
            other => panic!("expected typed media error {expected:?}, got {other:?}"),
        }
    }
}

fn packet(pts: i64, dts: Option<i64>, duration: i64, hash: &str) -> Packet {
    Packet {
        stream_index: 7,
        pts: Some(pts),
        dts,
        duration: Some(duration),
        data_hash: Some(hash.into()),
    }
}

fn case() -> Case {
    let stream = |index, base| {
        serde_json::from_value(serde_json::json!({
            "index": index, "codec_name": "h264", "codec_type": "video", "time_base": base
        }))
        .unwrap()
    };
    Case {
        original: stream(7, "1/1000"),
        target: stream(2, "1/16000"),
        before: vec![
            packet(44, None, 40, "a"),
            packet(164, Some(44), 40, "b"),
            packet(84, Some(84), 40, "c"),
        ],
        after: vec![
            packet(704, Some(64), 640, "a"),
            packet(2624, Some(704), 640, "b"),
            packet(1344, Some(1344), 640, "c"),
        ],
    }
}

#[test]
fn leading_video_dts_is_proved_from_source_anchor_not_pts() {
    let mut value = case();
    value.verify().unwrap(); // 44 - 40 = 4 ms, not the first PTS of 44 ms.
    value.after[0].dts = Some(704);
    value.rejects("packet timestamp changed");
}

#[test]
fn multiple_missing_dts_use_each_original_duration_in_reverse() {
    let mut value = case();
    value.before = vec![
        packet(20, None, 30, "a"),
        packet(90, None, 20, "b"),
        packet(70, Some(40), 10, "c"),
    ];
    value.after = vec![
        packet(320, Some(-160), 480, "a"),
        packet(1440, Some(320), 320, "b"),
        packet(1120, Some(640), 160, "c"),
    ];
    value.verify().unwrap(); // 40 - 20 = 20; 20 - 30 = -10 ms.
    value.after[0].dts = None;
    value.verify().unwrap(); // An unchanged None/None still needs no output DTS.
    value.before[0].duration = None;
    value.rejects("remux leading video DTS requires positive source durations");
}

#[test]
fn generated_dts_keeps_exact_original_rescale_tick_tolerance() {
    for offset in [-17, 17] {
        let mut value = case();
        value.after[0].dts = Some(64 + offset);
        value.verify().unwrap(); // 1/1000 + 1/16000 = 17 output ticks.
    }
    for offset in [-18, 18] {
        let mut value = case();
        value.after[0].dts = Some(64 + offset);
        value.rejects("packet timestamp changed");
    }
}

#[test]
fn known_dts_loss_or_change_and_internal_holes_still_fail() {
    let mut lost = case();
    lost.after[1].dts = None;
    lost.rejects("packet timestamp availability changed");
    let mut changed = case();
    changed.after[1].dts = Some(736);
    changed.rejects("packet timestamp changed");
    for leading_output in [None, Some(64)] {
        let mut internal = case();
        internal.after[0].dts = leading_output;
        internal.before[2].dts = None;
        internal.rejects("packet timestamp availability changed");
    }
}

#[test]
fn generated_prefix_requires_a_later_original_dts_anchor() {
    let mut value = case();
    for packet in &mut value.before {
        packet.dts = None;
    }
    value.rejects("remux leading video DTS has no source anchor");
    value.before.truncate(1);
    value.after.truncate(1);
    value.rejects("remux leading video DTS has no source anchor");
}

#[test]
fn generated_prefix_requires_positive_source_duration_and_pts() {
    for duration in [None, Some(0), Some(-40)] {
        let mut value = case();
        value.before[0].duration = duration;
        value.after[0].duration = duration.map(|duration| duration * 16);
        value.rejects("remux leading video DTS requires positive source durations");
    }
    let mut value = case();
    value.before[0].pts = None;
    value.after[0].pts = None;
    value.rejects("remux leading video DTS requires source PTS");
}

#[test]
fn generated_dts_cannot_exceed_either_source_or_output_pts() {
    let mut source = case();
    source.before[0].pts = Some(3);
    source.after[0].pts = Some(48);
    source.rejects("remux leading video DTS exceeds PTS");
    let mut output = case();
    output.before[0].pts = Some(4);
    output.after[0].pts = Some(64);
    output.after[0].dts = Some(65); // Within tick tolerance, but after output PTS.
    output.rejects("remux leading video DTS exceeds PTS");
}

#[test]
fn backwards_duration_accumulation_checks_underflow() {
    let mut value = case();
    value.target.time_base = "1/1000".into();
    value.before = vec![packet(0, None, 1, "a"), packet(0, Some(i64::MIN), 1, "b")];
    value.after = vec![
        packet(0, Some(i64::MIN), 1, "a"),
        packet(0, Some(i64::MIN), 1, "b"),
    ];
    value.rejects("remux leading video DTS overflow");
}

#[test]
fn prefix_proof_does_not_relax_pts_payload_order_or_count() {
    let mut pts = case();
    pts.after[0].pts = Some(722);
    pts.rejects("packet timestamp changed");
    pts.after[0].pts = None;
    pts.rejects("packet timestamp availability changed");
    let mut duration = case();
    duration.after[0].duration = Some(658);
    duration.rejects("packet timestamp changed");
    for hash in [None, Some("changed".into())] {
        let mut payload = case();
        payload.after[0].data_hash = hash;
        payload.rejects("remux packet payload changed");
    }
    let mut absent = case();
    absent.before[0].data_hash = None;
    absent.after[0].data_hash = None;
    absent.rejects("remux packet payload changed");
    let mut order = case();
    order.after.swap(0, 1);
    order.rejects("remux packet payload changed");
    let mut count = case();
    count.after.pop();
    count.rejects("remux packet count changed");
    count.before.clear();
    count.after.clear();
    count.rejects("remux packet count changed");
}

#[test]
fn unchanged_absence_and_optional_output_duration_keep_original_policy() {
    let mut duration = case();
    duration.after[0].duration = None;
    duration.verify().unwrap();
    let mut absent = case();
    for packet in absent.before.iter_mut().chain(&mut absent.after) {
        packet.dts = None;
        packet.pts = None;
        packet.duration = None;
    }
    absent.verify().unwrap(); // None/None needs neither a DTS anchor nor inference.
}

#[test]
fn audio_and_subtitle_dts_availability_remain_strict() {
    for kind in ["audio", "subtitle", "data"] {
        let mut value = case();
        value.original.codec_type = kind.into();
        value.target.codec_type = kind.into();
        value.rejects("packet timestamp availability changed");
        value.after[0].dts = None;
        value.verify().unwrap();
    }
}

mod movie_timescale_tests {
    use super::super::{Error, Probe, movie_timescale};

    fn source() -> Probe {
        serde_json::from_value(serde_json::json!({"streams": [
            {"index": 9, "codec_name": "h264", "codec_type": "video", "time_base": "1/90000"},
            {"index": 3, "codec_name": "aac", "codec_type": "audio", "time_base": "1/44100"},
            {"index": 17, "codec_name": "mov_text", "codec_type": "subtitle", "time_base": "1/1000"},
            {"index": 4, "codec_name": "h264", "codec_type": "video", "time_base": "1/1000000000"}
        ]})).unwrap()
    }

    #[test]
    fn only_selected_sparse_indices_determine_movie_precision() {
        let source = source();
        assert_eq!(movie_timescale(&source, &[3, 9]).unwrap(), 90_000);
        assert_eq!(movie_timescale(&source, &[4, 9]).unwrap(), 1_000_000_000);
    }

    #[test]
    fn audio_and_subtitle_selections_do_not_require_video() {
        let source = source();
        assert_eq!(movie_timescale(&source, &[3]).unwrap(), 44_100);
        assert_eq!(movie_timescale(&source, &[17]).unwrap(), 1_000);
        assert_eq!(movie_timescale(&source, &[3, 17]).unwrap(), 44_100);
    }

    #[test]
    fn non_unit_unreduced_and_boundary_time_bases_keep_their_denominators() {
        let mut source = source();
        for (base, expected) in [
            ("2/180000", 180_000),
            ("3/44100", 44_100),
            ("1/1", 1),
            ("1000000000/1", 1),
            ("1/1000000000", 1_000_000_000),
        ] {
            source.streams[0].time_base = base.into();
            assert_eq!(movie_timescale(&source, &[9]).unwrap(), expected);
        }
    }

    #[test]
    fn missing_selection_and_invalid_time_bases_keep_original_errors() {
        let mut source = source();
        assert!(matches!(
            movie_timescale(&source, &[]),
            Err(Error::Invalid(
                "select one to eight sorted distinct stream indices"
            ))
        ));
        assert!(matches!(
            movie_timescale(&source, &[8]),
            Err(Error::Media("selected stream is absent"))
        ));
        for base in ["1", "one/90000", "1/no"] {
            source.streams[0].time_base = base.into();
            assert!(matches!(
                movie_timescale(&source, &[3, 9]),
                Err(Error::Media("stream time base"))
            ));
        }
        for base in [
            "0/90000",
            "-1/90000",
            "1/0",
            "1/-1",
            "1000000001/1",
            "1/1000000001",
        ] {
            source.streams[0].time_base = base.into();
            assert!(matches!(
                movie_timescale(&source, &[3, 9]),
                Err(Error::Media("stream time base bounds"))
            ));
        }
    }
}
