//! Optional display matching for single-video, constant-rate ISO BMFF files.
//! Walk box headers by offset, skipping media data and large sample tables.
use MediaError::{InvalidInput, Unsupported};
use std::{
    ffi::c_void,
    ptr,
    sync::{Arc, Weak},
    time::Duration,
};
use weft_media::{
    CancellationToken, Generation, MediaError, MediaPhase, MediaResult, MediaSession, ReadBuffer,
    WorkPriority,
};

const MAX_BOXES: usize = 192;
const MAX_BYTES: usize = 96 * 1024;
const MAX_ENTRY: usize = 64 * 1024;
const PROBE_TIME: Duration = Duration::from_secs(2);

pub struct DisplayCriteria {
    session: Weak<MediaSession>,
    generation: Generation,
    stop: CancellationToken,
    entry: Box<[u8]>,
    rate: f32,
}

impl DisplayCriteria {
    pub fn refresh_rate(&self) -> f32 {
        self.rate
    }

    fn check(&self) -> MediaResult<()> {
        if self.stop.is_cancelled() {
            return Err(MediaError::Cancelled);
        }
        let state = self.session.upgrade().ok_or(MediaError::Closed)?.snapshot();
        if matches!(
            state.phase,
            MediaPhase::Closing | MediaPhase::Closed | MediaPhase::Failed | MediaPhase::Unsupported
        ) {
            return Err(MediaError::Closed);
        }
        if state.generation != self.generation {
            return Err(MediaError::Stale);
        }
        Ok(())
    }

    /// Transfer one new +1 CMVideoFormatDescription to Swift per successful call.
    /// Consume it with takeRetainedValue() even if the window has disappeared.
    pub fn retained_format_description(&self) -> Option<u64> {
        self.check().ok()?;
        let mut out = ptr::null();
        // SAFETY: The immutable, validated big-endian sample entry is live for
        // this synchronous call. The SDK takes a byte pointer and size_t, a
        // nullable allocator, the ISO flavor and a writable retained out slot.
        let status = unsafe {
            CMVideoFormatDescriptionCreateFromBigEndianImageDescriptionData(
                ptr::null(),
                self.entry.as_ptr(),
                self.entry.len(),
                CFStringGetSystemEncoding(),
                kCMImageDescriptionFlavor_ISOFamily,
                &mut out,
            )
        };
        (status == 0 && !out.is_null()).then_some(out as u64)
    }
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    fn CFStringGetSystemEncoding() -> u32;
}

#[link(name = "CoreMedia", kind = "framework")]
unsafe extern "C" {
    static kCMImageDescriptionFlavor_ISOFamily: *const c_void;
    fn CMVideoFormatDescriptionCreateFromBigEndianImageDescriptionData(
        allocator: *const c_void,
        data: *const u8,
        size: usize,
        encoding: u32,
        flavor: *const c_void,
        out: *mut *const c_void,
    ) -> i32;
}

pub async fn probe(
    session: &Arc<MediaSession>,
    generation: Generation,
    stop: &CancellationToken,
) -> MediaResult<DisplayCriteria> {
    let mut reader = Reader {
        session,
        generation,
        bytes: MAX_BYTES,
        boxes: MAX_BOXES,
    };
    // Dropping the in-flight ReadTask cancels it. MediaSession retains the
    // resource lease until actual source I/O drains, even after this deadline.
    let (entry, rate) = tokio::select! {
        biased;
        _ = stop.cancelled() => return Err(MediaError::Cancelled),
        _ = tokio::time::sleep(PROBE_TIME) => return Err(MediaError::Busy),
        result = reader.video() => result?,
    };
    let criteria = DisplayCriteria {
        session: Arc::downgrade(session),
        generation,
        stop: stop.clone(),
        entry,
        rate,
    };
    criteria.check()?;
    Ok(criteria)
}

#[derive(Clone, Copy)]
struct Span {
    start: u64,
    end: u64,
}

struct Children(Vec<([u8; 4], Span)>);

impl Children {
    fn one(&self, name: &[u8; 4]) -> MediaResult<Span> {
        let mut found = self.0.iter().filter(|(kind, _)| kind == name);
        let span = found.next().ok_or(Unsupported)?.1;
        if found.next().is_some() {
            return Err(InvalidInput);
        }
        Ok(span)
    }
}

struct Reader<'a> {
    session: &'a Arc<MediaSession>,
    generation: Generation,
    bytes: usize,
    boxes: usize,
}

impl Reader<'_> {
    async fn prefix(&mut self, span: Span, length: usize) -> MediaResult<ReadBuffer> {
        if span.end - span.start < length as u64 {
            return Err(InvalidInput);
        }
        self.bytes = self.bytes.checked_sub(length).ok_or(Unsupported)?;
        self.session
            .read_at(self.generation, span.start, length, WorkPriority::Visible)?
            .wait()
            .await
    }

    async fn children(&mut self, mut parent: Span) -> MediaResult<Children> {
        let mut boxes = Vec::new();
        while parent.start < parent.end {
            self.boxes = self.boxes.checked_sub(1).ok_or(Unsupported)?;
            let header = self.prefix(parent, 8).await?;
            let data = header.bytes()?;
            let kind = data[4..8].try_into().unwrap();
            let (size, header_size) = match word(data, 0)? {
                0 => (parent.end - parent.start, 8),
                1 => {
                    let large = self
                        .prefix(
                            Span {
                                start: parent.start + 8,
                                ..parent
                            },
                            8,
                        )
                        .await?;
                    (u64::from_be_bytes(large.bytes()?.try_into().unwrap()), 16)
                }
                size => (u64::from(size), 8),
            };
            if size < header_size || size > parent.end - parent.start {
                return Err(InvalidInput);
            }
            let end = parent.start + size;
            boxes.push((
                kind,
                Span {
                    start: parent.start + header_size,
                    end,
                },
            ));
            parent.start = end;
        }
        Ok(Children(boxes))
    }

    async fn video(&mut self) -> MediaResult<(Box<[u8]>, f32)> {
        let file = Span {
            start: 0,
            end: self.session.snapshot().source.size,
        };
        let root = self.children(file).await?;
        root.one(b"ftyp")?;
        let movie = self.children(root.one(b"moov")?).await?;
        let mut video = None;
        for (kind, track) in movie.0 {
            if &kind == b"mvex" {
                return Err(Unsupported);
            }
            if &kind != b"trak" {
                continue;
            }
            let track = self.children(track).await?;
            let media = self.children(track.one(b"mdia")?).await?;
            let handler = self.prefix(media.one(b"hdlr")?, 12).await?;
            if &handler.bytes()?[8..12] == b"vide" && video.replace(media).is_some() {
                return Err(Unsupported);
            }
        }
        let media = video.ok_or(Unsupported)?;
        let header = self.prefix(media.one(b"mdhd")?, 24).await?;
        let data = header.bytes()?;
        let scale = word(
            data,
            match data[0] {
                0 => 12,
                1 => 20,
                _ => return Err(Unsupported),
            },
        )?;
        drop(header);
        let info = self.children(media.one(b"minf")?).await?;
        let table = self.children(info.one(b"stbl")?).await?;
        let timing = table.one(b"stts")?;
        if timing.end - timing.start != 16 {
            return Err(Unsupported);
        }
        let timing = self.prefix(timing, 16).await?;
        let rate = frame_rate(scale, timing.bytes()?)?;
        drop(timing);
        let description = table.one(b"stsd")?;
        let length = description.end - description.start;
        if length > (MAX_ENTRY + 8) as u64 {
            return Err(Unsupported);
        }
        let description = self.prefix(description, length as usize).await?;
        let entry = sample_entry(description.bytes()?, &mut self.boxes)?;
        Ok((entry.into(), rate))
    }
}

fn word(data: &[u8], at: usize) -> MediaResult<u32> {
    Ok(u32::from_be_bytes(
        data.get(at..at + 4)
            .ok_or(InvalidInput)?
            .try_into()
            .unwrap(),
    ))
}

fn frame_rate(scale: u32, timing: &[u8]) -> MediaResult<f32> {
    if word(timing, 0)? != 0 || word(timing, 4)? != 1 || word(timing, 8)? == 0 {
        return Err(Unsupported);
    }
    let delta = word(timing, 12)?;
    if delta == 0 {
        return Err(InvalidInput);
    }
    let rate = scale as f64 / delta as f64;
    if !(1.0..=240.0).contains(&rate) {
        return Err(Unsupported);
    }
    Ok(rate as f32)
}

fn sample_entry<'a>(description: &'a [u8], boxes: &mut usize) -> MediaResult<&'a [u8]> {
    if word(description, 0)? != 0 || word(description, 4)? != 1 {
        return Err(Unsupported);
    }
    *boxes = boxes.checked_sub(1).ok_or(Unsupported)?;
    let entry = &description[8..];
    // VisualSampleEntry has 78 fixed bytes after the standard box header.
    if entry.len() < 86
        || word(entry, 0)? as usize != entry.len()
        || entry[32..34] == [0, 0]
        || entry[34..36] == [0, 0]
    {
        return Err(InvalidInput);
    }
    let (config, requires_dv) = match &entry[4..8] {
        b"avc1" | b"avc3" => (b"avcC", false),
        b"hvc1" | b"hev1" => (b"hvcC", false),
        b"dvh1" | b"dvhe" => (b"hvcC", true),
        _ => return Err(Unsupported),
    };
    let mut codec = false;
    let mut dv = false;
    let mut extensions = &entry[86..];
    while !extensions.is_empty() {
        *boxes = boxes.checked_sub(1).ok_or(Unsupported)?;
        let size = word(extensions, 0)? as usize;
        if !(8..=extensions.len()).contains(&size) {
            return Err(InvalidInput);
        }
        let (atom, rest) = extensions.split_at(size);
        match &atom[4..8] {
            name if name == config => {
                let minimum = if config == b"hvcC" { 23 } else { 7 };
                if codec || size < 8 + minimum || atom[8] != 1 {
                    return Err(InvalidInput);
                }
                codec = true;
            }
            b"dvcC" | b"dvvC" => {
                if dv || size < 8 + 24 || config != b"hvcC" {
                    return Err(InvalidInput);
                }
                dv = true;
            }
            _ => {}
        }
        extensions = rest;
    }
    if !codec || (requires_dv && !dv) {
        return Err(Unsupported);
    }
    // Preserve the original fourcc and every extension verbatim. Only
    // CoreMedia interprets codec, color and dynamic-range information.
    Ok(entry)
}

#[cfg(test)]
#[path = "display_criteria_tests.rs"]
mod tests;
