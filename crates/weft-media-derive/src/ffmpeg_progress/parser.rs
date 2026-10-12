use super::{BATCH_BYTES, BATCH_KEYS, Error, LINE_BYTES, Result, STREAM_BYTES};

/// Only out_time_us is interpreted as media time. out_time_ms and total_size
/// are checked for malformed numbers but never used as time or source bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Batch {
    pub out_time_us: Option<i64>,
    pub ended: bool,
}

#[derive(Default)]
pub struct Parser {
    line: Vec<u8>,
    bytes: usize,
    batch_bytes: usize,
    keys: usize,
    seen: u8,
    time: Option<i64>,
    ended: bool,
}

impl Parser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Consumes arbitrary pipe chunks and emits each complete batch immediately.
    /// Holds at most one 1 KiB line and fixed counters, never a stream history.
    pub fn push(&mut self, bytes: &[u8], mut batch: impl FnMut(Batch) -> Result<()>) -> Result<()> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= STREAM_BYTES)
            .ok_or(Error::StreamLimit)?;
        for &byte in bytes {
            if self.ended {
                return Err(Error::AfterEnd);
            }
            self.batch_bytes += 1;
            if self.batch_bytes > BATCH_BYTES {
                return Err(Error::BatchLimit);
            }
            if byte == b'\n' {
                if let Some(value) = self.line()? {
                    batch(value)?;
                }
                self.line.clear();
            } else {
                if self.line.len() >= LINE_BYTES {
                    return Err(Error::LineLimit);
                }
                self.line.push(byte);
            }
        }
        Ok(())
    }

    pub fn finish(&self) -> Result<()> {
        if !self.ended || !self.line.is_empty() || self.keys != 0 {
            return Err(Error::Incomplete);
        }
        Ok(())
    }

    fn line(&mut self) -> Result<Option<Batch>> {
        self.keys += 1;
        if self.keys > BATCH_KEYS {
            return Err(Error::BatchLimit);
        }
        let line = std::str::from_utf8(&self.line)
            .map_err(|_| Error::Field)?
            .trim_end_matches('\r');
        let (key, value) = line.split_once('=').ok_or(Error::Field)?;
        if key.is_empty()
            || !key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_graphic() || byte == b' ')
        {
            return Err(Error::Field);
        }
        let flag = match key {
            "out_time_us" => 1,
            "out_time_ms" => 2,
            "total_size" => 4,
            "progress" => 8,
            _ => 0,
        };
        if flag != 0 && self.seen & flag != 0 {
            return Err(Error::Duplicate);
        }
        self.seen |= flag;
        match key {
            "out_time_us" => self.time = number(value)?,
            "out_time_ms" => {
                number(value)?;
            }
            "total_size" => {
                if number(value)?.is_some_and(|value| value < 0) {
                    return Err(Error::Number);
                }
            }
            "progress" => {
                let ended = match value {
                    "continue" => false,
                    "end" => true,
                    _ => return Err(Error::Field),
                };
                if self.seen & 1 == 0 {
                    return Err(Error::Incomplete);
                }
                let batch = Batch {
                    out_time_us: self.time,
                    ended,
                };
                self.batch_bytes = 0;
                self.keys = 0;
                self.seen = 0;
                self.time = None;
                self.ended = ended;
                return Ok(Some(batch));
            }
            _ => (),
        }
        Ok(None)
    }
}

fn number(value: &str) -> Result<Option<i64>> {
    if value == "N/A" {
        return Ok(None);
    }
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Number);
    }
    value.parse().map(Some).map_err(|_| Error::Number)
}
