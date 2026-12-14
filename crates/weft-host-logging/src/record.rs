use crate::control::{Counts, Shared};
use serde::Serialize;
use std::{
    error::Error,
    fmt,
    io::{self, Write},
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context};

mod observation;

pub const MAX_RECORD_BYTES: usize = 8 * 1024;
use crate::{MAX_ERROR_DEPTH, MAX_FIELD_BYTES};
pub const MAX_FIELDS: usize = 32;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Rejection {
    Oversized,
    Restricted,
    Formatting,
}

pub(crate) struct EventLayer(pub Arc<Shared>);

impl<S: Subscriber> Layer<S> for EventLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        match encode(event) {
            Ok(record) => self.0.enqueue(record),
            Err(reason) => self.0.rejected(reason),
        }
    }
}

// Explicit source boundaries, not target allowlists or text/URL scrubbing.
const RESTRICTED: &[&str] = &[
    "context",
    "opaque_context",
    "provider_context",
    "credentials",
    "password",
    "authorization",
    "cookie",
    "set_cookie",
    "token",
    "access_token",
    "refresh_token",
    "secret",
    "private_key",
    "database_url",
    "request",
    "response",
];

fn encode(event: &Event<'_>) -> Result<Encoded, Rejection> {
    let meta = event.metadata();
    for (index, field) in meta.fields().iter().enumerate() {
        if RESTRICTED
            .iter()
            .any(|name| field.name().eq_ignore_ascii_case(name))
        {
            return Err(Rejection::Restricted);
        }
        if index >= MAX_FIELDS || field.name().len() > 128 {
            return Err(Rejection::Oversized);
        }
    }
    if meta.target().len() > 256 {
        return Err(Rejection::Oversized);
    }
    let mut visitor = Visitor {
        output: Bounded::new(),
        first: true,
        rejected: None,
    };
    visitor.raw(b"{\"level\":");
    visitor.value(meta.level().as_str());
    visitor.raw(b",\"target\":");
    visitor.value(meta.target());
    visitor.raw(b",\"fields\":{");
    let redacted = observation::record(event, &mut visitor);
    visitor.raw(b"},\"redacted_fields\":");
    visitor.value(&redacted);
    match visitor.rejected {
        Some(reason) => Err(reason),
        None => Ok(Encoded(visitor.output)),
    }
}

pub(crate) struct Encoded(Bounded);

impl Encoded {
    pub(crate) fn stamp(
        mut self,
        run_id: uuid::Uuid,
        started: Instant,
        sequence: u64,
        counts: Counts,
    ) -> Result<Record, Rejection> {
        let monotonic_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        write!(
            self.0,
            ",\"timestamp_ms\":{timestamp_ms},\"run_id\":\"{run_id}\",\"monotonic_us\":{monotonic_us},\"sequence\":{sequence},\"dropped\":{},\"oversized\":{},\"io_errors\":{}",
            counts.dropped, counts.oversized, counts.io_errors,
        )
        .map_err(|_| Rejection::Oversized)?;
        Record::new(self.0.bytes)
    }
}

/// The writer alone knows whether this very append evicts an older segment.
/// Reserve room for the largest counter before admission, including the newline.
pub(crate) struct Record(Vec<u8>);

impl Record {
    // Use JSON whitespace before the number so rotation never changes the size.
    pub(crate) const TRAILER_LEN: usize = b",\"overwritten_files\":18446744073709551615}\n".len();

    pub(crate) fn new(bytes: Vec<u8>) -> Result<Self, Rejection> {
        if bytes.len() + Self::TRAILER_LEN > MAX_RECORD_BYTES {
            return Err(Rejection::Oversized);
        }
        Ok(Self(bytes))
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len() + Self::TRAILER_LEN
    }

    pub(crate) fn render(mut self, overwritten_files: u64) -> Vec<u8> {
        let len = self.len();
        writeln!(self.0, ",\"overwritten_files\":{overwritten_files:20}}}")
            .expect("writing to an in-memory buffer");
        debug_assert_eq!(self.0.len(), len);
        self.0
    }
}

struct Bounded {
    bytes: Vec<u8>,
    overflowed: bool,
}

impl Bounded {
    fn new() -> Self {
        Self {
            bytes: Vec::with_capacity(MAX_RECORD_BYTES),
            overflowed: false,
        }
    }
}

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RECORD_BYTES - self.bytes.len() {
            self.overflowed = true;
            return Err(io::Error::other("log record exceeds 8 KiB"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Visitor {
    output: Bounded,
    first: bool,
    rejected: Option<Rejection>,
}

impl Visitor {
    fn raw(&mut self, bytes: &[u8]) {
        if self.rejected.is_none() && self.output.write_all(bytes).is_err() {
            self.rejected = Some(Rejection::Oversized);
        }
    }

    fn value(&mut self, value: &(impl Serialize + ?Sized)) {
        if self.rejected.is_none() && serde_json::to_writer(&mut self.output, value).is_err() {
            self.rejected = Some(if self.output.overflowed {
                Rejection::Oversized
            } else {
                Rejection::Formatting
            });
        }
    }

    fn key(&mut self, field: &Field) {
        if !self.first {
            self.raw(b",");
        }
        self.first = false;
        self.value(field.name());
        self.raw(b":");
    }

    fn scalar(&mut self, field: &Field, value: &(impl Serialize + ?Sized)) {
        self.key(field);
        self.value(value);
    }

    fn formatted(&mut self, value: fmt::Arguments<'_>) -> Option<String> {
        if self.rejected.is_some() {
            return None;
        }
        let mut output = FieldText {
            value: String::with_capacity(MAX_FIELD_BYTES),
            overflowed: false,
        };
        if fmt::write(&mut output, value).is_err() {
            self.rejected = Some(if output.overflowed {
                Rejection::Oversized
            } else {
                Rejection::Formatting
            });
            None
        } else {
            Some(output.value)
        }
    }
}

struct FieldText {
    value: String,
    overflowed: bool,
}

impl fmt::Write for FieldText {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() > MAX_FIELD_BYTES - self.value.len() {
            self.overflowed = true;
            return Err(fmt::Error);
        }
        self.value.push_str(value);
        Ok(())
    }
}

impl Visit for Visitor {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.scalar(field, &value);
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.scalar(field, &value);
    }
    fn record_i128(&mut self, field: &Field, value: i128) {
        self.scalar(field, &value);
    }
    fn record_u128(&mut self, field: &Field, value: u128) {
        self.scalar(field, &value);
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.scalar(field, &value);
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.scalar(field, &value);
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if self.rejected.is_some() {
            return;
        }
        if value.len() > MAX_FIELD_BYTES {
            self.rejected = Some(Rejection::Oversized);
            return;
        }
        self.scalar(field, value);
    }
    fn record_bytes(&mut self, field: &Field, value: &[u8]) {
        if self.rejected.is_some() {
            return;
        }
        if value.len() > MAX_FIELD_BYTES {
            self.rejected = Some(Rejection::Oversized);
            return;
        }
        self.scalar(field, value);
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if let Some(value) = self.formatted(format_args!("{value:?}")) {
            self.scalar(field, &value);
        }
    }
    fn record_error(&mut self, field: &Field, value: &(dyn Error + 'static)) {
        self.key(field);
        self.raw(b"[");
        let mut current = Some(value);
        for index in 0..MAX_ERROR_DEPTH {
            let Some(error) = current else {
                break;
            };
            let Some(message) = self.formatted(format_args!("{error}")) else {
                return;
            };
            if index != 0 {
                self.raw(b",");
            }
            #[derive(Serialize)]
            struct Cause<'a> {
                message: &'a str,
                errno: Option<i32>,
            }
            // Existing host errors retain their I/O cause in Arc, whose source()
            // forwards to the inner source without exposing the inner io::Error.
            let errno = error
                .downcast_ref::<io::Error>()
                .and_then(io::Error::raw_os_error)
                .or_else(|| {
                    error
                        .downcast_ref::<Arc<io::Error>>()
                        .and_then(|error| error.raw_os_error())
                });
            self.value(&Cause {
                message: &message,
                errno,
            });
            if self.rejected.is_some() {
                return;
            }
            current = error.source();
        }
        if current.is_some() {
            self.rejected = Some(Rejection::Oversized);
        }
        self.raw(b"]");
    }
}
