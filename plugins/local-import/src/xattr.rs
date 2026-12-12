//! Allowlisted macOS extended-attribute inspection and cross-platform byte parsers.
//!
//! Only explicitly allowlisted attributes are queried on an already-opened `NOFOLLOW` file
//! descriptor (`fgetxattr`). Raw binary blobs, absolute filesystem paths, quarantine flags,
//! and quarantine UUIDs are never emitted.

use crate::plist::{MAX_PLIST_BYTES, parse_plist};
#[cfg(target_os = "macos")]
use crate::work::{Result, Stop};
#[cfg(target_os = "macos")]
use rustix::fs::fgetxattr;
#[cfg(target_os = "macos")]
use std::fs::File;

pub(crate) const MAX_XATTR_BYTES: usize = MAX_PLIST_BYTES;
pub(crate) const MAX_OBSERVATION_URLS: usize = 8;
pub(crate) const MAX_OBSERVATION_URL_BYTES: usize = 2048;
pub(crate) const MAX_DOWNLOAD_CLIENT_BYTES: usize = 128;
pub(crate) const MAX_OBSERVATION_TITLE_BYTES: usize = 1024;
pub(crate) const MAX_OBSERVATION_DESCRIPTION_BYTES: usize = 2048;
pub(crate) const MAX_OBSERVATION_AUTHORS: usize = 16;
pub(crate) const MAX_OBSERVATION_AUTHOR_BYTES: usize = 256;
const MAX_QUARANTINE_BYTES: usize = 512;
const MAX_EPOCH_SECONDS: u64 = 253_402_300_799; // 9999-12-31T23:59:59Z

#[cfg(target_os = "macos")]
const XATTR_WHERE_FROMS: &str = "com.apple.metadata:kMDItemWhereFroms";
#[cfg(target_os = "macos")]
const XATTR_QUARANTINE: &str = "com.apple.quarantine";
#[cfg(target_os = "macos")]
const XATTR_AUTHORS: &str = "com.apple.metadata:kMDItemAuthors";
#[cfg(target_os = "macos")]
const XATTR_DESCRIPTION: &str = "com.apple.metadata:kMDItemDescription";
#[cfg(target_os = "macos")]
const XATTR_TITLE: &str = "com.apple.metadata:kMDItemTitle";
#[cfg(target_os = "macos")]
const XATTR_PIXEL_WIDTH: &str = "com.apple.metadata:kMDItemPixelWidth";
#[cfg(target_os = "macos")]
const XATTR_PIXEL_HEIGHT: &str = "com.apple.metadata:kMDItemPixelHeight";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct XattrObservation {
    pub source_urls: Vec<String>,
    pub download_client: Option<String>,
    pub downloaded_ms: Option<i64>,
    pub title: Option<String>,
    pub description: Option<String>,
    pub authors: Vec<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

/// Inspect only allowlisted extended attributes on an open regular file descriptor.
#[cfg(target_os = "macos")]
pub(crate) fn inspect_file(file: &File, stop: &Stop) -> Result<XattrObservation> {
    let mut observation = XattrObservation::default();

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_WHERE_FROMS) {
        observation.source_urls = parse_where_froms(&bytes);
    }

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_QUARANTINE) {
        let (client, downloaded_ms) = parse_quarantine(&bytes);
        observation.download_client = client;
        observation.downloaded_ms = downloaded_ms;
    }

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_AUTHORS) {
        observation.authors = parse_plist_authors(&bytes);
    }

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_DESCRIPTION) {
        observation.description = parse_plist_description(&bytes);
    }

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_TITLE) {
        observation.title = parse_plist_title(&bytes);
    }

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_PIXEL_WIDTH) {
        observation.width = parse_plist_dimension(&bytes);
    }

    stop.check()?;
    if let Some(bytes) = read_xattr_bounded(file, XATTR_PIXEL_HEIGHT) {
        observation.height = parse_plist_dimension(&bytes);
    }

    Ok(observation)
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn inspect_file(
    _file: &std::fs::File,
    stop: &crate::work::Stop,
) -> crate::work::Result<XattrObservation> {
    stop.check()?;
    Ok(XattrObservation::default())
}

#[cfg(target_os = "macos")]
fn read_xattr_bounded(file: &File, name: &str) -> Option<Vec<u8>> {
    let size = fgetxattr(file, name, &mut [0_u8; 0]).ok()?;
    if size == 0 || size > MAX_XATTR_BYTES {
        return None;
    }
    let mut buf = vec![0_u8; size];
    let read_len = fgetxattr(file, name, &mut buf).ok()?;
    if read_len == 0 || read_len > buf.len() {
        return None;
    }
    buf.truncate(read_len);
    Some(buf)
}

/// Decode `com.apple.metadata:kMDItemWhereFroms` (binary or XML plist) into deduplicated,
/// bounded, sanitized canonical `http`/`https` URLs.
pub(crate) fn parse_where_froms(bytes: &[u8]) -> Vec<String> {
    let Some(value) = parse_plist(bytes) else {
        return Vec::new();
    };
    let mut urls = Vec::new();
    for raw in value.strings() {
        if urls.len() >= MAX_OBSERVATION_URLS {
            break;
        }
        if let Some(sanitized) = sanitize_public_url(raw)
            && !urls.contains(&sanitized)
        {
            urls.push(sanitized);
        }
    }
    urls
}

/// Decode `com.apple.quarantine` (`<flags>;<hex_epoch_secs>;<agent_name>[;<uuid>]`),
/// extracting ONLY `download_client` and `downloaded_ms` and dropping flags & UUID.
pub(crate) fn parse_quarantine(bytes: &[u8]) -> (Option<String>, Option<i64>) {
    if bytes.is_empty() || bytes.len() > MAX_QUARANTINE_BYTES {
        return (None, None);
    }
    let trimmed_bytes = bytes
        .iter()
        .rposition(|byte| *byte != 0)
        .map_or(&[][..], |end| &bytes[..=end]);
    let Ok(text) = std::str::from_utf8(trimmed_bytes) else {
        return (None, None);
    };
    let text = text.trim();
    if text.is_empty() {
        return (None, None);
    }

    let mut parts = text.splitn(4, ';');
    let Some(flags) = parts.next() else {
        return (None, None);
    };
    // Validate flags are ASCII hex digits, then discard them.
    if flags.is_empty() || flags.len() > 8 || !flags.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return (None, None);
    }

    let downloaded_ms = parts.next().and_then(|timestamp_hex| {
        let timestamp_hex = timestamp_hex.trim();
        if timestamp_hex.is_empty()
            || timestamp_hex.len() > 16
            || !timestamp_hex.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return None;
        }
        let secs = u64::from_str_radix(timestamp_hex, 16).ok()?;
        if secs == 0 || secs > MAX_EPOCH_SECONDS {
            return None;
        }
        secs.checked_mul(1000).and_then(|ms| i64::try_from(ms).ok())
    });

    let download_client = parts.next().and_then(sanitize_download_client);
    // Explicitly ignore `parts.next()` (quarantine UUID).

    (download_client, downloaded_ms)
}

pub(crate) fn parse_plist_title(bytes: &[u8]) -> Option<String> {
    let value = parse_plist(bytes)?;
    sanitize_public_text(value.as_str()?, MAX_OBSERVATION_TITLE_BYTES, false)
}

pub(crate) fn parse_plist_description(bytes: &[u8]) -> Option<String> {
    let value = parse_plist(bytes)?;
    sanitize_public_text(value.as_str()?, MAX_OBSERVATION_DESCRIPTION_BYTES, true)
}

pub(crate) fn parse_plist_authors(bytes: &[u8]) -> Vec<String> {
    let Some(value) = parse_plist(bytes) else {
        return Vec::new();
    };
    let mut authors = Vec::new();
    for raw in value.strings() {
        if authors.len() >= MAX_OBSERVATION_AUTHORS {
            break;
        }
        if let Some(author) = sanitize_public_text(raw, MAX_OBSERVATION_AUTHOR_BYTES, false)
            && !authors.contains(&author)
        {
            authors.push(author);
        }
    }
    authors
}

pub(crate) fn parse_plist_dimension(bytes: &[u8]) -> Option<u32> {
    let value = parse_plist(bytes)?;
    value.as_u32().filter(|dimension| *dimension > 0)
}

/// Sanitize a candidate URL into a canonical `http`/`https` URL without credentials,
/// fragments, signed path tokens, or ephemeral query parameters.
pub(crate) fn sanitize_public_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_OBSERVATION_URL_BYTES {
        return None;
    }
    if trimmed.bytes().any(|byte| {
        byte <= 0x20 || byte == 0x7f || matches!(byte, b'<' | b'>' | b'"' | b'\\' | b'`')
    }) {
        return None;
    }

    let (scheme, after_scheme) = if let Some(rest) = strip_ascii_prefix(trimmed, "https://") {
        ("https", rest)
    } else {
        ("http", strip_ascii_prefix(trimmed, "http://")?)
    };

    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let remainder = &after_scheme[authority_end..];

    // Strip any credentials/userinfo (`user:pass@` or `user@`).
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, right)| right);
    let canonical_host_port = canonicalize_host_port(scheme, host_port)?;

    // Drop `#fragment` entirely to prevent OAuth/anchor token leakage.
    let without_fragment = remainder
        .split_once('#')
        .map_or(remainder, |(before, _)| before);
    let (path, query) = match without_fragment.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (without_fragment, None),
    };

    if !validate_public_path(path) {
        return None;
    }

    let sanitized_query = match query {
        Some(query) => sanitize_query(query)?.0,
        None => None,
    };
    let mut output = String::with_capacity(trimmed.len());
    output.push_str(scheme);
    output.push_str("://");
    output.push_str(&canonical_host_port);
    output.push_str(path);
    if let Some(query) = sanitized_query {
        output.push('?');
        output.push_str(&query);
    }

    (output.len() <= MAX_OBSERVATION_URL_BYTES).then_some(output)
}

pub(crate) fn sanitize_public_text(
    raw: &str,
    max_bytes: usize,
    allow_newlines: bool,
) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.bytes().any(|byte| {
        if allow_newlines && matches!(byte, b'\n' | b'\r' | b'\t') {
            false
        } else {
            byte < 0x20 || byte == 0x7f
        }
    }) {
        return None;
    }
    if contains_sensitive_public_text(trimmed) {
        return None;
    }
    let bounded = truncate_utf8(trimmed, max_bytes).trim();
    (!bounded.is_empty()).then(|| bounded.to_owned())
}

fn sanitize_download_client(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_DOWNLOAD_CLIENT_BYTES {
        return None;
    }
    if trimmed.starts_with('/')
        || trimmed.contains('\\')
        || trimmed.contains("://")
        || trimmed.bytes().any(|byte| byte < 0x20 || byte == 0x7f)
        || contains_sensitive_public_text(trimmed)
    {
        return None;
    }
    Some(trimmed.to_owned())
}

fn contains_sensitive_public_text(text: &str) -> bool {
    if contains_ascii_case_insensitive(text, "file://") {
        return true;
    }
    if contains_windows_drive_path(text) {
        return true;
    }
    let Some(clean_url_spans) = validate_embedded_urls(text) else {
        return true;
    };
    for prefix in [
        "/Users/",
        "/Volumes/",
        "/private/",
        "/var/",
        "/tmp/",
        "/home/",
        "/Applications/",
        "/Library/",
        "/System/",
    ] {
        let mut search_from = 0;
        while let Some(rel) = text[search_from..].find(prefix) {
            let abs = search_from + rel;
            let inside_clean_url = clean_url_spans
                .iter()
                .any(|(start, end)| abs >= *start && abs + prefix.len() <= *end);
            if !inside_clean_url {
                return true;
            }
            search_from = abs + 1;
        }
    }
    false
}

fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

fn contains_windows_drive_path(text: &str) -> bool {
    let bytes = text.as_bytes();
    for i in 0..bytes.len().saturating_sub(2) {
        if bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && bytes[i + 2] == b'\\'
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
        {
            return true;
        }
    }
    false
}

/// Find every embedded `http://` or `https://` URL in `text` and verify it carries no userinfo,
/// malformed percent-escapes, signed path tokens, or credential/signing query parameters.
/// Returns `None` if any embedded URL is sensitive or malformed.
fn validate_embedded_urls(text: &str) -> Option<Vec<(usize, usize)>> {
    let mut spans = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let rest = &text[i..];
        let is_url = strip_ascii_prefix(rest, "https://").is_some()
            || strip_ascii_prefix(rest, "http://").is_some();
        if !is_url {
            i += rest.chars().next().map_or(1, char::len_utf8);
            continue;
        }
        let mut end = i;
        while end < bytes.len() {
            let byte = bytes[end];
            if byte <= 0x20
                || byte == 0x7f
                || matches!(byte, b'"' | b'\'' | b'<' | b'>' | b')' | b']' | b'}' | b'`')
            {
                break;
            }
            end += 1;
        }
        let mut trimmed_end = end;
        while trimmed_end > i && matches!(bytes[trimmed_end - 1], b'.' | b',' | b';' | b'!' | b'?')
        {
            trimmed_end -= 1;
        }
        let candidate = &text[i..trimmed_end];
        if !is_clean_embedded_public_url(candidate) {
            return None;
        }
        spans.push((i, trimmed_end));
        i = end.max(i + 1);
    }
    Some(spans)
}

fn is_clean_embedded_public_url(raw: &str) -> bool {
    if raw.is_empty() || raw.len() > MAX_OBSERVATION_URL_BYTES {
        return false;
    }
    if raw.bytes().any(|byte| {
        byte <= 0x20 || byte == 0x7f || matches!(byte, b'<' | b'>' | b'"' | b'\\' | b'`')
    }) {
        return false;
    }
    let (scheme, after_scheme) = if let Some(rest) = strip_ascii_prefix(raw, "https://") {
        ("https", rest)
    } else if let Some(rest) = strip_ascii_prefix(raw, "http://") {
        ("http", rest)
    } else {
        return false;
    };
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    if authority.contains('@') {
        return false;
    }
    if canonicalize_host_port(scheme, authority).is_none() {
        return false;
    }
    let remainder = &after_scheme[authority_end..];
    let (without_fragment, fragment) = match remainder.split_once('#') {
        Some((before, frag)) => (before, Some(frag)),
        None => (remainder, None),
    };
    if let Some(frag) = fragment
        && has_sensitive_fragment(frag)
    {
        return false;
    }
    let (path, query) = match without_fragment.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (without_fragment, None),
    };
    if !validate_public_path(path) {
        return false;
    }
    if let Some(query) = query {
        let Some((_, had_sensitive)) = sanitize_query(query) else {
            return false;
        };
        if had_sensitive {
            return false;
        }
    }
    true
}

fn has_sensitive_fragment(fragment: &str) -> bool {
    let Some(layers) = decode_percent_layers(fragment, true) else {
        return true;
    };
    for layer in &layers {
        if is_sensitive_query_value(layer) {
            return true;
        }
        for pair in layer.split('&') {
            if let Some((key, value)) = pair.split_once('=')
                && (is_ephemeral_or_sensitive_query_key(&key.to_ascii_lowercase())
                    || is_sensitive_query_value(value))
            {
                return true;
            }
        }
    }
    false
}

fn strip_ascii_prefix<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    text.get(..prefix.len())
        .filter(|head| head.eq_ignore_ascii_case(prefix))
        .map(|_| &text[prefix.len()..])
}

fn canonicalize_host_port(scheme: &str, host_port: &str) -> Option<String> {
    if host_port.is_empty() {
        return None;
    }
    let (host, port) = if host_port.starts_with('[') {
        let close = host_port.find(']')?;
        let ipv6 = &host_port[1..close];
        if ipv6.is_empty()
            || !ipv6
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || matches!(byte, b':' | b'.'))
        {
            return None;
        }
        let rest = &host_port[close + 1..];
        let port = if rest.is_empty() {
            None
        } else {
            let digits = rest.strip_prefix(':')?;
            Some(parse_port(digits)?)
        };
        (format!("[{}]", ipv6.to_ascii_lowercase()), port)
    } else {
        let (host, port) = match host_port.rsplit_once(':') {
            Some((host, digits)) => (host, Some(parse_port(digits)?)),
            None => (host_port, None),
        };
        if host.is_empty()
            || host.starts_with('.')
            || host.contains("..")
            || !host.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b'%')
            })
        {
            return None;
        }
        if host.contains('%') {
            decode_percent_layers(host, false)?;
        }
        (host.to_ascii_lowercase(), port)
    };

    let is_default_port = matches!((scheme, port), ("http", Some(80)) | ("https", Some(443)));
    match port {
        Some(port) if !is_default_port => Some(format!("{host}:{port}")),
        _ => Some(host),
    }
}

fn parse_port(digits: &str) -> Option<u16> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let port = digits.parse::<u16>().ok()?;
    (port != 0).then_some(port)
}

/// Strictly percent-decode `input` iteratively up to 3 layers.
/// Rejects malformed `%` escapes in the raw input, invalid UTF-8, decoded control characters,
/// or >3 layers of nested percent-encoding.
fn decode_percent_layers(input: &str, plus_as_space: bool) -> Option<Vec<String>> {
    const MAX_DECODE_ROUNDS: usize = 3;
    let first = percent_decode_strict(input, plus_as_space)?;
    let mut layers = Vec::with_capacity(MAX_DECODE_ROUNDS + 1);
    layers.push(input.to_owned());
    if first == input {
        return Some(layers);
    }
    layers.push(first);
    for _ in 1..MAX_DECODE_ROUNDS {
        let prev = layers.last().unwrap();
        if !contains_percent_hex(prev) {
            return Some(layers);
        }
        let next = percent_decode_hex_only(prev)?;
        if &next == prev {
            return Some(layers);
        }
        layers.push(next);
    }
    if contains_percent_hex(layers.last().unwrap()) {
        return None;
    }
    Some(layers)
}

fn percent_decode_strict(input: &str, plus_as_space: bool) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hi = hex_nibble(*bytes.get(i + 1)?)?;
                let lo = hex_nibble(*bytes.get(i + 2)?)?;
                let decoded = (hi << 4) | lo;
                if decoded < 0x20 || decoded == 0x7f {
                    return None;
                }
                out.push(decoded);
                i += 3;
            }
            b'+' if plus_as_space => {
                out.push(b' ');
                i += 1;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn percent_decode_hex_only(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let (Some(&hi_byte), Some(&lo_byte)) = (bytes.get(i + 1), bytes.get(i + 2))
            && let (Some(hi), Some(lo)) = (hex_nibble(hi_byte), hex_nibble(lo_byte))
        {
            let decoded = (hi << 4) | lo;
            if decoded < 0x20 || decoded == 0x7f {
                return None;
            }
            out.push(decoded);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn contains_percent_hex(input: &str) -> bool {
    let bytes = input.as_bytes();
    bytes
        .windows(3)
        .any(|w| w[0] == b'%' && w[1].is_ascii_hexdigit() && w[2].is_ascii_hexdigit())
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn validate_public_path(path: &str) -> bool {
    let Some(layers) = decode_percent_layers(path, false) else {
        return false;
    };
    !layers.iter().any(|layer| has_signed_cdn_path(layer))
}

fn has_signed_cdn_path(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    for pattern in [
        "~hmac=",
        "~exp=",
        "token=",
        "expires=",
        "signature=",
        "x-amz-signature=",
        "auth_key=",
        "hdnea=",
        "hdnts=",
    ] {
        if lower.contains(pattern) {
            return true;
        }
    }
    let mut has_key_seg = false;
    let mut has_ip_or_exp_seg = false;
    for segment in lower.split('/') {
        if segment.starts_with("key=") && segment.len() > 4 {
            has_key_seg = true;
        }
        if segment.starts_with("exp=")
            || segment.starts_with("expire=")
            || segment.starts_with("ttl=")
            || segment.starts_with("ip=")
            || segment.starts_with("client_ip=")
            || segment.starts_with("data=")
        {
            has_ip_or_exp_seg = true;
        }
    }
    has_key_seg && has_ip_or_exp_seg
}

/// Sanitize a URL query string.
/// Returns `None` if the query contains malformed percent-escapes, control characters,
/// over-encoded tokens, or double-encoded sensitive parameters (rejecting the whole URL).
/// Otherwise returns `Some((sanitized_query, had_sensitive_param))`.
fn sanitize_query(query: &str) -> Option<(Option<String>, bool)> {
    struct ParsedParam<'a> {
        raw_pair: &'a str,
        lower_keys: Vec<String>,
    }

    let mut params: Vec<ParsedParam<'_>> = Vec::new();
    let mut had_sensitive = false;

    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (pair, None),
        };
        let key_layers = decode_percent_layers(key, true)?;
        let val_layers = match value {
            Some(value) => Some(decode_percent_layers(value, true)?),
            None => None,
        };

        let lower_keys: Vec<String> = key_layers
            .iter()
            .map(|layer| layer.to_ascii_lowercase())
            .collect();

        // Double-encoded (or deeper) sensitive keys/values reject the entire URL.
        if lower_keys
            .iter()
            .skip(2)
            .any(|lower| is_ephemeral_or_sensitive_query_key(lower))
        {
            return None;
        }
        if let Some(layers) = &val_layers
            && layers
                .iter()
                .skip(2)
                .any(|layer| is_sensitive_query_value(layer))
        {
            return None;
        }

        if lower_keys
            .iter()
            .any(|lower| is_ephemeral_or_sensitive_query_key(lower))
            || val_layers
                .as_ref()
                .is_some_and(|layers| layers.iter().any(|layer| is_sensitive_query_value(layer)))
        {
            had_sensitive = true;
            continue;
        }
        params.push(ParsedParam {
            raw_pair: pair,
            lower_keys,
        });
    }

    let is_short_expiry = |lower: &str| matches!(lower, "e" | "ts" | "t");
    let is_short_signing = |lower: &str| matches!(lower, "h" | "s" | "k" | "st");

    let has_short_expiry = params
        .iter()
        .any(|p| p.lower_keys.iter().any(|lower| is_short_expiry(lower)));
    let has_short_signing = params
        .iter()
        .any(|p| p.lower_keys.iter().any(|lower| is_short_signing(lower)));

    let mut kept = Vec::with_capacity(params.len());
    for param in params {
        if has_short_expiry && has_short_signing {
            if param
                .lower_keys
                .iter()
                .skip(2)
                .any(|lower| is_short_expiry(lower) || is_short_signing(lower))
            {
                return None;
            }
            if param
                .lower_keys
                .iter()
                .any(|lower| is_short_expiry(lower) || is_short_signing(lower))
            {
                had_sensitive = true;
                continue;
            }
        }
        kept.push(param.raw_pair);
    }

    let result = (!kept.is_empty()).then(|| kept.join("&"));
    Some((result, had_sensitive))
}

fn is_ephemeral_or_sensitive_query_key(lower: &str) -> bool {
    if lower.starts_with("__cf_chl_")
        || lower.starts_with("cf_chl_")
        || lower.starts_with("x-amz-")
        || lower.starts_with("x-goog-")
        || lower.starts_with("x-oss-")
    {
        return true;
    }
    matches!(
        lower,
        "token"
            | "sig"
            | "signature"
            | "expires"
            | "expire"
            | "exp"
            | "policy"
            | "key"
            | "key-pair-id"
            | "x-signature"
            | "x-token"
            | "x-auth-token"
            | "auth"
            | "authorization"
            | "auth_key"
            | "auth_token"
            | "access_token"
            | "refresh_token"
            | "id_token"
            | "session_token"
            | "global_file_token"
            | "cookie"
            | "session"
            | "session_id"
            | "sessionid"
            | "api_key"
            | "apikey"
            | "secret"
            | "password"
            | "passwd"
            | "pwd"
            | "jwt"
            | "hdnea"
            | "hdnts"
            | "client_ip"
            | "ip_address"
            | "hmac"
            | "sign"
            | "hash"
            | "md5"
            | "digest"
            | "verify"
            | "sec"
            | "mac"
            | "validto"
            | "valid_to"
            | "validuntil"
            | "valid_until"
            | "deadline"
            | "ttl"
    )
}

fn is_sensitive_query_value(value: &str) -> bool {
    let trimmed = value.trim();
    if strip_ascii_prefix(trimmed, "bearer ").is_some()
        || strip_ascii_prefix(trimmed, "bearer%20").is_some()
        || strip_ascii_prefix(trimmed, "bearer+").is_some()
    {
        return true;
    }
    // Compact JWS/JWT (`header.payload.signature`) with `eyJ` base64url JSON prefix.
    if trimmed.starts_with("eyJ") {
        let mut parts = trimmed.split('.');
        if let (Some(h), Some(p), Some(s), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
            && h.len() >= 10
            && p.len() >= 10
            && s.len() >= 10
            && [h, p, s].iter().all(|part| {
                part.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
        {
            return true;
        }
    }
    false
}

pub(crate) fn truncate_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plist::test_support::{BplistNode, encode_bplist};

    #[test]
    fn where_froms_decodes_binary_and_xml_plists_and_sanitizes_urls() {
        let bplist = encode_bplist(
            &[
                BplistNode::Array(vec![1, 2, 3, 4]),
                BplistNode::Ascii(
                    "HTTPS://alice:s3cr3t@Downloads.Example.Test:443/items/99?id=99&token=abc&sig=123&signature=456&expires=1799999999&policy=p&key=k&__cf_chl_tk=cf&page=2#section",
                ),
                BplistNode::Ascii("file:///Users/alice/Downloads/local.mp4"),
                BplistNode::Ascii("https://cdn.example.test/v/token=secret/file.mp4"),
                BplistNode::Ascii("https://downloads.example.test/items/99?id=99&page=2"),
            ],
            0,
        );
        assert_eq!(
            parse_where_froms(&bplist),
            vec!["https://downloads.example.test/items/99?id=99&page=2"]
        );

        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<array>
    <string>https://user:pass@example.test:8443/watch?v=42&amp;X-Amz-Signature=deadbeef&amp;__cf_chl_rt_tk=abc</string>
    <string>http://example.test:80/post/7?e=1700000000&amp;h=abcdef&amp;lang=en</string>
    <string>ftp://example.test/ignored.bin</string>
</array>
</plist>"#;
        assert_eq!(
            parse_where_froms(xml),
            vec![
                "https://example.test:8443/watch?v=42",
                "http://example.test/post/7?lang=en",
            ]
        );
    }

    #[test]
    fn where_froms_caps_url_count_and_strips_jwt_and_empty_query() {
        let mut nodes = vec![BplistNode::Array((1..=11).collect())];
        let urls: Vec<String> = (1..=11)
            .map(|i| format!("https://example.test/item/{i}?token=drop&jwt=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijk"))
            .collect();
        for url in &urls {
            nodes.push(BplistNode::Ascii(url));
        }
        let bytes = encode_bplist(&nodes, 0);
        let parsed = parse_where_froms(&bytes);
        assert_eq!(parsed.len(), MAX_OBSERVATION_URLS);
        assert_eq!(parsed[0], "https://example.test/item/1");
        assert_eq!(parsed[7], "https://example.test/item/8");
    }

    #[test]
    fn quarantine_extracts_only_download_client_and_downloaded_ms() {
        let (client, ms) =
            parse_quarantine(b"0081;65a1b2c3;Safari;12345678-1234-1234-1234-123456789ABC");
        assert_eq!(client.as_deref(), Some("Safari"));
        assert_eq!(ms, Some(0x65a1_b2c3_i64 * 1000));

        // 3-field form without UUID and with trailing NUL.
        let (client, ms) = parse_quarantine(b"0083;66f01234;Download Manager\0");
        assert_eq!(client.as_deref(), Some("Download Manager"));
        assert_eq!(ms, Some(0x66f0_1234_i64 * 1000));

        // Reject absolute path in agent slot while still keeping timestamp if valid.
        let (client, ms) = parse_quarantine(b"0081;65a1b2c3;/Applications/App.app;UUID-HERE");
        assert_eq!(client, None);
        assert_eq!(ms, Some(0x65a1_b2c3_i64 * 1000));

        // Invalid flags rejected completely.
        assert_eq!(
            parse_quarantine(b"nothex;65a1b2c3;Safari;UUID"),
            (None, None)
        );
        assert_eq!(parse_quarantine(b""), (None, None));
    }

    #[test]
    fn kmd_item_metadata_parsers_decode_bounded_strings_and_dimensions() {
        let title_plist = encode_bplist(&[BplistNode::Utf16("Example Work Title")], 0);
        assert_eq!(
            parse_plist_title(&title_plist).as_deref(),
            Some("Example Work Title")
        );

        let path_title = encode_bplist(&[BplistNode::Ascii("/Users/alice/secret.mp4")], 0);
        assert_eq!(parse_plist_title(&path_title), None);

        let desc_plist = encode_bplist(&[BplistNode::Ascii("Line 1\nLine 2")], 0);
        assert_eq!(
            parse_plist_description(&desc_plist).as_deref(),
            Some("Line 1\nLine 2")
        );

        let authors_plist = encode_bplist(
            &[
                BplistNode::Array(vec![1, 2, 3]),
                BplistNode::Ascii("Creator A"),
                BplistNode::Ascii("Creator A"),
                BplistNode::Utf16("作者B"),
            ],
            0,
        );
        assert_eq!(
            parse_plist_authors(&authors_plist),
            vec!["Creator A", "作者B"]
        );

        let width_plist = encode_bplist(&[BplistNode::Int(1920)], 0);
        assert_eq!(parse_plist_dimension(&width_plist), Some(1920));

        let height_plist = encode_bplist(&[BplistNode::Real64(1080.0)], 0);
        assert_eq!(parse_plist_dimension(&height_plist), Some(1080));

        let zero_dim = encode_bplist(&[BplistNode::Int(0)], 0);
        assert_eq!(parse_plist_dimension(&zero_dim), None);

        // Raw binary blobs must never leak.
        let data_plist = encode_bplist(&[BplistNode::Data(b"raw binary blob")], 0);
        assert_eq!(parse_plist_title(&data_plist), None);
        assert_eq!(parse_plist_description(&data_plist), None);
        assert!(parse_plist_authors(&data_plist).is_empty());
        assert_eq!(parse_plist_dimension(&data_plist), None);
    }

    #[test]
    fn golden_apple_bplist00_fixtures_decode_identically_to_corefoundation() {
        // Generated via Python `plistlib.dumps(..., fmt=plistlib.FMT_BINARY)` (Apple bplist00).
        fn from_hex(hex: &str) -> Vec<u8> {
            hex.as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect()
        }
        let where_froms = from_hex(
            "62706c6973743030a201025f103a68747470733a2f2f757365723a70617373406578616d706c652e746573742f6d656469613f69643d3126746f6b656e3d64726f70267369673d785f102f68747470733a2f2f6578616d706c652e746573742f7265663f5f5f63665f63686c5f746b3d61626326706167653d32080b48000000000000010100000000000000030000000000000000000000000000007a",
        );
        assert_eq!(
            parse_where_froms(&where_froms),
            vec![
                "https://example.test/media?id=1",
                "https://example.test/ref?page=2",
            ]
        );
        let width = from_hex(
            "62706c6973743030110f0008000000000000010100000000000000010000000000000000000000000000000b",
        );
        assert_eq!(parse_plist_dimension(&width), Some(3840));
        let title = from_hex(
            "62706c6973743030664f5c54c130bf30a430c830eb080000000000000101000000000000000100000000000000000000000000000015",
        );
        assert_eq!(parse_plist_title(&title).as_deref(), Some("作品タイトル"));
    }

    #[test]
    fn percent_encoded_credentials_signing_params_and_signed_paths_are_stripped_or_rejected() {
        // Single-encoded sensitive query keys (`%74%6f%6b%65%6e` = `token`,
        // `%5f%5f%63%66%5f%63%68%6c%5f%74%6b` = `__cf_chl_tk`, and `%42%65%61%72%65%72%20...`)
        // are stripped while benign params remain intact.
        assert_eq!(
            sanitize_public_url(
                "https://example.test/watch?id=42&%74%6f%6b%65%6e=secret&%5f%5f%63%66%5f%63%68%6c%5f%74%6b=abc&hdr=%42%65%61%72%65%72%20xyz&title=%E4%BD%9C%E5%93%81"
            )
            .as_deref(),
            Some("https://example.test/watch?id=42&title=%E4%BD%9C%E5%93%81")
        );

        // Single-encoded short expiry + signing pair (`%65`=`e`, `%68`=`h`) stripped together.
        assert_eq!(
            sanitize_public_url("https://example.test/post?%65=1700000000&%68=deadbeef&page=3")
                .as_deref(),
            Some("https://example.test/post?page=3")
        );

        // Percent-encoded signed CDN path tokens are rejected completely.
        assert_eq!(
            sanitize_public_url("https://cdn.example.test/%74%6f%6b%65%6e%3dsecret/clip.mp4"),
            None
        );
        assert_eq!(
            sanitize_public_url("https://cdn.example.test/key%3Dabc%2Fexp%3D1700000000/clip.mp4"),
            None
        );

        // Double-encoded sensitive query keys or signed path tokens are rejected completely.
        assert_eq!(
            sanitize_public_url("https://example.test/watch?%2574%256f%256b%2565%256e=secret&id=1"),
            None
        );
        assert_eq!(
            sanitize_public_url(
                "https://cdn.example.test/%2574%256f%256b%2565%256e%253dsecret/clip.mp4"
            ),
            None
        );

        // Malformed `%` escapes are rejected anywhere in URL.
        assert_eq!(
            sanitize_public_url("https://example.test/watch?id=1&bad=%ZZ"),
            None
        );
        assert_eq!(
            sanitize_public_url("https://example.test/bad%2/clip.mp4"),
            None
        );
        assert_eq!(
            sanitize_public_url("https://example%ZZ.test/clip.mp4"),
            None
        );
    }

    #[test]
    fn embedded_local_paths_and_signed_urls_in_public_text_are_rejected() {
        // Benign descriptions (including clean public URLs and multi-byte UTF-8) are accepted.
        assert_eq!(
            sanitize_public_text(
                "作品ページ: https://example.test/home/works/42 (Part 1 / 2)",
                2048,
                true
            )
            .as_deref(),
            Some("作品ページ: https://example.test/home/works/42 (Part 1 / 2)")
        );

        // Embedded local paths and Windows drives anywhere in text are rejected.
        for leaked in [
            "日本語メモ Saved at /Users/alice/Downloads/clip.mp4",
            "Saved at /Users/alice/Downloads/clip.mp4",
            "Mirror file:///Users/alice/clip.mp4",
            "Volume path: /Volumes/MediaDisk/video.mkv",
            "Temp cache /private/var/folders/ab/clip.mp4",
            "Scratch /var/tmp/clip.mp4",
            "Working dir /tmp/download.bin",
            "User dir /home/bob/clips/1.mp4",
            "App /Applications/Tool.app/Contents/MacOS/tool",
            "Lib /Library/Caches/item.bin",
            "Sys /System/Library/item",
            r"Copied from C:\Users\alice\Downloads\clip.mp4",
            r"Archive (D:\Media\clip.mkv)",
            // Embedded URLs with userinfo, signing query params, percent-encoded tokens, or signed paths.
            "Source: https://user:pass@example.test/watch/1",
            "Download https://example.test/dl?id=1&token=secret",
            "Download https://example.test/dl?id=1&%74%6f%6b%65%6e=secret",
            "CDN https://cdn.example.test/token=secret/file.mp4",
            "Anchor https://example.test/cb#access_token=secret123",
        ] {
            let desc_plist = encode_bplist(&[BplistNode::Ascii(leaked)], 0);
            assert_eq!(
                parse_plist_description(&desc_plist),
                None,
                "expected rejection for xattr description: {leaked}"
            );
            assert_eq!(
                sanitize_public_text(leaked, 2048, true),
                None,
                "expected rejection for text: {leaked}"
            );
        }
    }
}
