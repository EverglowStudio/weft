use crate::{CatalogError, CatalogResult, MAX_NAME_BYTES, TemporarySlot};
use unicode_normalization::UnicodeNormalization;

const TEMPORARY_PREFIX: &str = ".weft-publish-";
const ESCAPED_PREFIX: &str = ".weft-publish~-";

pub fn normalize_name(value: &str) -> CatalogResult<String> {
    let value = component(value)?;
    if reserved(&value) {
        return Err(CatalogError::Invalid);
    }
    Ok(value)
}

pub fn temporary_name(operation: &str, slot: TemporarySlot) -> CatalogResult<String> {
    crate::sql::uuid(operation)?;
    let suffix = match slot {
        TemporarySlot::Single => "",
        TemporarySlot::New => "-new",
        TemporarySlot::Old => "-old",
    };
    Ok(format!("{TEMPORARY_PREFIX}{operation}{suffix}"))
}

pub fn temporary_operation(name: &str) -> Option<(String, TemporarySlot)> {
    let tail = name.strip_prefix(TEMPORARY_PREFIX)?;
    let (operation, slot) = if let Some(op) = tail.strip_suffix("-new") {
        (op, TemporarySlot::New)
    } else if let Some(op) = tail.strip_suffix("-old") {
        (op, TemporarySlot::Old)
    } else {
        (tail, TemporarySlot::Single)
    };
    crate::sql::uuid(operation).ok()?;
    Some((operation.to_owned(), slot))
}

pub(crate) fn reserved(value: &str) -> bool {
    value.starts_with(TEMPORARY_PREFIX)
}

pub(crate) fn component(value: &str) -> CatalogResult<String> {
    let value: String = value.nfc().collect();
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.len() > MAX_NAME_BYTES
        || value.contains(['/', '\0'])
    {
        return Err(CatalogError::Invalid);
    }
    Ok(value)
}

// Escape the suffix delimiter so a literal name cannot impersonate another
// edge's generated name. Truncation preserves UTF-8 and complete escape units.
pub(crate) fn escaped(value: &str, max: usize) -> String {
    let normalized: String = value.nfc().collect();
    let (mut result, rest) = match normalized.strip_prefix(TEMPORARY_PREFIX) {
        Some(rest) if ESCAPED_PREFIX.len() <= max => (ESCAPED_PREFIX.to_owned(), rest),
        Some(_) => return String::new(),
        None => (String::new(), normalized.as_str()),
    };
    for ch in rest.chars() {
        let size = if ch == '~' { 2 } else { ch.len_utf8() };
        if result.len() + size > max {
            break;
        }
        result.push(ch);
        if ch == '~' {
            result.push('~');
        }
    }
    result
}

pub(crate) fn with_suffix(value: &str, suffix: &str) -> String {
    format!(
        "{}~{suffix}",
        escaped(value, MAX_NAME_BYTES - 1 - suffix.len())
    )
}

/// Decode only the presentation namespace. Graph names themselves remain NFC.
pub(crate) fn lookup(value: &str) -> CatalogResult<(String, Option<String>)> {
    let value = normalize_name(value)?;
    // This unpaired delimiter is reserved only at the exact leading marker.
    // A literal graph '~' is doubled and cannot impersonate that marker.
    let (mut base, rest) = match value.strip_prefix(ESCAPED_PREFIX) {
        Some(rest) => (TEMPORARY_PREFIX.to_owned(), rest),
        None => (String::new(), value.as_str()),
    };
    let mut chars = rest.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '~' {
            base.push(ch);
            continue;
        }
        if chars.peek() == Some(&'~') {
            chars.next();
            base.push('~');
        } else {
            let suffix: String = chars.collect();
            if !(8..=32).contains(&suffix.len())
                || !suffix.len().is_multiple_of(4)
                || !suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(CatalogError::NotFound);
            }
            return Ok((base, Some(suffix)));
        }
    }
    Ok((base, None))
}

pub(crate) fn uuid_prefix(simple: &str) -> String {
    let mut prefix = String::new();
    for (i, ch) in simple.chars().enumerate() {
        if [8, 12, 16, 20].contains(&i) {
            prefix.push('-');
        }
        prefix.push(ch);
    }
    prefix
}
