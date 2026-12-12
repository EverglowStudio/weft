//! Bounded, zero-dependency decoder for Apple binary (`bplist00`) and XML plists.
//!
//! Only scalar strings, integers, finite reals, and arrays are materialized; binary `<data>`
//! blobs and dictionaries are ignored without retaining raw bytes.

pub(crate) const MAX_PLIST_BYTES: usize = 64 * 1024;
const MAX_PLIST_OBJECTS: usize = 1024;
const MAX_PLIST_DEPTH: usize = 8;
const MAX_PLIST_ARRAY_ITEMS: usize = 128;
const MAX_PLIST_STRING_BYTES: usize = 8 * 1024;
const MAX_DECODE_NODES: usize = 1024;
const MAX_DECODE_BYTES: usize = 64 * 1024;

struct DecodeBudget {
    remaining_nodes: usize,
    remaining_bytes: usize,
}

impl DecodeBudget {
    const fn new() -> Self {
        Self {
            remaining_nodes: MAX_DECODE_NODES,
            remaining_bytes: MAX_DECODE_BYTES,
        }
    }

    fn consume_node(&mut self) -> Option<()> {
        self.remaining_nodes = self.remaining_nodes.checked_sub(1)?;
        Some(())
    }

    fn consume_bytes(&mut self, bytes: usize) -> Option<()> {
        self.remaining_bytes = self.remaining_bytes.checked_sub(bytes)?;
        Some(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PlistValue {
    String(String),
    Integer(i64),
    Real(f64),
    Array(Vec<PlistValue>),
    Other,
}

impl PlistValue {
    pub(crate) fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value.as_str()),
            _ => None,
        }
    }

    pub(crate) fn as_u32(&self) -> Option<u32> {
        match self {
            Self::Integer(value) => u32::try_from(*value).ok(),
            Self::Real(value)
                if value.is_finite()
                    && *value >= 0.0
                    && *value <= f64::from(u32::MAX)
                    && value.fract() == 0.0 =>
            {
                Some(*value as u32)
            }
            _ => None,
        }
    }

    pub(crate) fn strings(&self) -> Vec<&str> {
        match self {
            Self::String(value) => vec![value.as_str()],
            Self::Array(items) => items.iter().filter_map(Self::as_str).collect(),
            _ => Vec::new(),
        }
    }
}

/// Decode a bounded Apple binary (`bplist00`) or XML property list.
pub(crate) fn parse_plist(bytes: &[u8]) -> Option<PlistValue> {
    if bytes.is_empty() || bytes.len() > MAX_PLIST_BYTES {
        return None;
    }
    if bytes.starts_with(b"bplist00") {
        parse_binary_plist(bytes)
    } else {
        parse_xml_plist(bytes)
    }
}

fn parse_binary_plist(bytes: &[u8]) -> Option<PlistValue> {
    if bytes.len() < 40 || !bytes.starts_with(b"bplist00") {
        return None;
    }
    let trailer_start = bytes.len() - 32;
    let trailer = &bytes[trailer_start..];
    let offset_int_size = usize::from(trailer[6]);
    let object_ref_size = usize::from(trailer[7]);
    if !matches!(offset_int_size, 1 | 2 | 4 | 8) || !matches!(object_ref_size, 1 | 2 | 4 | 8) {
        return None;
    }
    let num_objects = u64::from_be_bytes(trailer[8..16].try_into().ok()?);
    let top_object = u64::from_be_bytes(trailer[16..24].try_into().ok()?);
    let offset_table_offset = u64::from_be_bytes(trailer[24..32].try_into().ok()?);

    if num_objects == 0 || num_objects > MAX_PLIST_OBJECTS as u64 || top_object >= num_objects {
        return None;
    }
    let num_objects = usize::try_from(num_objects).ok()?;
    let top_object = usize::try_from(top_object).ok()?;
    let offset_table_offset = usize::try_from(offset_table_offset).ok()?;

    if offset_table_offset < 8 || offset_table_offset > trailer_start {
        return None;
    }
    let offset_table_bytes = num_objects.checked_mul(offset_int_size)?;
    if offset_table_offset.checked_add(offset_table_bytes)? > trailer_start {
        return None;
    }

    let decoder = BinaryPlist {
        bytes,
        offset_int_size,
        object_ref_size,
        num_objects,
        offset_table_offset,
    };
    let mut visiting = Vec::with_capacity(MAX_PLIST_DEPTH + 1);
    let mut budget = DecodeBudget::new();
    decoder.decode_object(top_object, 0, &mut visiting, &mut budget)
}

struct BinaryPlist<'a> {
    bytes: &'a [u8],
    offset_int_size: usize,
    object_ref_size: usize,
    num_objects: usize,
    offset_table_offset: usize,
}

impl BinaryPlist<'_> {
    fn object_offset(&self, index: usize) -> Option<usize> {
        if index >= self.num_objects {
            return None;
        }
        let start = self
            .offset_table_offset
            .checked_add(index.checked_mul(self.offset_int_size)?)?;
        let end = start.checked_add(self.offset_int_size)?;
        let raw = read_be_u64(self.bytes.get(start..end)?)?;
        let offset = usize::try_from(raw).ok()?;
        if offset < 8 || offset >= self.offset_table_offset {
            return None;
        }
        Some(offset)
    }

    fn decode_object(
        &self,
        index: usize,
        depth: usize,
        visiting: &mut Vec<usize>,
        budget: &mut DecodeBudget,
    ) -> Option<PlistValue> {
        if depth > MAX_PLIST_DEPTH || visiting.contains(&index) {
            return None;
        }
        budget.consume_node()?;
        let offset = self.object_offset(index)?;
        let marker = *self.bytes.get(offset)?;
        let kind = marker >> 4;
        let low = marker & 0x0f;
        let pos = offset + 1;

        match kind {
            0x0 => match low {
                0x0 | 0x8 | 0x9 | 0xf => Some(PlistValue::Other),
                _ => None,
            },
            0x1 => {
                let (value, _) = self.read_int(pos, low)?;
                Some(PlistValue::Integer(value))
            }
            0x2 => match low {
                2 => {
                    let end = pos.checked_add(4)?;
                    if end > self.offset_table_offset {
                        return None;
                    }
                    let value = f32::from_be_bytes(self.bytes.get(pos..end)?.try_into().ok()?);
                    value
                        .is_finite()
                        .then_some(PlistValue::Real(f64::from(value)))
                }
                3 => {
                    let end = pos.checked_add(8)?;
                    if end > self.offset_table_offset {
                        return None;
                    }
                    let value = f64::from_be_bytes(self.bytes.get(pos..end)?.try_into().ok()?);
                    value.is_finite().then_some(PlistValue::Real(value))
                }
                _ => None,
            },
            0x3 => {
                // Date: 8-byte IEEE 754 float seconds since 2001-01-01.
                if low != 3 || pos.checked_add(8)? > self.offset_table_offset {
                    return None;
                }
                Some(PlistValue::Other)
            }
            0x4 => {
                // Binary data: validate bounds and discard without materializing raw bytes.
                let (count, data_pos) = self.read_count(pos, low)?;
                if data_pos.checked_add(count)? > self.offset_table_offset {
                    return None;
                }
                Some(PlistValue::Other)
            }
            0x5 => {
                // ASCII string.
                let (count, data_pos) = self.read_count(pos, low)?;
                if count > MAX_PLIST_STRING_BYTES {
                    return None;
                }
                let end = data_pos.checked_add(count)?;
                if end > self.offset_table_offset {
                    return None;
                }
                budget.consume_bytes(count)?;
                let text = std::str::from_utf8(self.bytes.get(data_pos..end)?).ok()?;
                Some(PlistValue::String(text.to_owned()))
            }
            0x6 => {
                // UTF-16BE string (`count` is the number of 16-bit code units).
                let (unit_count, data_pos) = self.read_count(pos, low)?;
                let byte_len = unit_count.checked_mul(2)?;
                if byte_len > MAX_PLIST_STRING_BYTES {
                    return None;
                }
                let end = data_pos.checked_add(byte_len)?;
                if end > self.offset_table_offset {
                    return None;
                }
                budget.consume_bytes(byte_len)?;
                let raw = self.bytes.get(data_pos..end)?;
                let mut units = Vec::with_capacity(unit_count);
                let (chunks, remainder) = raw.as_chunks::<2>();
                debug_assert!(remainder.is_empty());
                for chunk in chunks {
                    units.push(u16::from_be_bytes(*chunk));
                }
                let text = String::from_utf16(&units).ok()?;
                if text.len() > byte_len {
                    budget.consume_bytes(text.len() - byte_len)?;
                }
                Some(PlistValue::String(text))
            }
            0x7 => {
                // UTF-8 string.
                let (count, data_pos) = self.read_count(pos, low)?;
                if count > MAX_PLIST_STRING_BYTES {
                    return None;
                }
                let end = data_pos.checked_add(count)?;
                if end > self.offset_table_offset {
                    return None;
                }
                budget.consume_bytes(count)?;
                let text = std::str::from_utf8(self.bytes.get(data_pos..end)?).ok()?;
                Some(PlistValue::String(text.to_owned()))
            }
            0x8 => {
                // UID: (low + 1) bytes.
                let len = usize::from(low) + 1;
                if pos.checked_add(len)? > self.offset_table_offset {
                    return None;
                }
                Some(PlistValue::Other)
            }
            0xA | 0xC => {
                // Array / Set.
                let (count, refs_pos) = self.read_count(pos, low)?;
                if count > MAX_PLIST_ARRAY_ITEMS || count > budget.remaining_nodes {
                    return None;
                }
                let refs_bytes = count.checked_mul(self.object_ref_size)?;
                if refs_pos.checked_add(refs_bytes)? > self.offset_table_offset {
                    return None;
                }
                visiting.push(index);
                let mut items = Vec::with_capacity(count);
                for item_index in 0..count {
                    let ref_start = refs_pos + item_index * self.object_ref_size;
                    let ref_end = ref_start + self.object_ref_size;
                    let child_ref = read_be_u64(self.bytes.get(ref_start..ref_end)?)?;
                    let child_index = usize::try_from(child_ref).ok()?;
                    let Some(child) = self.decode_object(child_index, depth + 1, visiting, budget)
                    else {
                        visiting.pop();
                        return None;
                    };
                    items.push(child);
                }
                visiting.pop();
                Some(PlistValue::Array(items))
            }
            0xD => {
                // Dictionary: validate ref table bounds and discard.
                let (count, refs_pos) = self.read_count(pos, low)?;
                let pairs_bytes = count.checked_mul(2)?.checked_mul(self.object_ref_size)?;
                if refs_pos.checked_add(pairs_bytes)? > self.offset_table_offset {
                    return None;
                }
                Some(PlistValue::Other)
            }
            _ => None,
        }
    }

    fn read_int(&self, pos: usize, low: u8) -> Option<(i64, usize)> {
        if low > 4 {
            return None;
        }
        let byte_len = 1usize << low;
        let end = pos.checked_add(byte_len)?;
        if end > self.offset_table_offset {
            return None;
        }
        let raw = self.bytes.get(pos..end)?;
        let value = match byte_len {
            1 => i64::from(raw[0]),
            2 => i64::from(u16::from_be_bytes(raw.try_into().ok()?)),
            4 => i64::from(u32::from_be_bytes(raw.try_into().ok()?)),
            8 => i64::from_be_bytes(raw.try_into().ok()?),
            16 => i64::try_from(i128::from_be_bytes(raw.try_into().ok()?)).ok()?,
            _ => return None,
        };
        Some((value, end))
    }

    fn read_count(&self, pos: usize, low: u8) -> Option<(usize, usize)> {
        if low < 0x0f {
            return Some((usize::from(low), pos));
        }
        let marker = *self.bytes.get(pos)?;
        if (marker >> 4) != 0x1 {
            return None;
        }
        let (value, next) = self.read_int(pos + 1, marker & 0x0f)?;
        let count = usize::try_from(value).ok()?;
        Some((count, next))
    }
}

fn read_be_u64(slice: &[u8]) -> Option<u64> {
    match slice.len() {
        1 => Some(u64::from(slice[0])),
        2 => Some(u64::from(u16::from_be_bytes(slice.try_into().ok()?))),
        4 => Some(u64::from(u32::from_be_bytes(slice.try_into().ok()?))),
        8 => Some(u64::from_be_bytes(slice.try_into().ok()?)),
        _ => None,
    }
}

fn parse_xml_plist(bytes: &[u8]) -> Option<PlistValue> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let text = std::str::from_utf8(bytes).ok()?;
    if contains_ascii_case_insensitive(text, "<!entity") {
        return None;
    }
    let mut parser = XmlPlist::new(text);
    let mut budget = DecodeBudget::new();
    parser.skip_prolog()?;
    parser.expect_open_tag("plist")?;
    parser.skip_ws_and_comments()?;
    let value = parser.parse_value(0, &mut budget)?;
    parser.skip_ws_and_comments()?;
    parser.expect_close_tag("plist")?;
    parser.skip_ws_and_comments()?;
    parser.rest().is_empty().then_some(value)
}

fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

struct XmlPlist<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> XmlPlist<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, pos: 0 }
    }

    fn rest(&self) -> &'a str {
        &self.input[self.pos..]
    }

    fn skip_ws(&mut self) {
        let trimmed = self
            .rest()
            .trim_start_matches(|c: char| c.is_ascii_whitespace());
        self.pos = self.input.len() - trimmed.len();
    }

    fn skip_ws_and_comments(&mut self) -> Option<()> {
        loop {
            self.skip_ws();
            if self.rest().starts_with("<!--") {
                let end = self.rest().find("-->")?;
                self.pos += end + 3;
                continue;
            }
            break;
        }
        Some(())
    }

    fn skip_prolog(&mut self) -> Option<()> {
        self.skip_ws_and_comments()?;
        if self.rest().starts_with("<?xml") {
            let end = self.rest().find("?>")?;
            self.pos += end + 2;
            self.skip_ws_and_comments()?;
        }
        if self
            .rest()
            .as_bytes()
            .get(..9)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"<!doctype"))
        {
            let end = self.rest().find('>')?;
            let doctype = &self.rest()[..end];
            // Reject internal DTD subsets (`[...]`) to prevent entity expansion attacks.
            if doctype.contains('[') {
                return None;
            }
            self.pos += end + 1;
            self.skip_ws_and_comments()?;
        }
        Some(())
    }

    fn expect_open_tag(&mut self, name: &str) -> Option<()> {
        let rest = self.rest();
        if !rest.starts_with('<') {
            return None;
        }
        let after_lt = &rest[1..];
        let after_name = after_lt.strip_prefix(name)?;
        let boundary = after_name.as_bytes().first().copied()?;
        if !matches!(boundary, b'>' | b' ' | b'\t' | b'\r' | b'\n') {
            return None;
        }
        let close = rest.find('>')?;
        if rest[..close].ends_with('/') {
            return None;
        }
        self.pos += close + 1;
        Some(())
    }

    fn expect_close_tag(&mut self, name: &str) -> Option<()> {
        let rest = self.rest();
        let after = rest.strip_prefix("</")?.strip_prefix(name)?;
        let close = after.find('>')?;
        if !after[..close].trim().is_empty() {
            return None;
        }
        self.pos += 2 + name.len() + close + 1;
        Some(())
    }

    fn read_tag_header(&mut self) -> Option<(&'a str, bool)> {
        let rest = self.rest();
        if !rest.starts_with('<')
            || rest.starts_with("</")
            || rest.starts_with("<!")
            || rest.starts_with("<?")
        {
            return None;
        }
        let close = rest.find('>')?;
        let inner = &rest[1..close];
        let self_closing = inner.ends_with('/');
        let inner = inner.strip_suffix('/').unwrap_or(inner);
        let name_end = inner
            .find(|c: char| c.is_ascii_whitespace())
            .unwrap_or(inner.len());
        let name = &inner[..name_end];
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return None;
        }
        self.pos += close + 1;
        Some((name, self_closing))
    }

    fn parse_value(&mut self, depth: usize, budget: &mut DecodeBudget) -> Option<PlistValue> {
        if depth > MAX_PLIST_DEPTH {
            return None;
        }
        budget.consume_node()?;
        self.skip_ws_and_comments()?;
        let (tag, self_closing) = self.read_tag_header()?;
        match tag {
            "string" => {
                if self_closing {
                    return Some(PlistValue::String(String::new()));
                }
                let text = self.read_text_until_close("string")?;
                budget.consume_bytes(text.len())?;
                Some(PlistValue::String(text))
            }
            "integer" => {
                if self_closing {
                    return None;
                }
                let text = self.read_text_until_close("integer")?;
                let value = text.trim().parse::<i64>().ok()?;
                Some(PlistValue::Integer(value))
            }
            "real" => {
                if self_closing {
                    return None;
                }
                let text = self.read_text_until_close("real")?;
                let value = text.trim().parse::<f64>().ok()?;
                value.is_finite().then_some(PlistValue::Real(value))
            }
            "array" => {
                if self_closing {
                    return Some(PlistValue::Array(Vec::new()));
                }
                let mut items = Vec::new();
                loop {
                    self.skip_ws_and_comments()?;
                    if self.rest().starts_with("</") {
                        self.expect_close_tag("array")?;
                        break;
                    }
                    if items.len() >= MAX_PLIST_ARRAY_ITEMS {
                        return None;
                    }
                    items.push(self.parse_value(depth + 1, budget)?);
                }
                Some(PlistValue::Array(items))
            }
            "true" | "false" => {
                if !self_closing {
                    self.skip_ws_and_comments()?;
                    self.expect_close_tag(tag)?;
                }
                Some(PlistValue::Other)
            }
            "date" | "data" => {
                if !self_closing {
                    self.skip_text_until_close(tag)?;
                }
                Some(PlistValue::Other)
            }
            "dict" => {
                if !self_closing {
                    loop {
                        self.skip_ws_and_comments()?;
                        if self.rest().starts_with("</") {
                            self.expect_close_tag("dict")?;
                            break;
                        }
                        let (key_tag, key_empty) = self.read_tag_header()?;
                        if key_tag != "key" {
                            return None;
                        }
                        if !key_empty {
                            self.skip_text_until_close("key")?;
                        }
                        let _ = self.parse_value(depth + 1, budget)?;
                    }
                }
                Some(PlistValue::Other)
            }
            _ => None,
        }
    }

    fn skip_text_until_close(&mut self, tag: &str) -> Option<()> {
        let close_needle = format!("</{tag}>");
        let end = self.rest().find(&close_needle)?;
        self.pos += end + close_needle.len();
        Some(())
    }

    fn read_text_until_close(&mut self, tag: &str) -> Option<String> {
        let mut out = String::new();
        loop {
            let rest = self.rest();
            if rest.is_empty() {
                return None;
            }
            if rest.starts_with("</") {
                self.expect_close_tag(tag)?;
                return Some(out);
            }
            if rest.starts_with("<![CDATA[") {
                let end = rest.find("]]>")?;
                let cdata = &rest[9..end];
                if out.len().checked_add(cdata.len())? > MAX_PLIST_STRING_BYTES {
                    return None;
                }
                out.push_str(cdata);
                self.pos += end + 3;
                continue;
            }
            if rest.starts_with("<!--") {
                let end = rest.find("-->")?;
                self.pos += end + 3;
                continue;
            }
            if rest.starts_with('<') {
                return None;
            }
            let next_lt = rest.find('<')?;
            let chunk = &rest[..next_lt];
            unescape_xml(chunk, &mut out)?;
            self.pos += next_lt;
        }
    }
}

fn unescape_xml(input: &str, out: &mut String) -> Option<()> {
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        let prefix = &rest[..amp];
        if out.len().checked_add(prefix.len())? > MAX_PLIST_STRING_BYTES {
            return None;
        }
        out.push_str(prefix);
        rest = &rest[amp + 1..];
        let semi = rest.find(';')?;
        let entity = &rest[..semi];
        let ch = match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                let code = u32::from_str_radix(&entity[2..], 16).ok()?;
                (code != 0).then(|| char::from_u32(code)).flatten()?
            }
            _ if entity.starts_with('#') => {
                let code = entity[1..].parse::<u32>().ok()?;
                (code != 0).then(|| char::from_u32(code)).flatten()?
            }
            _ => return None,
        };
        if out.len().checked_add(ch.len_utf8())? > MAX_PLIST_STRING_BYTES {
            return None;
        }
        out.push(ch);
        rest = &rest[semi + 1..];
    }
    if out.len().checked_add(rest.len())? > MAX_PLIST_STRING_BYTES {
        return None;
    }
    out.push_str(rest);
    Some(())
}

#[cfg(test)]
pub(crate) mod test_support {
    /// Encode a small `bplist00` fixture for cross-platform parser unit tests.
    pub(crate) enum BplistNode<'a> {
        Ascii(&'a str),
        Utf16(&'a str),
        Int(i64),
        Real64(f64),
        Data(&'a [u8]),
        Array(Vec<usize>),
    }

    pub(crate) fn encode_bplist(nodes: &[BplistNode<'_>], top: usize) -> Vec<u8> {
        let mut out = Vec::from(*b"bplist00");
        let mut offsets = Vec::with_capacity(nodes.len());
        let ref_size = 1u8;
        for node in nodes {
            offsets.push(out.len());
            match node {
                BplistNode::Ascii(text) => {
                    push_marker_len(&mut out, 0x50, text.len());
                    out.extend_from_slice(text.as_bytes());
                }
                BplistNode::Utf16(text) => {
                    let units: Vec<u16> = text.encode_utf16().collect();
                    push_marker_len(&mut out, 0x60, units.len());
                    for unit in units {
                        out.extend_from_slice(&unit.to_be_bytes());
                    }
                }
                BplistNode::Int(value) => {
                    if *value >= 0 && *value <= i64::from(u8::MAX) {
                        out.push(0x10);
                        out.push(*value as u8);
                    } else if *value >= 0 && *value <= i64::from(u16::MAX) {
                        out.push(0x11);
                        out.extend_from_slice(&(*value as u16).to_be_bytes());
                    } else if *value >= 0 && *value <= i64::from(u32::MAX) {
                        out.push(0x12);
                        out.extend_from_slice(&(*value as u32).to_be_bytes());
                    } else {
                        out.push(0x13);
                        out.extend_from_slice(&value.to_be_bytes());
                    }
                }
                BplistNode::Real64(value) => {
                    out.push(0x23);
                    out.extend_from_slice(&value.to_be_bytes());
                }
                BplistNode::Data(bytes) => {
                    push_marker_len(&mut out, 0x40, bytes.len());
                    out.extend_from_slice(bytes);
                }
                BplistNode::Array(refs) => {
                    push_marker_len(&mut out, 0xA0, refs.len());
                    for &child in refs {
                        out.push(u8::try_from(child).expect("test node index fits u8"));
                    }
                }
            }
        }
        let offset_table_offset = out.len();
        let offset_int_size = if offset_table_offset <= usize::from(u8::MAX) {
            1u8
        } else {
            2u8
        };
        for offset in offsets {
            if offset_int_size == 1 {
                out.push(offset as u8);
            } else {
                out.extend_from_slice(&(offset as u16).to_be_bytes());
            }
        }
        out.extend_from_slice(&[0u8; 6]);
        out.push(offset_int_size);
        out.push(ref_size);
        out.extend_from_slice(&(nodes.len() as u64).to_be_bytes());
        out.extend_from_slice(&(top as u64).to_be_bytes());
        out.extend_from_slice(&(offset_table_offset as u64).to_be_bytes());
        out
    }

    fn push_marker_len(out: &mut Vec<u8>, kind: u8, len: usize) {
        if len < 0x0f {
            out.push(kind | (len as u8));
        } else {
            out.push(kind | 0x0f);
            if len <= usize::from(u8::MAX) {
                out.push(0x10);
                out.push(len as u8);
            } else {
                out.push(0x11);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{BplistNode, encode_bplist};
    use super::*;

    #[test]
    fn binary_plist_decodes_ascii_utf16_extended_lengths_ints_and_reals() {
        let long_url = "https://example.test/watch/1234567890?page=2";
        let unicode_title = "日本語タイトル 🎬";
        let bytes = encode_bplist(
            &[
                BplistNode::Array(vec![1, 2]),
                BplistNode::Ascii(long_url),
                BplistNode::Utf16(unicode_title),
            ],
            0,
        );
        let parsed = parse_plist(&bytes).unwrap();
        assert_eq!(parsed.strings(), vec![long_url, unicode_title]);

        let int_bytes = encode_bplist(&[BplistNode::Int(1920)], 0);
        assert_eq!(parse_plist(&int_bytes).unwrap().as_u32(), Some(1920));

        let real_bytes = encode_bplist(&[BplistNode::Real64(1080.0)], 0);
        assert_eq!(parse_plist(&real_bytes).unwrap().as_u32(), Some(1080));

        let neg_bytes = encode_bplist(&[BplistNode::Int(-5)], 0);
        assert_eq!(parse_plist(&neg_bytes).unwrap().as_u32(), None);

        let blob_bytes = encode_bplist(&[BplistNode::Data(b"\x01\x02\x03\x04")], 0);
        assert_eq!(parse_plist(&blob_bytes), Some(PlistValue::Other));
    }

    #[test]
    fn binary_plist_rejects_cycles_and_truncated_or_oversized_inputs() {
        // Cyclic array pointing to itself.
        let cyclic = encode_bplist(&[BplistNode::Array(vec![0])], 0);
        assert_eq!(parse_plist(&cyclic), None);

        // Truncated bplist.
        assert_eq!(parse_plist(b"bplist00short"), None);

        // Oversized input.
        let mut oversized = b"bplist00".to_vec();
        oversized.resize(MAX_PLIST_BYTES + 1, 0);
        assert_eq!(parse_plist(&oversized), None);
    }

    #[test]
    fn xml_plist_decodes_arrays_entities_numbers_and_rejects_xxe() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<array>
    <string>https://example.test/v?id=42&amp;page=1</string>
    <string><![CDATA[https://example.test/raw?a=1&b=2]]></string>
</array>
</plist>"#;
        let parsed = parse_plist(xml).unwrap();
        assert_eq!(
            parsed.strings(),
            vec![
                "https://example.test/v?id=42&page=1",
                "https://example.test/raw?a=1&b=2"
            ]
        );

        let width_xml = br#"<plist version="1.0"><integer>3840</integer></plist>"#;
        assert_eq!(parse_plist(width_xml).unwrap().as_u32(), Some(3840));

        let xxe = br#"<?xml version="1.0"?>
<!DOCTYPE plist [<!ENTITY secret SYSTEM "file:///etc/passwd">]>
<plist version="1.0"><string>&secret;</string></plist>"#;
        assert_eq!(parse_plist(xxe), None);
    }

    #[test]
    fn binary_plist_rejects_dag_bombs_via_node_and_byte_budgets() {
        // Byte-budget DAG bomb: nested binary-tree arrays referencing the same child twice per
        // level expand one 4 KiB string to 2^5 = 32 copies (128 KiB > 64 KiB budget) using only
        // 6 objects and depth 5.
        let payload = "a".repeat(4096);
        let byte_bomb = encode_bplist(
            &[
                BplistNode::Array(vec![1, 1]),
                BplistNode::Array(vec![2, 2]),
                BplistNode::Array(vec![3, 3]),
                BplistNode::Array(vec![4, 4]),
                BplistNode::Array(vec![5, 5]),
                BplistNode::Ascii(&payload),
            ],
            0,
        );
        assert_eq!(parse_plist(&byte_bomb), None);

        // Node-budget DAG bomb: 6-level DAG with 4 shared refs per level expands to
        // 1 + 4 + 16 + 64 + 256 + 1024 + 4096 = 5461 nodes (> 1024 budget) using only 7 objects.
        let node_bomb = encode_bplist(
            &[
                BplistNode::Array(vec![1, 1, 1, 1]),
                BplistNode::Array(vec![2, 2, 2, 2]),
                BplistNode::Array(vec![3, 3, 3, 3]),
                BplistNode::Array(vec![4, 4, 4, 4]),
                BplistNode::Array(vec![5, 5, 5, 5]),
                BplistNode::Array(vec![6, 6, 6, 6]),
                BplistNode::Ascii("x"),
            ],
            0,
        );
        assert_eq!(parse_plist(&node_bomb), None);

        // Benign shared string within both budgets still decodes cleanly.
        let benign_dag = encode_bplist(
            &[
                BplistNode::Array(vec![1, 1]),
                BplistNode::Ascii("https://example.test/ok"),
            ],
            0,
        );
        assert_eq!(
            parse_plist(&benign_dag).unwrap().strings(),
            vec!["https://example.test/ok", "https://example.test/ok"]
        );
    }
}
