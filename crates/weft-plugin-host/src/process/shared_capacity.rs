use super::{Error, ProcessCapacity};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

const LOCK_FILE: &str = "process-budget.lock";
const BUDGET_FILE: &str = "process-budget.json";
const MAX_HOLDER_ID_BYTES: usize = 256;

/// Process-slot counts attributed to a single holder in a [`SharedCapacityLedger`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HolderCounts {
    pub resident: usize,
    pub starting: usize,
    pub exiting: usize,
    pub reserved: usize,
}

impl HolderCounts {
    pub fn total(&self) -> usize {
        self.resident
            .saturating_add(self.starting)
            .saturating_add(self.exiting)
            .saturating_add(self.reserved)
    }

    fn checked_total(&self) -> Option<usize> {
        self.resident
            .checked_add(self.starting)?
            .checked_add(self.exiting)?
            .checked_add(self.reserved)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HolderEntry {
    pid: u32,
    counts: HolderCounts,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BudgetState {
    limit: usize,
    holders: BTreeMap<String, HolderEntry>,
}

/// Multi-process capacity ledger coordinating the global plugin/worker slot limit
/// across coexisting hosts and detached transfer workers on one data root.
#[derive(Clone, Debug)]
pub struct SharedCapacityLedger {
    inner: Arc<LedgerInner>,
}

#[derive(Debug)]
struct LedgerInner {
    dir: PathBuf,
    lock_path: PathBuf,
    budget_path: PathBuf,
    limit: usize,
}

impl SharedCapacityLedger {
    /// Open or initialize `<dir>/process-budget.lock` and `<dir>/process-budget.json`.
    pub fn open(dir: impl AsRef<Path>, limit: usize) -> io::Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let dir = fs::canonicalize(dir)?;
        let lock_path = dir.join(LOCK_FILE);
        let budget_path = dir.join(BUDGET_FILE);
        let _guard = BudgetLock::acquire(&lock_path)?;
        let (state, dirty) = load_budget(&budget_path, limit)?;
        if dirty || !budget_path.exists() {
            write_budget_atomic(&dir, &budget_path, &state)?;
        }
        Ok(Self {
            inner: Arc::new(LedgerInner {
                dir,
                lock_path,
                budget_path,
                limit,
            }),
        })
    }

    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Snapshot global totals across all live holders, pruning dead PIDs.
    pub fn snapshot(&self) -> io::Result<ProcessCapacity> {
        let _guard = BudgetLock::acquire(&self.inner.lock_path)?;
        let (state, pruned) = load_budget(&self.inner.budget_path, self.inner.limit)?;
        if pruned {
            write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        }
        let mut resident = 0usize;
        let mut starting = 0usize;
        let mut exiting = 0usize;
        let mut reserved = 0usize;
        for entry in state.holders.values() {
            resident = resident.saturating_add(entry.counts.resident);
            starting = starting.saturating_add(entry.counts.starting);
            exiting = exiting.saturating_add(entry.counts.exiting);
            reserved = reserved.saturating_add(entry.counts.reserved);
        }
        Ok(ProcessCapacity {
            limit: state.limit.min(self.inner.limit),
            resident,
            starting,
            exiting,
            reserved,
            executor_replicas: 0,
        })
    }

    /// Atomically reconcile `holder_id`'s counts against the global limit.
    /// Fails with [`Error::Capacity`] without mutating existing holders when
    /// `sum(all live holders) + delta > limit`.
    pub fn sync_holder(
        &self,
        holder_id: &str,
        pid: u32,
        counts: HolderCounts,
    ) -> Result<(), Error> {
        validate_holder_id(holder_id)?;
        let new_self = counts.checked_total().ok_or(Error::Capacity)?;
        let _guard = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, _) = load_budget(&self.inner.budget_path, self.inner.limit)?;
        let effective_limit = state.limit.min(self.inner.limit);
        let prev_self = state
            .holders
            .get(holder_id)
            .map_or(0, |entry| entry.counts.total());
        let mut other_total = 0usize;
        for (id, entry) in &state.holders {
            if id != holder_id {
                other_total = other_total
                    .checked_add(entry.counts.checked_total().ok_or(Error::Capacity)?)
                    .ok_or(Error::Capacity)?;
            }
        }
        if new_self > prev_self {
            let delta = new_self - prev_self;
            let current_total = other_total.checked_add(prev_self).ok_or(Error::Capacity)?;
            let next_total = current_total.checked_add(delta).ok_or(Error::Capacity)?;
            if next_total > effective_limit {
                return Err(Error::Capacity);
            }
        }
        state
            .holders
            .insert(holder_id.to_owned(), HolderEntry { pid, counts });
        write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        Ok(())
    }

    /// Remove `holder_id` from the ledger and prune any dead holders.
    pub fn remove_holder(&self, holder_id: &str) -> io::Result<()> {
        let _guard = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, pruned) = load_budget(&self.inner.budget_path, self.inner.limit)?;
        let removed = state.holders.remove(holder_id).is_some();
        if removed || pruned || !self.inner.budget_path.exists() {
            write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        }
        Ok(())
    }

    /// Reserve `count` slots for an external process (e.g. a detached transfer
    /// worker). Dropping the returned guard releases only the slots it reserved.
    pub fn reserve_external(
        &self,
        holder_id: &str,
        pid: u32,
        count: usize,
    ) -> Result<ExternalSlotGuard, Error> {
        validate_holder_id(holder_id)?;
        let _guard = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, _) = load_budget(&self.inner.budget_path, self.inner.limit)?;
        let effective_limit = state.limit.min(self.inner.limit);
        let mut current_total = 0usize;
        for entry in state.holders.values() {
            current_total = current_total
                .checked_add(entry.counts.checked_total().ok_or(Error::Capacity)?)
                .ok_or(Error::Capacity)?;
        }
        let next_total = current_total.checked_add(count).ok_or(Error::Capacity)?;
        if next_total > effective_limit {
            return Err(Error::Capacity);
        }
        let entry = state
            .holders
            .entry(holder_id.to_owned())
            .or_insert_with(|| HolderEntry {
                pid,
                counts: HolderCounts::default(),
            });
        entry.pid = pid;
        entry.counts.reserved = entry
            .counts
            .reserved
            .checked_add(count)
            .ok_or(Error::Capacity)?;
        write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        Ok(ExternalSlotGuard {
            ledger: self.clone(),
            holder_id: holder_id.to_owned(),
            count,
            released: false,
        })
    }

    fn release_external_slots(&self, holder_id: &str, count: usize) -> io::Result<()> {
        let _guard = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, pruned) = load_budget(&self.inner.budget_path, self.inner.limit)?;
        let mut changed = pruned;
        if let Some(entry) = state.holders.get_mut(holder_id) {
            entry.counts.reserved = entry.counts.reserved.saturating_sub(count);
            if entry.counts.total() == 0 {
                state.holders.remove(holder_id);
            }
            changed = true;
        }
        if changed {
            write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        }
        Ok(())
    }
}

/// RAII reservation guard for detached workers sharing a [`SharedCapacityLedger`].
#[must_use = "dropping an ExternalSlotGuard releases its reserved shared capacity slots"]
pub struct ExternalSlotGuard {
    ledger: SharedCapacityLedger,
    holder_id: String,
    count: usize,
    released: bool,
}

impl ExternalSlotGuard {
    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    pub fn count(&self) -> usize {
        self.count
    }

    /// Explicitly release the reserved slots, surfacing any I/O error.
    pub fn release(mut self) -> io::Result<()> {
        self.released = true;
        self.ledger
            .release_external_slots(&self.holder_id, self.count)
    }
}

impl Drop for ExternalSlotGuard {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            let _ = self
                .ledger
                .release_external_slots(&self.holder_id, self.count);
        }
    }
}

fn validate_holder_id(holder_id: &str) -> Result<(), Error> {
    if holder_id.is_empty() || holder_id.len() > MAX_HOLDER_ID_BYTES {
        return Err(Error::Invalid("invalid capacity holder identity"));
    }
    Ok(())
}

fn is_pid_alive(pid: u32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    match nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None) {
        Ok(()) => true,
        Err(nix::errno::Errno::EPERM) => true,
        Err(nix::errno::Errno::ESRCH) => false,
        Err(_) => true,
    }
}

fn regular_or_missing(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "process budget path is not a regular file",
        )),
        Err(error) => Err(error),
    }
}

struct BudgetLock {
    file: File,
    owner_pid: u32,
}

impl BudgetLock {
    fn acquire(path: &Path) -> io::Result<Self> {
        regular_or_missing(path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(path)?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "process budget lock path is not a regular file",
            ));
        }
        loop {
            match file.lock() {
                Ok(()) => {
                    return Ok(Self {
                        file,
                        owner_pid: std::process::id(),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for BudgetLock {
    fn drop(&mut self) {
        if std::process::id() != self.owner_pid {
            return;
        }
        while let Err(error) = self.file.unlock() {
            if error.kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
    }
}

fn load_budget(path: &Path, default_limit: usize) -> io::Result<(BudgetState, bool)> {
    regular_or_missing(path)?;
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok((
                BudgetState {
                    limit: default_limit,
                    holders: BTreeMap::new(),
                },
                false,
            ));
        }
        Err(error) => return Err(error),
    };
    let text = std::str::from_utf8(&bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "process budget file is not valid UTF-8",
        )
    })?;
    let mut state = decode_budget_json(text)?;
    let before = state.holders.len();
    state.holders.retain(|_, entry| is_pid_alive(entry.pid));
    let pruned = state.holders.len() != before;
    Ok((state, pruned))
}

fn write_budget_atomic(dir: &Path, target: &Path, state: &BudgetState) -> io::Result<()> {
    regular_or_missing(target)?;
    let payload = encode_budget_json(state);
    let mut tmp = tempfile::Builder::new()
        .prefix(".process-budget-")
        .suffix(".tmp")
        .tempfile_in(dir)?;
    tmp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    tmp.write_all(payload.as_bytes())?;
    tmp.as_file().sync_all()?;
    tmp.persist(target).map_err(|error| error.error)?;
    Ok(())
}

fn write_json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn encode_budget_json(state: &BudgetState) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(128 + state.holders.len() * 96);
    let _ = write!(out, "{{\"limit\":{},\"holders\":{{", state.limit);
    for (index, (id, entry)) in state.holders.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_json_string(&mut out, id);
        let _ = write!(
            out,
            ":{{\"pid\":{},\"resident\":{},\"starting\":{},\"exiting\":{},\"reserved\":{}}}",
            entry.pid,
            entry.counts.resident,
            entry.counts.starting,
            entry.counts.exiting,
            entry.counts.reserved
        );
    }
    out.push_str("}}\n");
    out
}

fn decode_budget_json(input: &str) -> io::Result<BudgetState> {
    let mut parser = JsonParser::new(input);
    let state = parser.parse_budget()?;
    parser.skip_ws();
    if !parser.is_eof() {
        return Err(invalid_json("trailing content after process budget JSON"));
    }
    Ok(state)
}

fn invalid_json(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn expect_byte(&mut self, expected: u8) -> io::Result<()> {
        self.skip_ws();
        match self.peek() {
            Some(b) if b == expected => {
                self.pos += 1;
                Ok(())
            }
            _ => Err(invalid_json("unexpected token in process budget JSON")),
        }
    }

    fn parse_budget(&mut self) -> io::Result<BudgetState> {
        self.expect_byte(b'{')?;
        let mut limit = None;
        let mut holders = None;
        self.skip_ws();
        if self.peek() != Some(b'}') {
            loop {
                let key = self.parse_string()?;
                self.expect_byte(b':')?;
                match key.as_str() {
                    "limit" => {
                        if limit.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate limit field"));
                        }
                    }
                    "holders" => {
                        if holders.replace(self.parse_holders()?).is_some() {
                            return Err(invalid_json("duplicate holders field"));
                        }
                    }
                    _ => return Err(invalid_json("unknown top-level field in process budget")),
                }
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.pos += 1,
                    Some(b'}') => break,
                    _ => return Err(invalid_json("expected ',' or '}' in process budget")),
                }
            }
        }
        self.expect_byte(b'}')?;
        Ok(BudgetState {
            limit: limit.ok_or_else(|| invalid_json("missing limit field"))?,
            holders: holders.ok_or_else(|| invalid_json("missing holders field"))?,
        })
    }

    fn parse_holders(&mut self) -> io::Result<BTreeMap<String, HolderEntry>> {
        self.expect_byte(b'{')?;
        let mut holders = BTreeMap::new();
        self.skip_ws();
        if self.peek() != Some(b'}') {
            loop {
                let id = self.parse_string()?;
                self.expect_byte(b':')?;
                let entry = self.parse_holder_entry()?;
                if holders.insert(id, entry).is_some() {
                    return Err(invalid_json("duplicate holder id in process budget"));
                }
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.pos += 1,
                    Some(b'}') => break,
                    _ => return Err(invalid_json("expected ',' or '}' in holders map")),
                }
            }
        }
        self.expect_byte(b'}')?;
        Ok(holders)
    }

    fn parse_holder_entry(&mut self) -> io::Result<HolderEntry> {
        self.expect_byte(b'{')?;
        let mut pid = None;
        let mut resident = None;
        let mut starting = None;
        let mut exiting = None;
        let mut reserved = None;
        self.skip_ws();
        if self.peek() != Some(b'}') {
            loop {
                let key = self.parse_string()?;
                self.expect_byte(b':')?;
                match key.as_str() {
                    "pid" => {
                        if pid.replace(self.parse_u32()?).is_some() {
                            return Err(invalid_json("duplicate pid field"));
                        }
                    }
                    "resident" => {
                        if resident.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate resident field"));
                        }
                    }
                    "starting" => {
                        if starting.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate starting field"));
                        }
                    }
                    "exiting" => {
                        if exiting.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate exiting field"));
                        }
                    }
                    "reserved" => {
                        if reserved.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate reserved field"));
                        }
                    }
                    _ => return Err(invalid_json("unknown field in holder entry")),
                }
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.pos += 1,
                    Some(b'}') => break,
                    _ => return Err(invalid_json("expected ',' or '}' in holder entry")),
                }
            }
        }
        self.expect_byte(b'}')?;
        Ok(HolderEntry {
            pid: pid.ok_or_else(|| invalid_json("missing pid field"))?,
            counts: HolderCounts {
                resident: resident.ok_or_else(|| invalid_json("missing resident field"))?,
                starting: starting.ok_or_else(|| invalid_json("missing starting field"))?,
                exiting: exiting.ok_or_else(|| invalid_json("missing exiting field"))?,
                reserved: reserved.ok_or_else(|| invalid_json("missing reserved field"))?,
            },
        })
    }

    fn parse_u64(&mut self) -> io::Result<u64> {
        self.skip_ws();
        let start = self.pos;
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    return Err(invalid_json("leading zeros are invalid in JSON numbers"));
                }
                return Ok(0);
            }
            Some(b'1'..=b'9') => {
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err(invalid_json("expected unsigned integer")),
        }
        let slice = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| invalid_json("invalid integer"))?;
        slice
            .parse::<u64>()
            .map_err(|_| invalid_json("integer overflow in process budget JSON"))
    }

    fn parse_usize(&mut self) -> io::Result<usize> {
        usize::try_from(self.parse_u64()?)
            .map_err(|_| invalid_json("usize overflow in process budget JSON"))
    }

    fn parse_u32(&mut self) -> io::Result<u32> {
        u32::try_from(self.parse_u64()?)
            .map_err(|_| invalid_json("u32 overflow in process budget JSON"))
    }

    fn parse_hex4(&mut self) -> io::Result<u16> {
        if self.pos + 4 > self.bytes.len() {
            return Err(invalid_json("truncated \\u escape"));
        }
        let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
            .map_err(|_| invalid_json("invalid \\u escape"))?;
        let value =
            u16::from_str_radix(hex, 16).map_err(|_| invalid_json("invalid hex in \\u escape"))?;
        self.pos += 4;
        Ok(value)
    }

    fn parse_string(&mut self) -> io::Result<String> {
        self.expect_byte(b'"')?;
        let mut out = String::new();
        while let Some(&b) = self.bytes.get(self.pos) {
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = *self
                        .bytes
                        .get(self.pos)
                        .ok_or_else(|| invalid_json("unterminated escape"))?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let unit = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&unit) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(invalid_json("unpaired high surrogate"));
                                }
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(invalid_json("invalid low surrogate"));
                                }
                                let code = 0x10000
                                    + (((u32::from(unit) - 0xD800) << 10)
                                        | (u32::from(low) - 0xDC00));
                                let ch = char::from_u32(code)
                                    .ok_or_else(|| invalid_json("invalid unicode scalar"))?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&unit) {
                                return Err(invalid_json("unpaired low surrogate"));
                            } else {
                                let ch = char::from_u32(u32::from(unit))
                                    .ok_or_else(|| invalid_json("invalid unicode scalar"))?;
                                out.push(ch);
                            }
                        }
                        _ => return Err(invalid_json("unsupported JSON escape")),
                    }
                }
                0x00..=0x1F => return Err(invalid_json("unescaped control character in string")),
                _ => {
                    let rest = std::str::from_utf8(&self.bytes[self.pos..])
                        .map_err(|_| invalid_json("invalid UTF-8 in string"))?;
                    let ch = rest
                        .chars()
                        .next()
                        .ok_or_else(|| invalid_json("unterminated string"))?;
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(invalid_json("unterminated JSON string"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_json_round_trips_with_escapes_and_rejects_malformed_input() {
        let mut holders = BTreeMap::new();
        holders.insert(
            "host-\"blue\"\\slot\n1".to_owned(),
            HolderEntry {
                pid: 4242,
                counts: HolderCounts {
                    resident: 3,
                    starting: 1,
                    exiting: 2,
                    reserved: 4,
                },
            },
        );
        let original = BudgetState { limit: 64, holders };
        let encoded = encode_budget_json(&original);
        assert_eq!(decode_budget_json(&encoded).unwrap(), original);

        // Pretty-printed JSON with reordered keys is also accepted.
        let pretty = r#"{
            "holders": {
                "worker-a": {
                    "reserved": 2,
                    "exiting": 0,
                    "starting": 1,
                    "resident": 3,
                    "pid": 99
                }
            },
            "limit": 16
        }"#;
        let parsed = decode_budget_json(pretty).unwrap();
        assert_eq!(parsed.limit, 16);
        assert_eq!(
            parsed.holders["worker-a"],
            HolderEntry {
                pid: 99,
                counts: HolderCounts {
                    resident: 3,
                    starting: 1,
                    exiting: 0,
                    reserved: 2,
                },
            }
        );

        for bad in [
            "",
            "{}",
            r#"{"limit": 64}"#,
            r#"{"limit": 01, "holders": {}}"#,
            r#"{"limit": 64, "holders": {}} trailing"#,
            r#"{"limit": 64, "holders": {"a": {"pid": 1}}}"#,
            r#"{"limit": 64, "holders": {}, "extra": 1}"#,
        ] {
            assert_eq!(
                decode_budget_json(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidData,
                "input should fail: {bad:?}"
            );
        }
    }

    #[test]
    fn dead_pid_entries_are_reclaimed_automatically_without_leaking_slots() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = SharedCapacityLedger::open(dir.path(), 4).unwrap();

        // Spawn a real child and wait for it to exit so we obtain a genuine dead PID.
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let dead_pid = child.id();
        assert!(child.wait().unwrap().success());

        // Seed the dead holder at full capacity (4/4), then verify automatic reclamation.
        ledger
            .sync_holder(
                "crashed-host",
                dead_pid,
                HolderCounts {
                    resident: 2,
                    starting: 1,
                    exiting: 0,
                    reserved: 1,
                },
            )
            .unwrap();

        // Next operation automatically prunes the dead PID and sees 0/4 used.
        let snap = ledger.snapshot().unwrap();
        assert_eq!(snap.limit, 4);
        assert_eq!(snap.resident, 0);
        assert_eq!(snap.starting, 0);
        assert_eq!(snap.exiting, 0);
        assert_eq!(snap.reserved, 0);

        // Live reservation succeeds for the full 4 slots after reclamation.
        let guard = ledger
            .reserve_external("live-worker", std::process::id(), 4)
            .unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 4);
        assert!(matches!(
            ledger.reserve_external("overflow", std::process::id(), 1),
            Err(Error::Capacity)
        ));
        guard.release().unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
    }
}
