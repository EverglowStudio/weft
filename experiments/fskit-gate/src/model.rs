use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use unicode_normalization::UnicodeNormalization;

pub const ROOT: u64 = 2;
pub const FORMAT: u32 = 2;
pub const MAX_FILE: u64 = 1024 * 1024;
pub const MAX_CHUNK: usize = 64 * 1024;
pub const MAX_XATTR_NAME: usize = 127;
pub const MAX_XATTRS: usize = 64;
pub const MAX_XATTR_BYTES: usize = 512 * 1024;
pub const MAX_FRAME: usize = 4 * 1024 * 1024;
pub const MAX_NODES: usize = 256;
pub const MAX_INTENTS: usize = 128;
pub const MAX_EVENTS: usize = 2048;
pub type Result<T> = std::result::Result<T, i32>;

pub fn io<T>(value: std::io::Result<T>) -> Result<T> {
    value.map_err(|e| e.raw_os_error().unwrap_or(libc::EIO))
}
pub fn number(v: &Value, key: &str) -> Result<u64> {
    v[key].as_u64().ok_or(libc::EINVAL)
}
pub fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key].as_str().ok_or(libc::EINVAL)
}
pub fn name(s: &str) -> Result<String> {
    let n: String = s.nfc().collect();
    if n.is_empty() || n.len() > 255 || n == "." || n == ".." || n.contains(['/', '\0']) {
        return Err(libc::EINVAL);
    }
    Ok(n)
}
pub fn hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub fn xattr_name(s: &str) -> Result<()> {
    if s.is_empty() || s.contains('\0') {
        return Err(libc::EINVAL);
    }
    if s.len() > MAX_XATTR_NAME {
        return Err(libc::ENAMETOOLONG);
    }
    // Attribute keys are exact UTF-8 strings, not normalized directory names.
    Ok(())
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Node {
    pub id: u64,
    pub kind: String,
    pub data: String,
    pub size: u64,
    pub version: u64,
    pub mode: u32,
    pub target: String,
    pub xattrs: BTreeMap<String, Vec<u8>>,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Entry {
    pub edge: u64,
    pub parent: u64,
    pub name: String,
    pub node: u64,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub id: String,
    pub kind: String,
    pub parent: u64,
    pub name: String,
    pub source_parent: u64,
    pub source_name: String,
    pub expected_id: Option<u64>,
    pub expected_version: Option<u64>,
    pub hash: String,
    pub size: u64,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Intent {
    pub plan: Plan,
    pub state: String,
    pub materialized_id: Option<u64>,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Catalog {
    pub format: u32,
    pub run: String,
    pub next: u64,
    pub revision: u64,
    pub nodes: BTreeMap<u64, Node>,
    pub entries: Vec<Entry>,
    pub intents: BTreeMap<String, Intent>,
    pub events: Vec<Value>,
}
impl Catalog {
    pub fn new(run: String) -> Self {
        let root = Node {
            id: ROOT,
            kind: "directory".into(),
            data: String::new(),
            size: 0,
            version: 1,
            mode: 0o755,
            target: String::new(),
            xattrs: BTreeMap::new(),
        };
        Self {
            format: FORMAT,
            run,
            next: 3,
            revision: 1,
            nodes: BTreeMap::from([(ROOT, root)]),
            entries: vec![],
            intents: BTreeMap::new(),
            events: vec![],
        }
    }
    pub fn node(&self, id: u64) -> Result<&Node> {
        self.nodes.get(&id).ok_or(libc::ENOENT)
    }
    pub fn dir(&self, id: u64) -> Result<()> {
        if self.node(id)?.kind == "directory" {
            Ok(())
        } else {
            Err(libc::ENOTDIR)
        }
    }
    pub fn entry(&self, parent: u64, n: &str) -> Option<&Entry> {
        self.entries
            .iter()
            .find(|e| e.parent == parent && e.name == n)
    }
    pub fn parent(&self, id: u64) -> u64 {
        self.entries
            .iter()
            .find(|e| e.node == id)
            .map_or(ROOT, |e| e.parent)
    }
    pub fn attr(&self, id: u64) -> Result<Value> {
        let n = self.node(id)?;
        let links = if id == ROOT {
            1
        } else {
            self.entries.iter().filter(|e| e.node == id).count()
        };
        Ok(
            json!({"id":id,"parent":self.parent(id),"kind":n.kind,"size":n.size,
            "mode":n.mode,"version":n.version,"links":links,"revision":self.revision}),
        )
    }
    pub fn allocate(&mut self) -> u64 {
        let id = self.next;
        self.next += 1;
        id
    }
    pub fn check_expected(&self, p: &Plan, actual: Option<u64>) -> Result<()> {
        if p.expected_id != actual
            || actual
                .map(|id| self.node(id).map(|n| n.version))
                .transpose()?
                != p.expected_version
        {
            return Err(libc::EBUSY);
        }
        Ok(())
    }
    pub fn event(&mut self, callback: &str, operation: Option<&str>) -> Result<()> {
        if self.events.len() >= MAX_EVENTS {
            return Err(libc::ENOSPC);
        }
        self.revision += 1;
        self.events
            .push(json!({"sequence":self.revision,"callback":callback,"operation_id":operation}));
        Ok(())
    }
}
