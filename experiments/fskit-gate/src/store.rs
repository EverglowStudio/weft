use crate::model::*;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

// This bounded snapshot store is an experimental durability oracle. It neither
// opens a Weft database nor models CRDT, production CAS, sync, or garbage collection.
pub struct Store {
    root: PathBuf,
    pub catalog: Catalog,
    pub counts: BTreeMap<String, u64>,
    fail_commit: Option<String>,
    poisoned: bool,
    next_data: u64,
}
impl Store {
    pub fn open(root: PathBuf, run: String) -> Result<Self> {
        for sub in ["objects", "versions"] {
            let p = root.join(sub);
            if !p.exists() {
                io(fs::create_dir(&p))?;
            }
            if io(fs::symlink_metadata(&p))?.file_type().is_symlink() {
                return Err(libc::EINVAL);
            }
        }
        let path = root.join("catalog.json");
        let catalog = if path.exists() {
            let c: Catalog =
                serde_json::from_slice(&io(fs::read(&path))?).map_err(|_| libc::EIO)?;
            if c.format != FORMAT || c.run != run {
                return Err(libc::EINVAL);
            }
            c
        } else {
            Catalog::new(run)
        };
        let mut s = Self {
            root,
            catalog,
            counts: BTreeMap::new(),
            fail_commit: None,
            poisoned: false,
            next_data: 0,
        };
        for e in io(fs::read_dir(s.root.join("versions")))? {
            let e = io(e)?;
            let value = e
                .file_name()
                .to_str()
                .and_then(|n| n.strip_suffix(".data"))
                .and_then(|n| n.parse::<u64>().ok())
                .ok_or(libc::EIO)?;
            s.next_data = s.next_data.max(value + 1);
        }
        for n in s.catalog.nodes.values() {
            if n.kind == "file" && io(fs::metadata(s.root.join(&n.data)))?.len() != n.size {
                return Err(libc::EIO);
            }
        }
        Self::check_xattrs(&s.catalog)?;
        s.persist(&Self::snapshot(&s.catalog)?)?;
        Ok(s)
    }
    fn sync_dir(&self, path: &Path) -> Result<()> {
        io(File::open(path).and_then(|f| f.sync_all()))
    }
    fn snapshot(next: &Catalog) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(next).map_err(|_| libc::EIO)?;
        if bytes.len() > MAX_FRAME {
            return Err(libc::ENOSPC);
        }
        Ok(bytes)
    }
    fn persist(&self, bytes: &[u8]) -> Result<()> {
        let tmp = self.root.join("catalog.pending");
        let mut f = io(File::create(&tmp))?;
        io(f.write_all(bytes))?;
        io(f.sync_all())?;
        io(fs::rename(&tmp, self.root.join("catalog.json")))?;
        self.sync_dir(&self.root)
    }
    fn commit(&mut self, mut next: Catalog, callback: &str, operation: Option<&str>) -> Result<()> {
        if self.fail_commit.as_deref() == Some(callback) {
            self.fail_commit = None;
            return Err(libc::EIO);
        }
        next.event(callback, operation)?;
        // A known capacity rejection occurs before IO and leaves admission open.
        let bytes = Self::snapshot(&next)?;
        if let Err(e) = self.persist(&bytes) {
            // A directory fsync can fail after rename. Do not continue from an
            // uncertain in-memory snapshot; reopen the durable state explicitly.
            self.poisoned = true;
            return Err(e);
        }
        self.catalog = next;
        Ok(())
    }
    fn check_xattrs(catalog: &Catalog) -> Result<()> {
        let mut total = 0;
        for node in catalog.nodes.values() {
            if node.xattrs.len() > MAX_XATTRS {
                return Err(libc::ENOSPC);
            }
            for (key, value) in &node.xattrs {
                xattr_name(key)?;
                if value.len() > MAX_CHUNK {
                    return Err(libc::E2BIG);
                }
                total += key.len() + 1 + value.len();
                if total > MAX_XATTR_BYTES {
                    return Err(libc::ENOSPC);
                }
            }
        }
        Ok(())
    }
    fn set_xattr(&mut self, q: &Value) -> Result<Value> {
        let id = number(q, "id")?;
        let key = string(q, "name")?;
        xattr_name(key)?;
        let policy = number(q, "policy")?;
        if policy > 3 {
            return Err(libc::EINVAL);
        }
        let mut node = self.catalog.node(id)?.clone();
        let exists = node.xattrs.contains_key(key);
        if policy == 1 && exists {
            return Err(libc::EEXIST);
        }
        if (policy == 2 || policy == 3) && !exists {
            return Err(libc::ENOATTR);
        }
        if policy == 3 {
            node.xattrs.remove(key);
        } else {
            let bytes = q["bytes"].as_array().ok_or(libc::EINVAL)?;
            if bytes.len() > MAX_CHUNK {
                return Err(libc::E2BIG);
            }
            let value = serde_json::from_value(q["bytes"].clone()).map_err(|_| libc::EINVAL)?;
            node.xattrs.insert(key.to_owned(), value);
        }
        // Xattrs belong to the inode, including unlinked/open inodes. They do
        // not rewrite data, increment its content version, or apply an intent.
        let mut next = self.catalog.clone();
        next.nodes.insert(id, node);
        Self::check_xattrs(&next)?;
        self.commit(next, "SetXattr", None)?;
        Ok(json!({}))
    }
    fn capacity(&self, extra: u64) -> Result<()> {
        let mut total = extra;
        let mut count = 0;
        for sub in ["objects", "versions"] {
            for entry in io(fs::read_dir(self.root.join(sub)))? {
                let meta = io(io(entry)?.metadata())?;
                total += meta.len();
                count += 1;
            }
        }
        if total > 64 * 1024 * 1024 || count >= 1024 {
            Err(libc::ENOSPC)
        } else {
            Ok(())
        }
    }
    fn bytes(v: &Value) -> Result<Vec<u8>> {
        let bytes: Vec<u8> =
            serde_json::from_value(v["bytes"].clone()).map_err(|_| libc::EINVAL)?;
        if bytes.len() > MAX_CHUNK {
            return Err(libc::EFBIG);
        }
        Ok(bytes)
    }
    fn stage(&self, bytes: &[u8]) -> Result<String> {
        let hash = blake3::hash(bytes).to_hex().to_string();
        let p = self.root.join("objects").join(&hash);
        if p.exists() {
            if io(fs::read(&p))? != bytes {
                return Err(libc::EIO);
            }
        } else {
            self.capacity(bytes.len() as u64)?;
            let temporary = self.root.join("objects/stage.pending");
            let mut f = io(File::create(&temporary))?;
            io(f.write_all(bytes))?;
            io(f.sync_all())?;
            io(fs::hard_link(&temporary, &p))?;
            io(fs::remove_file(&temporary))?;
            self.sync_dir(&self.root.join("objects"))?;
        }
        Ok(hash)
    }
    fn edit_data(
        &mut self,
        node: &Node,
        offset: u64,
        bytes: &[u8],
        size: Option<u64>,
    ) -> Result<(String, u64)> {
        let end = offset.checked_add(bytes.len() as u64).ok_or(libc::EFBIG)?;
        let length = size.unwrap_or(node.size.max(end));
        if length > MAX_FILE || end > MAX_FILE {
            return Err(libc::EFBIG);
        }
        self.capacity(length)?;
        let relative = format!("versions/{}.data", self.next_data);
        self.next_data += 1;
        let path = self.root.join(&relative);
        let mut dest = io(OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path))?;
        if !node.data.is_empty() {
            // Disk-to-disk bounded streaming; no per-write whole-file Vec/hash.
            let mut source = io(File::open(self.root.join(&node.data)))?;
            io(std::io::copy(&mut source, &mut dest))?;
        }
        io(dest.set_len(length))?;
        if !bytes.is_empty() {
            io(dest.write_all_at(bytes, offset))?;
        }
        io(dest.sync_all())?;
        self.sync_dir(&self.root.join("versions"))?;
        Ok((relative, length))
    }
    fn read(&self, id: u64, offset: u64, length: u64) -> Result<Value> {
        if length > MAX_CHUNK as u64 {
            return Err(libc::EFBIG);
        }
        let n = self.catalog.node(id)?;
        if n.kind != "file" {
            return Err(libc::EISDIR);
        }
        let length = length.min(n.size.saturating_sub(offset)) as usize;
        let f = io(File::open(self.root.join(&n.data)))?;
        let mut bytes = vec![0; length];
        if length > 0 {
            io(f.read_exact_at(&mut bytes, offset))?;
        }
        Ok(json!({"bytes":bytes,"attributes":self.catalog.attr(id)?}))
    }
    fn prepare(&mut self, q: &Value) -> Result<Value> {
        let p: Plan = serde_json::from_value(q["plan"].clone()).map_err(|_| libc::EINVAL)?;
        if !hex(&p.id, 32) || name(&p.name)? != p.name || p.name.starts_with(".p04-") {
            return Err(libc::EINVAL);
        }
        self.catalog.dir(p.parent)?;
        if let Some(old) = self.catalog.intents.get(&p.id) {
            if old.plan != p {
                return Err(libc::EINVAL);
            }
            return Ok(json!(old));
        }
        if self.catalog.intents.len() >= MAX_INTENTS {
            return Err(libc::ENOSPC);
        }
        if self.catalog.intents.values().any(|i| {
            i.state != "applied"
                && (i.plan.parent == p.parent && i.plan.name == p.name
                    || p.expected_id.is_some() && i.plan.expected_id == p.expected_id)
        }) {
            return Err(libc::EBUSY);
        }
        match p.kind.as_str() {
            "upsert" => {
                if !hex(&p.hash, 64) || p.size > MAX_CHUNK as u64 {
                    return Err(libc::EINVAL);
                }
                let bytes = io(fs::read(self.root.join("objects").join(&p.hash)))?;
                if bytes.len() as u64 != p.size || blake3::hash(&bytes).to_hex().as_str() != p.hash
                {
                    return Err(libc::EIO);
                }
                self.catalog
                    .check_expected(&p, self.catalog.entry(p.parent, &p.name).map(|e| e.node))?;
            }
            "rename" | "remove" => {
                self.catalog.dir(p.source_parent)?;
                if name(&p.source_name)? != p.source_name {
                    return Err(libc::EINVAL);
                }
                self.catalog.check_expected(
                    &p,
                    self.catalog
                        .entry(p.source_parent, &p.source_name)
                        .map(|e| e.node),
                )?;
                if p.expected_id.is_none() {
                    return Err(libc::EINVAL);
                }
                if p.kind == "rename" && self.catalog.entry(p.parent, &p.name).is_some() {
                    return Err(libc::EEXIST);
                }
            }
            _ => return Err(libc::EINVAL),
        }
        let id = p.id.clone();
        let mut next = self.catalog.clone();
        next.intents.insert(
            id.clone(),
            Intent {
                plan: p,
                state: "prepared".into(),
                materialized_id: None,
            },
        );
        self.commit(next, "Prepare", Some(&id))?;
        Ok(json!(self.catalog.intents[&id]))
    }
    fn create(&mut self, q: &Value) -> Result<Value> {
        let parent = number(q, "parent")?;
        let name = name(string(q, "name")?)?;
        let kind = string(q, "kind")?;
        self.catalog.dir(parent)?;
        if self.catalog.entry(parent, &name).is_some() {
            return Err(libc::EEXIST);
        }
        if self.catalog.nodes.len() >= MAX_NODES || self.catalog.entries.len() >= MAX_NODES {
            return Err(libc::ENOSPC);
        }
        if !["file", "directory", "symlink"].contains(&kind) {
            return Err(libc::ENOTSUP);
        }
        let mut next = self.catalog.clone();
        let id = next.allocate();
        let target = q["target"].as_str().unwrap_or("").to_string();
        if target.len() > 1024 || target.contains('\0') {
            return Err(libc::EINVAL);
        }
        let mut n = Node {
            id,
            kind: kind.into(),
            data: String::new(),
            size: 0,
            version: 1,
            mode: q["mode"]
                .as_u64()
                .unwrap_or(if kind == "directory" { 0o755 } else { 0o644 })
                as u32
                & 0o7777,
            target,
            xattrs: BTreeMap::new(),
        };
        let operation = name.strip_prefix(".p04-").map(str::to_owned);
        if let Some(ref op) = operation {
            let intent = next.intents.get_mut(op).ok_or(libc::EPERM)?;
            if kind != "file" || intent.plan.parent != parent || intent.state != "prepared" {
                return Err(libc::EBUSY);
            }
            n.data = format!("objects/{}", intent.plan.hash);
            n.size = intent.plan.size;
            intent.state = "materialized".into();
            intent.materialized_id = Some(id);
        } else if kind == "file" {
            n.data = format!("objects/{}", self.stage(&[])?);
        } else if kind == "symlink" {
            n.size = n.target.len() as u64;
        }
        next.nodes.insert(id, n);
        let edge = next.allocate();
        next.entries.push(Entry {
            edge,
            parent,
            name: name.clone(),
            node: id,
        });
        self.commit(next, "Create", operation.as_deref())?;
        Ok(json!({"name":name,"attributes":self.catalog.attr(id)?}))
    }
    fn rename(&mut self, q: &Value) -> Result<Value> {
        let id = number(q, "id")?;
        let from = number(q, "parent")?;
        let old = name(string(q, "name")?)?;
        let to = number(q, "destination_parent")?;
        let new = name(string(q, "destination_name")?)?;
        self.catalog.dir(to)?;
        if self.catalog.entry(from, &old).map(|e| e.node) != Some(id) {
            return Err(libc::ENOENT);
        }
        if from == to && old == new {
            return Ok(json!({"name":new}));
        }
        let over = self.catalog.entry(to, &new).map(|e| e.node);
        if q.get("over").and_then(Value::as_u64) != over {
            return Err(libc::EBUSY);
        }
        let n = self.catalog.node(id)?;
        let mut operation = old.strip_prefix(".p04-").map(str::to_owned);
        if operation.is_none() {
            operation = self
                .catalog
                .intents
                .values()
                .find(|i| {
                    i.state == "prepared"
                        && i.plan.kind == "rename"
                        && i.plan.source_parent == from
                        && i.plan.source_name == old
                        && i.plan.parent == to
                        && i.plan.name == new
                })
                .map(|i| i.plan.id.clone());
        }
        if let Some(op) = &operation {
            let i = self.catalog.intents.get(op).ok_or(libc::EPERM)?;
            let p = &i.plan;
            if p.parent != to || p.name != new {
                return Err(libc::EBUSY);
            }
            if p.kind == "upsert" {
                if i.state != "materialized"
                    || i.materialized_id != Some(id)
                    || n.data != format!("objects/{}", p.hash)
                    || n.size != p.size
                {
                    return Err(libc::EBUSY);
                }
                self.catalog.check_expected(p, over)?;
            } else {
                // prepare(rename) requires an absent target. Revalidate that
                // condition here, including a new hard link to the source inode.
                // This restriction applies only to an intent-backed rename.
                if over.is_some() {
                    return Err(libc::EBUSY);
                }
                self.catalog.check_expected(p, Some(id))?;
            }
        }
        if over == Some(id) {
            return Ok(json!({"name":new}));
        }
        if n.kind == "directory" {
            let mut cursor = to;
            for _ in 0..MAX_NODES {
                if cursor == id {
                    return Err(libc::EINVAL);
                }
                if cursor == ROOT {
                    break;
                }
                cursor = self.catalog.parent(cursor);
            }
        }
        if let Some(other) = over {
            let d = self.catalog.node(other)?;
            if (d.kind == "directory") != (n.kind == "directory") {
                return Err(libc::EINVAL);
            }
            if self.catalog.entries.iter().any(|e| e.parent == other) {
                return Err(libc::ENOTEMPTY);
            }
        }
        let mut next = self.catalog.clone();
        next.entries.retain(|e| !(e.parent == to && e.name == new));
        let e = next
            .entries
            .iter_mut()
            .find(|e| e.parent == from && e.name == old)
            .ok_or(libc::ENOENT)?;
        e.parent = to;
        e.name = new.clone();
        if let Some(op) = &operation {
            next.intents.get_mut(op).ok_or(libc::EIO)?.state = "applied".into();
        }
        self.commit(next, "Rename", operation.as_deref())?;
        Ok(json!({"name":new}))
    }
    fn remove(&mut self, q: &Value) -> Result<Value> {
        let id = number(q, "id")?;
        let parent = number(q, "parent")?;
        let name = name(string(q, "name")?)?;
        if self.catalog.entry(parent, &name).map(|e| e.node) != Some(id) {
            return Err(libc::ENOENT);
        }
        if self.catalog.entries.iter().any(|e| e.parent == id) {
            return Err(libc::ENOTEMPTY);
        }
        let operation = self
            .catalog
            .intents
            .values()
            .find(|i| {
                i.state == "prepared"
                    && i.plan.kind == "remove"
                    && i.plan.source_parent == parent
                    && i.plan.source_name == name
            })
            .map(|i| i.plan.id.clone());
        if let Some(op) = &operation {
            self.catalog
                .check_expected(&self.catalog.intents[op].plan, Some(id))?;
        }
        let mut next = self.catalog.clone();
        next.entries
            .retain(|e| !(e.parent == parent && e.name == name));
        if let Some(op) = &operation {
            next.intents.get_mut(op).ok_or(libc::EIO)?.state = "applied".into();
        }
        // Unlinked and overwritten nodes stay readable until the owned run is
        // cleaned. Reclaim is not a production GC implementation.
        self.commit(next, "Remove", operation.as_deref())?;
        Ok(json!({}))
    }
    pub fn call(&mut self, q: &Value) -> Result<Value> {
        let op = string(q, "op")?;
        *self.counts.entry(op.to_owned()).or_default() += 1;
        if self.poisoned && op != "status" {
            return Err(libc::EIO);
        }
        match op {
            "hello" => Ok(json!({"run":self.catalog.run,"format":FORMAT,"maximum_file":MAX_FILE})),
            "status" => {
                Ok(json!({"catalog":self.catalog,"counts":self.counts,"poisoned":self.poisoned}))
            }
            "stage" => {
                let bytes = Self::bytes(q)?;
                Ok(json!({"hash":self.stage(&bytes)?,"size":bytes.len()}))
            }
            "prepare" => self.prepare(q),
            "fail_commit" => {
                let callback = string(q, "callback")?;
                if callback != "Rename" && callback != "SetXattr" {
                    return Err(libc::EINVAL);
                }
                self.fail_commit = Some(callback.into());
                Ok(json!({}))
            }
            "get" => self.catalog.attr(number(q, "id")?),
            "get_xattr" => {
                let key = string(q, "name")?;
                xattr_name(key)?;
                let node = self.catalog.node(number(q, "id")?)?;
                Ok(json!({"bytes":node.xattrs.get(key).ok_or(libc::ENOATTR)?}))
            }
            "list_xattrs" => {
                let node = self.catalog.node(number(q, "id")?)?;
                Ok(json!({"names":node.xattrs.keys().collect::<Vec<_>>()}))
            }
            "set_xattr" => self.set_xattr(q),
            "lookup" => {
                let parent = number(q, "parent")?;
                self.catalog.dir(parent)?;
                let requested = string(q, "name")?;
                let id = match requested {
                    "." => parent,
                    ".." => self.catalog.parent(parent),
                    _ => {
                        self.catalog
                            .entry(parent, &name(requested)?)
                            .ok_or(libc::ENOENT)?
                            .node
                    }
                };
                Ok(
                    json!({"name":requested.nfc().collect::<String>(),"attributes":self.catalog.attr(id)?}),
                )
            }
            "enumerate" => {
                let parent = number(q, "parent")?;
                self.catalog.dir(parent)?;
                let cookie = number(q, "cookie")?;
                let verifier = number(q, "verifier")?;
                if cookie != 0 && verifier != 0 && verifier != self.catalog.revision {
                    return Err(libc::ESTALE);
                }
                let mut rows = vec![
                    (1, ".".to_string(), parent),
                    (2, "..".to_string(), self.catalog.parent(parent)),
                ];
                rows.extend(
                    self.catalog
                        .entries
                        .iter()
                        .filter(|e| e.parent == parent)
                        .map(|e| (e.edge, e.name.clone(), e.node)),
                );
                rows.sort_by_key(|r| r.0);
                let entries: Result<Vec<Value>> = rows
                    .into_iter()
                    .filter(|r| r.0 > cookie)
                    .take(32)
                    .map(|(edge, name, id)| {
                        Ok(json!({"cookie":edge,"name":name,"attributes":self.catalog.attr(id)?}))
                    })
                    .collect();
                Ok(json!({"entries":entries?,"verifier":self.catalog.revision}))
            }
            "create" => self.create(q),
            "rename" => self.rename(q),
            "remove" => self.remove(q),
            "link" => {
                let id = number(q, "id")?;
                if self.catalog.node(id)?.kind != "file" {
                    return Err(libc::EPERM);
                }
                let parent = number(q, "parent")?;
                self.catalog.dir(parent)?;
                let name = name(string(q, "name")?)?;
                if name.starts_with(".p04-") {
                    return Err(libc::EPERM);
                }
                if self.catalog.entry(parent, &name).is_some() {
                    return Err(libc::EEXIST);
                }
                if self.catalog.entries.len() >= MAX_NODES {
                    return Err(libc::ENOSPC);
                }
                let mut next = self.catalog.clone();
                let edge = next.allocate();
                next.entries.push(Entry {
                    edge,
                    parent,
                    name: name.clone(),
                    node: id,
                });
                self.commit(next, "Link", None)?;
                Ok(json!({"name":name,"attributes":self.catalog.attr(id)?}))
            }
            "readlink" => {
                let n = self.catalog.node(number(q, "id")?)?;
                if n.kind != "symlink" {
                    return Err(libc::EINVAL);
                }
                Ok(json!({"target":n.target}))
            }
            "read" => self.read(number(q, "id")?, number(q, "offset")?, number(q, "length")?),
            "write" | "setattr" => {
                let id = number(q, "id")?;
                let mut n = self.catalog.node(id)?.clone();
                let bytes = if op == "write" {
                    Self::bytes(q)?
                } else {
                    vec![]
                };
                let size = if op == "setattr" {
                    q["size"].as_u64()
                } else {
                    None
                };
                if op == "write" && bytes.is_empty() {
                    return Ok(json!({"count":0,"attributes":self.catalog.attr(id)?}));
                }
                if op == "write" || size.is_some_and(|s| s != n.size) {
                    if n.kind != "file" {
                        return Err(libc::EISDIR);
                    }
                    let offset = if op == "write" {
                        number(q, "offset")?
                    } else {
                        0
                    };
                    (n.data, n.size) = self.edit_data(&n, offset, &bytes, size)?;
                    n.version += 1;
                }
                if let Some(mode) = q["mode"].as_u64() {
                    n.mode = mode as u32 & 0o7777;
                }
                let mut next = self.catalog.clone();
                next.nodes.insert(id, n);
                self.commit(
                    next,
                    if op == "write" {
                        "Write"
                    } else {
                        "SetAttributes"
                    },
                    None,
                )?;
                Ok(json!({"count":bytes.len(),"attributes":self.catalog.attr(id)?}))
            }
            "sync" => {
                self.commit(self.catalog.clone(), "Synchronize", None)?;
                Ok(json!({}))
            }
            "mount" | "open" | "close" | "reclaim" => Ok(json!({})),
            _ => Err(libc::ENOTSUP),
        }
    }
}

use unicode_normalization::UnicodeNormalization;
