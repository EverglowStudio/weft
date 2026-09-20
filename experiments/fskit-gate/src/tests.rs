//! Direct store contract checks; these are not mounted FSKit acceptance.
use crate::{
    model::{MAX_CHUNK, MAX_XATTRS, ROOT},
    store::Store,
};
use serde_json::{Value, json};
use std::{
    fs,
    io::ErrorKind,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Fixture {
    root: PathBuf,
    store: Store,
}
impl Fixture {
    fn new() -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".artifacts/store-checks");
        fs::create_dir_all(&parent).unwrap();
        let pid = std::process::id();
        let (root, id) = loop {
            // The counter separates parallel tests; mkdir reserves ownership even
            // when a reused PID encounters a directory left by an earlier run.
            let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let id = format!("{pid:016x}{sequence:016x}");
            let root = parent.join(format!("{pid}-{id}"));
            match fs::create_dir(&root) {
                Ok(()) => break (root, id),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("Cannot create store fixture {}: {error}", root.display()),
            }
        };
        fs::write(root.join("owner"), "weft-p04-store-check").unwrap();
        let store = Store::open(root.clone(), id).unwrap();
        Self { root, store }
    }
    fn create(&mut self, name: &str, bytes: &[u8]) -> u64 {
        let response = self
            .store
            .call(&json!({"op":"create","parent":ROOT,"name":name,"kind":"file"}))
            .unwrap();
        let id = response["attributes"]["id"].as_u64().unwrap();
        self.store
            .call(&json!({"op":"write","id":id,"offset":0,"bytes":bytes}))
            .unwrap();
        id
    }
    fn prepare_rename(&mut self, id: u64) {
        let plan = json!({"id":"11111111111111111111111111111111","kind":"rename","parent":ROOT,
            "name":"target","source_parent":ROOT,"source_name":"source","expected_id":id,
            "expected_version":self.store.catalog.node(id).unwrap().version,"hash":"","size":0});
        self.store
            .call(&json!({"op":"prepare","plan":plan}))
            .unwrap();
    }
    fn rename(&mut self, id: u64, from: &str, over: u64) -> crate::model::Result<Value> {
        self.store
            .call(&json!({"op":"rename","id":id,"parent":ROOT,"name":from,
            "destination_parent":ROOT,"destination_name":"target","over":over}))
    }
    fn set_xattr(
        &mut self,
        id: u64,
        name: &str,
        policy: u64,
        bytes: Option<&[u8]>,
    ) -> crate::model::Result<Value> {
        let mut q = json!({"op":"set_xattr","id":id,"name":name,"policy":policy});
        if let Some(bytes) = bytes {
            q["bytes"] = json!(bytes);
        }
        self.store.call(&q)
    }
    fn xattr(&mut self, id: u64, name: &str) -> crate::model::Result<Value> {
        self.store
            .call(&json!({"op":"get_xattr","id":id,"name":name}))
            .map(|value| value["bytes"].clone())
    }
    fn reopen(&mut self) {
        self.store = Store::open(self.root.clone(), self.store.catalog.run.clone()).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if !self.root.is_symlink()
            && fs::read_to_string(self.root.join("owner")).ok().as_deref()
                == Some("weft-p04-store-check")
        {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

#[test]
fn p1_prepared_rename_preserves_a_new_local_target_and_app_replace_still_works() {
    let mut f = Fixture::new();
    let source = f.create("source", b"source content");
    f.prepare_rename(source);
    let target = f.create("target", b"new local content");
    let before = serde_json::to_value(&f.store.catalog).unwrap();
    assert_eq!(f.rename(source, "source", target), Err(libc::EBUSY));
    assert_eq!(serde_json::to_value(&f.store.catalog).unwrap(), before);
    assert_eq!(f.store.catalog.entry(ROOT, "source").unwrap().node, source);
    assert_eq!(f.store.catalog.entry(ROOT, "target").unwrap().node, target);
    assert_eq!(
        f.store.catalog.intents["11111111111111111111111111111111"].state,
        "prepared"
    );

    // No matching intent: an ordinary editor's temporary save still replaces.
    let application = f.create("editor.tmp", b"ordinary save");
    f.rename(application, "editor.tmp", target).unwrap();
    assert_eq!(
        f.store.catalog.entry(ROOT, "target").unwrap().node,
        application
    );
    assert_eq!(
        f.store
            .call(&json!({"op":"read","id":target,"offset":0,"length":64}))
            .unwrap()["bytes"],
        json!(b"new local content".to_vec())
    );
}

#[test]
fn p1_prepared_rename_rechecks_a_new_hard_link_before_same_inode_noop() {
    let mut f = Fixture::new();
    let source = f.create("source", b"shared");
    f.prepare_rename(source);
    f.store
        .call(&json!({"op":"link","id":source,"parent":ROOT,"name":"target"}))
        .unwrap();
    let before = serde_json::to_value(&f.store.catalog).unwrap();
    assert_eq!(f.rename(source, "source", source), Err(libc::EBUSY));
    assert_eq!(serde_json::to_value(&f.store.catalog).unwrap(), before);
}

#[test]
fn xattr_policies_distinguish_missing_empty_binary_and_exact_keys() {
    let mut f = Fixture::new();
    let id = f.create("source", b"body");
    let before = f.store.catalog.node(id).unwrap().clone();
    assert_eq!(f.xattr(id, "user.test"), Err(libc::ENOATTR));
    assert_eq!(
        f.set_xattr(id, "user.test", 2, Some(b"x")),
        Err(libc::ENOATTR)
    );
    assert_eq!(f.set_xattr(id, "user.test", 3, None), Err(libc::ENOATTR));
    assert_eq!(f.set_xattr(id, "user.test", 0, None), Err(libc::EINVAL));
    assert_eq!(
        f.set_xattr(id, "user.test", 4, Some(b"x")),
        Err(libc::EINVAL)
    );
    f.set_xattr(id, "user.test", 1, Some(b"")).unwrap();
    assert_eq!(f.xattr(id, "user.test").unwrap(), json!([]));
    assert_eq!(
        f.set_xattr(id, "user.test", 1, Some(b"x")),
        Err(libc::EEXIST)
    );
    f.set_xattr(id, "user.test", 2, Some(&[0, 255, 128, 0]))
        .unwrap();
    assert_eq!(f.xattr(id, "user.test").unwrap(), json!([0, 255, 128, 0]));
    assert_eq!(
        f.store.call(&json!({"op":"list_xattrs","id":id})).unwrap()["names"],
        json!(["user.test"])
    );
    f.set_xattr(id, "user.test", 3, None).unwrap();
    assert_eq!(f.xattr(id, "user.test"), Err(libc::ENOATTR));
    assert_eq!(
        f.store.call(&json!({"op":"list_xattrs","id":id})).unwrap()["names"],
        json!([])
    );
    assert_eq!(f.set_xattr(id, "", 0, Some(b"x")), Err(libc::EINVAL));
    assert_eq!(
        f.set_xattr(id, "user.\0bad", 0, Some(b"x")),
        Err(libc::EINVAL)
    );
    assert_eq!(
        f.set_xattr(id, &"x".repeat(128), 0, Some(b"x")),
        Err(libc::ENAMETOOLONG)
    );
    f.set_xattr(id, "user.caf\u{e9}", 0, Some(b"nfc")).unwrap();
    f.set_xattr(id, "user.cafe\u{301}", 0, Some(b"nfd"))
        .unwrap();
    assert_eq!(f.xattr(id, "user.caf\u{e9}").unwrap(), json!(b"nfc"));
    assert_eq!(f.xattr(id, "user.cafe\u{301}").unwrap(), json!(b"nfd"));
    let after = f.store.catalog.node(id).unwrap();
    assert_eq!(
        (after.version, after.size, &after.data),
        (before.version, before.size, &before.data)
    );
    assert_eq!(fs::read(f.root.join(&after.data)).unwrap(), b"body");
}

#[test]
fn xattr_metadata_preserves_intents_inode_identity_and_reopen() {
    let mut f = Fixture::new();
    let source = f.create("source", b"old body");
    f.prepare_rename(source);
    let version = f.store.catalog.node(source).unwrap().version;
    f.set_xattr(source, "user.saved", 0, Some(b"old metadata"))
        .unwrap();
    assert_eq!(f.store.catalog.node(source).unwrap().version, version);
    f.store
        .call(
            &json!({"op":"rename","id":source,"parent":ROOT,"name":"source",
        "destination_parent":ROOT,"destination_name":"target"}),
        )
        .unwrap();
    assert_eq!(
        f.store.catalog.intents["11111111111111111111111111111111"].state,
        "applied"
    );
    f.store
        .call(&json!({"op":"link","id":source,"parent":ROOT,"name":"alias"}))
        .unwrap();
    let alias = f.store.catalog.entry(ROOT, "alias").unwrap().node;
    f.set_xattr(alias, "user.saved", 2, Some(b"shared metadata"))
        .unwrap();
    assert_eq!(
        f.xattr(source, "user.saved").unwrap(),
        json!(b"shared metadata")
    );
    let replacement = f.create("editor.tmp", b"new body");
    f.set_xattr(replacement, "user.saved", 0, Some(b"new metadata"))
        .unwrap();
    f.rename(replacement, "editor.tmp", source).unwrap();
    assert_eq!(
        f.store.catalog.entry(ROOT, "target").unwrap().node,
        replacement
    );
    assert_eq!(f.store.catalog.entry(ROOT, "alias").unwrap().node, source);
    f.store
        .call(&json!({"op":"remove","id":source,"parent":ROOT,"name":"alias"}))
        .unwrap();
    f.reopen();
    // The old open inode survives replacement/unlink independently of its name.
    assert_eq!(
        f.xattr(source, "user.saved").unwrap(),
        json!(b"shared metadata")
    );
    assert_eq!(
        f.xattr(replacement, "user.saved").unwrap(),
        json!(b"new metadata")
    );
    assert_eq!(f.store.catalog.attr(source).unwrap()["links"], json!(0));
    assert!(
        f.store
            .catalog
            .entries
            .iter()
            .all(|e| !e.name.starts_with("._"))
    );
}

#[test]
fn xattr_limits_reject_atomically_and_keep_mutation_admission_open() {
    let mut f = Fixture::new();
    let id = f.create("source", b"body");
    for index in 0..MAX_XATTRS {
        f.set_xattr(id, &format!("user.{index}"), 1, Some(b""))
            .unwrap();
    }
    let before = fs::read(f.root.join("catalog.json")).unwrap();
    assert_eq!(
        f.set_xattr(id, "user.extra", 1, Some(b"")),
        Err(libc::ENOSPC)
    );
    assert_eq!(fs::read(f.root.join("catalog.json")).unwrap(), before);
    f.set_xattr(id, "user.0", 2, Some(b"replacement at the name limit"))
        .unwrap();
    f.set_xattr(id, "user.1", 3, None).unwrap();
    f.set_xattr(id, "user.extra", 1, Some(b"")).unwrap();

    let bulk = f.create("bulk", b"");
    let value = vec![255; MAX_CHUNK];
    for index in 0..7 {
        f.set_xattr(bulk, &format!("user.bulk-{index}"), 1, Some(&value))
            .unwrap();
    }
    assert_eq!(f.xattr(bulk, "user.bulk-0").unwrap(), json!(value));
    let before = serde_json::to_value(&f.store.catalog).unwrap();
    let disk = fs::read(f.root.join("catalog.json")).unwrap();
    assert_eq!(
        f.set_xattr(bulk, "user.over", 0, Some(&vec![0; MAX_CHUNK + 1])),
        Err(libc::E2BIG)
    );
    assert_eq!(
        f.set_xattr(bulk, "user.over", 0, Some(&value)),
        Err(libc::ENOSPC)
    );
    assert_eq!(serde_json::to_value(&f.store.catalog).unwrap(), before);
    assert_eq!(fs::read(f.root.join("catalog.json")).unwrap(), disk);
    assert_eq!(
        f.store.call(&json!({"op":"status"})).unwrap()["poisoned"],
        false
    );
    f.set_xattr(bulk, "user.bulk-0", 3, None).unwrap();
    f.set_xattr(bulk, "user.over", 0, Some(&value)).unwrap();
    f.reopen();
    assert_eq!(f.xattr(bulk, "user.over").unwrap(), json!(value));
}

#[test]
fn xattr_failed_commit_has_no_false_success_and_retry_is_durable() {
    let mut f = Fixture::new();
    let id = f.create("source", b"body");
    f.set_xattr(id, "user.saved", 0, Some(b"before")).unwrap();
    let before = serde_json::to_value(&f.store.catalog).unwrap();
    let disk = fs::read(f.root.join("catalog.json")).unwrap();
    f.store
        .call(&json!({"op":"fail_commit","callback":"SetXattr"}))
        .unwrap();
    assert_eq!(
        f.set_xattr(id, "user.saved", 2, Some(b"after")),
        Err(libc::EIO)
    );
    assert_eq!(serde_json::to_value(&f.store.catalog).unwrap(), before);
    assert_eq!(fs::read(f.root.join("catalog.json")).unwrap(), disk);
    assert_eq!(f.xattr(id, "user.saved").unwrap(), json!(b"before"));
    f.set_xattr(id, "user.saved", 2, Some(b"after")).unwrap();
    f.reopen();
    assert_eq!(f.xattr(id, "user.saved").unwrap(), json!(b"after"));
}
