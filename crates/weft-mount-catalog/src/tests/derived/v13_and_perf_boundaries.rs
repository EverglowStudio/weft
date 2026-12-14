//! V13 canonical derived identity key encoding, multi-batch abort recovery, and
//! multi-generation hardlink reachability tests.
use super::*;
use crate::{
    MAX_DERIVED_KEY_BYTES, NativeDirectoryAccess, NativePageRequest,
    derived::{MAX_KEY_RECORD_BYTES, encode_directory_identity_key, shared},
    entities::{derived, derived_identity, vfs_entry, vfs_link_override, vfs_subtree},
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    Statement, sea_query::Expr,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

struct PagedMapNamespace {
    directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>,
    page_calls: Arc<AtomicUsize>,
    fail_on_call: Option<usize>,
    observations: Mutex<Vec<DerivedBuildObservation>>,
}

impl PagedMapNamespace {
    fn new(directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>) -> (Self, Arc<AtomicUsize>) {
        let page_calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                directories,
                page_calls: page_calls.clone(),
                observations: Mutex::default(),
                fail_on_call: None,
            },
            page_calls,
        )
    }

    fn failing_on_call(
        directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>,
        fail_on_call: usize,
    ) -> (Self, Arc<AtomicUsize>) {
        let page_calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                directories,
                page_calls: page_calls.clone(),
                observations: Mutex::default(),
                fail_on_call: Some(fail_on_call),
            },
            page_calls,
        )
    }
}

impl DerivedNamespace for PagedMapNamespace {
    fn observe_build(&self, observation: DerivedBuildObservation) {
        self.observations.lock().unwrap().push(observation);
    }

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }

    fn page<'a>(
        &'a self,
        _binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let call = self.page_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_on_call == Some(call) {
                return Err(CatalogError::Conflict);
            }
            let entries = self
                .directories
                .get(&directory.key)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let start = if after.is_empty() {
                0
            } else {
                after.parse::<usize>().map_err(|_| CatalogError::Invalid)?
            };
            let end = (start + limit as usize).min(entries.len());
            Ok(DerivedPage {
                entries: entries[start..end].to_vec(),
                through: end.to_string(),
                has_more: end < entries.len(),
            })
        })
    }
}

fn dir_entry(name: &str, key: &[u8], mtime_ns: Option<i64>) -> DerivedEntry {
    DerivedEntry {
        identity: key.to_vec(),
        name: name.to_owned(),
        target: DerivedTarget::Directory(DerivedDirectory { key: key.to_vec() }),
        mtime_ns,
    }
}

fn file_entry_with(
    name: &str,
    identity: &[u8],
    canonical_item_id: &str,
    file: &ItemFile,
    mtime_ns: Option<i64>,
) -> DerivedEntry {
    DerivedEntry {
        identity: identity.to_vec(),
        name: name.to_owned(),
        target: DerivedTarget::File {
            canonical_item_id: canonical_item_id.to_owned(),
            file: file.clone(),
        },
        mtime_ns,
    }
}

/// Construct a valid UTF-8 raw key whose `["directory-utf8","..."]` JSON encoding
/// has exact length `target_json_len` (requires `target_json_len >= 21` and <= 98,325).
fn utf8_key_with_exact_json_len(target_json_len: usize) -> Vec<u8> {
    let framing = r#"["directory-utf8",""]"#.len();
    assert!(target_json_len >= framing);
    let body = target_json_len - framing;
    // Each NUL (`\x00`) expands to `\u0000` (6 bytes), each `'a'` takes 1 byte.
    let controls = body / 6;
    let ascii = body % 6;
    let mut raw = vec![0u8; controls];
    raw.extend(std::iter::repeat_n(b'a', ascii));
    assert!(raw.len() <= MAX_DERIVED_KEY_BYTES);
    let actual = serde_json::to_string(&("directory-utf8", std::str::from_utf8(&raw).unwrap()))
        .unwrap()
        .len();
    assert_eq!(actual, target_json_len);
    raw
}

#[test]
fn directory_identity_encoding_is_unique_canonical_and_bounded() {
    assert_eq!(MAX_KEY_RECORD_BYTES, 65_792);

    // 1. 16 KiB of control characters (`0x00..=0x1f`) would expand 6x under JSON string
    // escaping (~98 KiB), exceeding 65,792 B; it must encode deterministically as directory-hex.
    let controls_16k: Vec<u8> = (0..MAX_DERIVED_KEY_BYTES)
        .map(|i| (i % 0x20) as u8)
        .collect();
    let encoded_controls =
        encode_directory_identity_key(&controls_16k, MAX_KEY_RECORD_BYTES).unwrap();
    assert!(encoded_controls.len() <= MAX_KEY_RECORD_BYTES);
    let (tag, payload): (String, String) = serde_json::from_str(&encoded_controls).unwrap();
    assert_eq!(tag, "directory-hex");
    assert_eq!(payload.len(), MAX_DERIVED_KEY_BYTES * 2);
    assert!(
        payload
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "hex encoding must be strictly lowercase"
    );
    assert_eq!(
        encode_directory_identity_key(&controls_16k, MAX_KEY_RECORD_BYTES).unwrap(),
        encoded_controls
    );

    // 2. Exact threshold boundary: 65,792 B stays directory-utf8; 65,793 B switches to directory-hex.
    let at_budget = utf8_key_with_exact_json_len(MAX_KEY_RECORD_BYTES);
    let over_budget = utf8_key_with_exact_json_len(MAX_KEY_RECORD_BYTES + 1);
    let enc_at = encode_directory_identity_key(&at_budget, MAX_KEY_RECORD_BYTES).unwrap();
    let enc_over = encode_directory_identity_key(&over_budget, MAX_KEY_RECORD_BYTES).unwrap();
    assert_eq!(enc_at.len(), MAX_KEY_RECORD_BYTES);
    assert!(enc_over.len() <= MAX_KEY_RECORD_BYTES);
    let (tag_at, text_at): (String, String) = serde_json::from_str(&enc_at).unwrap();
    let (tag_over, hex_over): (String, String) = serde_json::from_str(&enc_over).unwrap();
    assert_eq!(tag_at, "directory-utf8");
    assert_eq!(text_at.as_bytes(), at_budget.as_slice());
    assert_eq!(tag_over, "directory-hex");
    assert_eq!(hex_over.len(), over_budget.len() * 2);
    assert_ne!(enc_at, enc_over);

    // 3. Hex-looking UTF-8 text is strictly disjoint from raw non-UTF-8 bytes with the same hex.
    for (utf8_text, raw_bytes) in [
        ("deadbeef", &[0xde, 0xad, 0xbe, 0xef][..]),
        ("00ff", &[0x00, 0xff][..]),
        ("fffe", &[0xff, 0xfe][..]),
    ] {
        let enc_utf8 =
            encode_directory_identity_key(utf8_text.as_bytes(), MAX_KEY_RECORD_BYTES).unwrap();
        let enc_raw = encode_directory_identity_key(raw_bytes, MAX_KEY_RECORD_BYTES).unwrap();
        assert_eq!(enc_utf8, format!(r#"["directory-utf8","{utf8_text}"]"#));
        assert_eq!(enc_raw, format!(r#"["directory-hex","{utf8_text}"]"#));
        assert_ne!(enc_utf8, enc_raw);
        assert_ne!(
            blake3::hash(enc_utf8.as_bytes()),
            blake3::hash(enc_raw.as_bytes())
        );
    }

    // 4. Even hex enforces an explicit raw-byte budget when record capacity is exceeded.
    let tight_budget = 24; // `["directory-hex",""]` (20) + 4 hex chars = max 2 raw bytes.
    assert!(encode_directory_identity_key(&[0xff, 0xfe], tight_budget).is_ok());
    assert!(matches!(
        encode_directory_identity_key(&[0xff, 0xfe, 0xfd], tight_budget),
        Err(CatalogError::Capacity)
    ));
}

#[tokio::test]
async fn derived_directory_identities_handle_controls_boundaries_reopen_and_hash_collisions() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let key_controls_16k: Vec<u8> = (0..MAX_DERIVED_KEY_BYTES)
        .map(|i| (i % 0x20) as u8)
        .collect();
    let key_all_nul_16k = vec![0u8; MAX_DERIVED_KEY_BYTES];
    let key_at_budget = utf8_key_with_exact_json_len(MAX_KEY_RECORD_BYTES);
    let key_over_budget = utf8_key_with_exact_json_len(MAX_KEY_RECORD_BYTES + 1);
    let key_hex_text_deadbeef = b"deadbeef".to_vec();
    let key_raw_deadbeef = vec![0xde, 0xad, 0xbe, 0xef];
    let key_hex_text_00ff = b"00ff".to_vec();
    let key_raw_00ff = vec![0x00, 0xff];

    let specs: Vec<(&str, Vec<u8>, &str)> = vec![
        ("controls-16k", key_controls_16k.clone(), "directory-hex"),
        ("all-nul-16k", key_all_nul_16k.clone(), "directory-hex"),
        ("at-budget", key_at_budget.clone(), "directory-utf8"),
        ("over-budget", key_over_budget.clone(), "directory-hex"),
        (
            "text-deadbeef",
            key_hex_text_deadbeef.clone(),
            "directory-utf8",
        ),
        ("raw-deadbeef", key_raw_deadbeef.clone(), "directory-hex"),
        ("text-00ff", key_hex_text_00ff.clone(), "directory-utf8"),
        ("raw-00ff", key_raw_00ff.clone(), "directory-hex"),
    ];

    let old_id = f.items["old"].clone();
    let new_id = f.items["new"].clone();
    let old_file = f.old.clone();
    let new_file = f.new.clone();

    let build_dirs = |extra_file: bool| {
        let mut dirs = BTreeMap::new();
        let mut root_entries = Vec::new();
        for (name, key, _) in &specs {
            root_entries.push(dir_entry(name, key, Some(1_700_000_000_000_000_000)));
            let mut children = vec![file_entry_with(
                "item.bin",
                format!("{name}:item.bin").as_bytes(),
                &old_id,
                &old_file,
                Some(1_700_000_000_000_000_001),
            )];
            if extra_file && *name == "controls-16k" {
                children.push(file_entry_with(
                    "second.bin",
                    b"controls-16k:second.bin",
                    &new_id,
                    &new_file,
                    Some(1_700_000_000_000_000_002),
                ));
            }
            dirs.insert(key.clone(), children);
        }
        dirs.insert(request.plan.root.key.clone(), root_entries);
        dirs
    };

    let (ns1, _) = PagedMapNamespace::new(build_dirs(false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;

    let public1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let mut gen1_file_ids = BTreeMap::new();
    let mut seen_file_ids = BTreeSet::new();
    for (name, key, expected_tag) in &specs {
        let entry = f
            .catalog
            .lookup(&mount, public1.occurrence_id, name)
            .await
            .unwrap();
        assert!(
            seen_file_ids.insert(entry.file_id),
            "every distinct directory key must get a unique FileId ({name})"
        );
        gen1_file_ids.insert((*name).to_owned(), entry.file_id);

        let expected_encoded = encode_directory_identity_key(key, MAX_KEY_RECORD_BYTES).unwrap();
        let expected_hash = blake3::hash(expected_encoded.as_bytes())
            .to_hex()
            .to_string();
        let id_row = derived_identity::Entity::find_by_id((mount.clone(), expected_hash))
            .one(f.store.connection())
            .await
            .unwrap()
            .expect("persisted derived_identity row");
        assert_eq!(id_row.file_id, entry.file_id.0 as i64);
        assert_eq!(id_row.key, expected_encoded);
        let (tag, _): (String, String) = serde_json::from_str(&id_row.key).unwrap();
        assert_eq!(&tag, expected_tag, "{name}");
    }

    // Close and reopen the database, then compile a second generation (full refresh)
    // and verify every directory keeps the exact same FileId across generations and reopen.
    let mut f = f.reopen().await;
    let (ns2, _) = PagedMapNamespace::new(build_dirs(true));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let (_gen2, root2) = f.prepare(&request).await;
    f.install(root2).await;

    let public2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    for (name, _, _) in &specs {
        let entry = f
            .catalog
            .lookup(&mount, public2.occurrence_id, name)
            .await
            .unwrap();
        assert_eq!(
            entry.file_id, gen1_file_ids[*name],
            "FileId for {name} must remain stable across generation + reopen"
        );
    }

    // Also verify partial CoW refresh preserves FileIds and shares clean directory-hex subtrees.
    let (ns3, _) = PagedMapNamespace::new(build_dirs(false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns3)));
    let current = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let cand3 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone(), key_controls_16k.clone()]);
    let root3 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand3.binding,
            &cand3.binding.plan,
            Some((&current.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root3).await;
    let public3 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    for (name, _, _) in &specs {
        let entry = f
            .catalog
            .lookup(&mount, public3.occurrence_id, name)
            .await
            .unwrap();
        assert_eq!(entry.file_id, gen1_file_ids[*name], "CoW {name}");
    }

    // Same-hash / different-string collision handling: corrupt one persisted `key` string
    // while keeping its `key_hash` unchanged; compilation must fail closed with Conflict
    // instead of aliasing the existing FileId to a different key.
    let target_encoded =
        encode_directory_identity_key(&key_hex_text_deadbeef, MAX_KEY_RECORD_BYTES).unwrap();
    let target_hash = blake3::hash(target_encoded.as_bytes()).to_hex().to_string();
    derived_identity::Entity::update_many()
        .col_expr(
            derived_identity::Column::Key,
            Expr::val(r#"["directory-utf8","colliding-other-key"]"#),
        )
        .filter(derived_identity::Column::MountId.eq(&mount))
        .filter(derived_identity::Column::KeyHash.eq(&target_hash))
        .exec(f.store.connection())
        .await
        .unwrap();

    let (ns4, _) = PagedMapNamespace::new(build_dirs(false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns4)));
    let cand4 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let err = f
        .catalog
        .complete_derived(&mount, &cand4.binding, &cand4.binding.plan)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::Conflict),
        "same-hash different-key must fail closed with Conflict, got {err:?}"
    );
    f.retire(&cand4.binding.generation_id).await;
    f.retire(&gen1.binding.generation_id).await;
    f.close().await;
}

#[tokio::test]
async fn multi_batch_compile_mid_batch_abort_and_reopen_keeps_catalog_consistent() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    // Seed a valid live generation G1 first.
    let mut g1_dirs = BTreeMap::new();
    g1_dirs.insert(
        request.plan.root.key.clone(),
        vec![dir_entry(
            "stable",
            b"stable",
            Some(1_700_000_000_000_000_000),
        )],
    );
    g1_dirs.insert(
        b"stable".to_vec(),
        vec![file_entry_with(
            "live.bin",
            b"stable/live.bin",
            &f.items["old"],
            &f.old,
            Some(1_700_000_000_000_000_001),
        )],
    );
    let (ns1, _) = PagedMapNamespace::new(g1_dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (_gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;
    let g1_public = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let g1_stable = f
        .catalog
        .lookup(&mount, g1_public.occurrence_id, "stable")
        .await
        .unwrap();

    // Build a wide tree with 520 sibling directories (> MAX_BATCH_PAGES = 512) so compilation
    // MUST commit batch 1 (512 pages) and enter batch 2 for the remaining directories.
    let old_id = f.items["old"].clone();
    let old_file = f.old.clone();
    let build_wide_dirs = || {
        let mut dirs = BTreeMap::new();
        let mut root_entries = Vec::with_capacity(520);
        for idx in 0..520 {
            let name = format!("dir-{idx:03}");
            let key = name.as_bytes().to_vec();
            root_entries.push(dir_entry(&name, &key, Some(1_700_000_000_000_000_000)));
            dirs.insert(
                key,
                vec![file_entry_with(
                    "f.bin",
                    format!("{name}/f.bin").as_bytes(),
                    &old_id,
                    &old_file,
                    Some(1_700_000_000_000_000_001),
                )],
            );
        }
        dirs.insert(request.plan.root.key.clone(), root_entries);
        dirs
    };

    // Abort during batch 2 via namespace error on page call 518 (batch 1 already committed).
    let (ns_abort, calls) = PagedMapNamespace::failing_on_call(build_wide_dirs(), 518);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_abort)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let g2_id = cand2.binding.generation_id.clone();
    let err = f
        .catalog
        .complete_derived(&mount, &cand2.binding, &cand2.binding.plan)
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::Conflict));
    assert_eq!(calls.load(Ordering::SeqCst), 518);

    // Confirm batch 1 ACTUALLY committed partial vfs_entry rows for G2 before batch 2 aborted.
    let g2_header = derived::Entity::find_by_id((mount.clone(), g2_id.clone()))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g2_header.phase, "preparing");
    let partial_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(g2_header.gen_seq))
        .count(f.store.connection())
        .await
        .unwrap();
    assert!(
        partial_rows > 500,
        "batch 1 must have committed >500 rows before batch 2 aborted, got {partial_rows}"
    );
    let dir000_hash = blake3::hash(
        encode_directory_identity_key(b"dir-000", MAX_KEY_RECORD_BYTES)
            .unwrap()
            .as_bytes(),
    )
    .to_hex()
    .to_string();
    let dir000_reserved_fid = derived_identity::Entity::find_by_id((mount.clone(), dir000_hash))
        .one(f.store.connection())
        .await
        .unwrap()
        .expect("dir-000 identity committed in batch 1")
        .file_id;

    // Close and reopen the SQLite database while the aborted mid-batch candidate is on disk.
    let mut f = f.reopen().await;

    // 1. Live generation G1 remains intact and readable after reopen.
    let public_after = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    assert_eq!(public_after.occurrence_id, g1_public.occurrence_id);
    let stable_after = f
        .catalog
        .lookup(&mount, public_after.occurrence_id, "stable")
        .await
        .unwrap();
    assert_eq!(stable_after.file_id, g1_stable.file_id);
    let live_file = f
        .catalog
        .lookup(&mount, stable_after.occurrence_id, "live.bin")
        .await
        .unwrap();
    assert_eq!(live_file.canonical_item_id, f.items["old"]);

    // 2. Aborted G2 is still `Preparing`, not `Ready`, and blocks starting another candidate until released.
    let gens = f.catalog.derived_generations(&mount).await.unwrap();
    let g2 = gens
        .iter()
        .find(|g| g.binding.generation_id == g2_id)
        .unwrap();
    assert_eq!(g2.phase, DerivedPhase::Preparing);
    assert!(matches!(
        f.catalog.begin_derived(&mount, &request).await,
        Err(CatalogError::Conflict)
    ));

    // 3. Releasing and pruning G2 deletes every partial batch-1 row cleanly without harming G1.
    f.retire(&g2_id).await;
    let remaining_g2_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(g2_header.gen_seq))
        .count(f.store.connection())
        .await
        .unwrap();
    assert_eq!(remaining_g2_rows, 0);
    let remaining_g2_subtrees = vfs_subtree::Entity::find()
        .filter(vfs_subtree::Column::MountId.eq(&mount))
        .filter(vfs_subtree::Column::OwnerGen.eq(g2_header.gen_seq))
        .count(f.store.connection())
        .await
        .unwrap();
    assert_eq!(remaining_g2_subtrees, 0);

    // 4. Also test checkpoint-triggered abort inside batch 2's transaction boundary after batch 1 commits.
    let (ns_ckpt, _) = PagedMapNamespace::new(build_wide_dirs());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_ckpt)));
    let cand2b = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let g2b_id = cand2b.binding.generation_id.clone();
    let checks = AtomicUsize::new(0);
    // Batch 1 calls `check()` before compile + per page (~512) + pre-tx + in-tx (~515 calls);
    // fail right when batch 2 starts collecting/committing so batch 1 is committed and batch 2 rolls back.
    let err = f
        .catalog
        .complete_derived_with_checkpoints(
            &mount,
            &cand2b.binding,
            &cand2b.binding.plan,
            None,
            None,
            &|| {
                let n = checks.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 525 {
                    Err(CatalogError::Conflict)
                } else {
                    Ok(())
                }
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::Conflict));
    let mut f = f.reopen().await;
    f.retire(&g2b_id).await;

    // 5. A fresh full multi-batch generation G3 succeeds after cleanup and exposes all 520 dirs + files.
    let (ns3, _) = PagedMapNamespace::new(build_wide_dirs());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns3)));
    let (_gen3, root3) = f.prepare(&request).await;
    assert_eq!(root3.nodes, 520 * 2);
    f.install(root3).await;
    let public3 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    for idx in [0, 255, 511, 519] {
        let dir = f
            .catalog
            .lookup(&mount, public3.occurrence_id, &format!("dir-{idx:03}"))
            .await
            .unwrap();
        if idx == 0 {
            assert_eq!(
                dir.file_id.0 as i64, dir000_reserved_fid,
                "G3 must reuse the FileId committed by aborted G2's batch 1"
            );
        }
        let file = f
            .catalog
            .lookup(&mount, dir.occurrence_id, "f.bin")
            .await
            .unwrap();
        assert_eq!(file.canonical_item_id, f.items["old"]);
        let attr = f
            .catalog
            .attributes_native(&mount, file.occurrence_id, file.native_incarnation)
            .await
            .unwrap();
        assert_eq!(attr.attributes.link_count, 520);
    }

    // 6. Single directory with 16,500 entries (> MAX_BATCH_ENTRIES) spans continuation
    // pages across multiple batches; aborting on batch 2 + reopen + retire + fresh compile must
    // preserve exact contiguous sort_order and all 16,500 entries.
    let wide_count = 16_500usize;
    let build_single_wide_dir = || {
        let mut dirs = BTreeMap::new();
        let mut entries = Vec::with_capacity(wide_count);
        for i in 0..wide_count {
            let name = format!("entry-{i:05}.bin");
            entries.push(file_entry_with(
                &name,
                name.as_bytes(),
                &old_id,
                &old_file,
                Some(1_700_000_000_000_000_001),
            ));
        }
        dirs.insert(request.plan.root.key.clone(), entries);
        dirs
    };
    // MAX_PAGE is 128 => MAX_BATCH_ENTRIES / 128 pages in batch 1; the next page starts batch 2.
    let batch1_pages = crate::derived::MAX_BATCH_ENTRIES / 128;
    let fail_page = batch1_pages + 1;
    let (ns_cont_abort, cont_calls) =
        PagedMapNamespace::failing_on_call(build_single_wide_dir(), fail_page);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_cont_abort)));
    let cand_wide_abort = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let wide_abort_id = cand_wide_abort.binding.generation_id.clone();
    let wide_abort_header = derived::Entity::find_by_id((mount.clone(), wide_abort_id.clone()))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        f.catalog
            .complete_derived(
                &mount,
                &cand_wide_abort.binding,
                &cand_wide_abort.binding.plan
            )
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(cont_calls.load(Ordering::SeqCst), fail_page);
    let batch1_committed = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(wide_abort_header.gen_seq))
        .count(f.store.connection())
        .await
        .unwrap();
    assert_eq!(
        batch1_committed,
        crate::derived::MAX_BATCH_ENTRIES as u64,
        "batch 1 must commit exactly MAX_BATCH_ENTRIES continuation entries before batch 2 aborts"
    );
    let mut f = f.reopen().await;
    f.retire(&wide_abort_id).await;
    assert_eq!(
        vfs_entry::Entity::find()
            .filter(vfs_entry::Column::MountId.eq(&mount))
            .filter(vfs_entry::Column::GenerationSequence.eq(wide_abort_header.gen_seq))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );

    let (ns_cont_ok, _) = PagedMapNamespace::new(build_single_wide_dir());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_cont_ok)));
    let (_gen4, root4) = f.prepare(&request).await;
    assert_eq!(root4.nodes, wide_count as u32);
    f.install(root4).await;
    let public4 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    for idx in [0usize, 16_383, 16_384, 16_499] {
        let entry = f
            .catalog
            .lookup(
                &mount,
                public4.occurrence_id,
                &format!("entry-{idx:05}.bin"),
            )
            .await
            .unwrap();
        assert_eq!(entry.canonical_item_id, old_id);
    }

    f.close().await;
}

#[tokio::test]
async fn single_file_across_multiple_generations_and_hardlinks_pages_file_id_index_cleanly() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    // Create a single hot file linked > 1,024 times across 24 directories (exceeding
    // REACHABLE_PAGE_ROWS = 1,024) plus two companion files bracketing its FileId
    // (`before_fid < hot_fid < after_fid`) to exercise multi-file page overflow and
    // resumption after draining the dense `hot_fid`.
    let created = f
        .mutate(&[create(
            "before-companion",
            ItemContentKind::File,
            Some(f.new.clone()),
        )])
        .await;
    let before_id = created.created_items["before-companion"].clone();
    let hot_id = f.items["old"].clone();
    let after_id = f.items["new"].clone();

    let build_tree = |dirty_links_per_dir: usize, extra_dirty_dirs: usize| {
        let mut dirs = BTreeMap::new();
        let mut root_entries = Vec::new();
        // 20 clean buckets * 55 hardlinks = 1,100 hardlinks in shared slabs (> 1,024 page size).
        for b in 0..20 {
            let name = format!("clean-{b:02}");
            let key = name.as_bytes().to_vec();
            root_entries.push(dir_entry(&name, &key, Some(1_700_000_000_000_000_000)));
            let mut files = Vec::with_capacity(57);
            if b == 0 {
                // Allocated first in clean-00 so `before_fid < hot_fid`.
                files.push(file_entry_with(
                    "00-before.bin",
                    b"companion-before",
                    &before_id,
                    &f.new,
                    Some(1_700_000_000_000_000_005),
                ));
            }
            for j in 0..55 {
                let fname = format!("hot-{b:02}-{j:02}.bin");
                files.push(file_entry_with(
                    &fname,
                    fname.as_bytes(),
                    &hot_id,
                    &f.old,
                    Some(1_700_000_000_000_000_010),
                ));
            }
            if b == 0 {
                // Allocated after `hot_fid` so `hot_fid < after_fid`.
                files.push(file_entry_with(
                    "zz-after.bin",
                    b"companion-after",
                    &after_id,
                    &f.new,
                    Some(1_700_000_000_000_000_020),
                ));
            }
            dirs.insert(key, files);
        }
        // Dirty buckets recompiled in every generation, leaving unreachable historical rows
        // in prior retained slabs for the exact same `file_id`.
        for d in 0..extra_dirty_dirs {
            let name = format!("dirty-{d:02}");
            let key = name.as_bytes().to_vec();
            root_entries.push(dir_entry(&name, &key, Some(1_700_000_000_000_000_100)));
            let mut files = Vec::with_capacity(dirty_links_per_dir);
            for j in 0..dirty_links_per_dir {
                let fname = format!("hot-d{d:02}-{j:03}.bin");
                files.push(file_entry_with(
                    &fname,
                    fname.as_bytes(),
                    &hot_id,
                    &f.old,
                    Some(1_700_000_000_000_000_010),
                ));
            }
            dirs.insert(key, files);
        }
        dirs.insert(request.plan.root.key.clone(), root_entries);
        dirs
    };

    // Generation 1 (full): 1,100 clean + 3 * 20 = 1,160 hardlinks for hot_id.
    let (ns1, _) = PagedMapNamespace::new(build_tree(20, 3));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (mut current_gen, root1) = f.prepare(&request).await;
    f.install(root1).await;

    // Generations 2, 3, 4 (partial CoW refreshes, keeping earlier generations unpruned so
    // the database accumulates > 1,300+ historical & active rows for this single file_id).
    for (dirty_links, dirty_dirs) in [(35usize, 3usize), (50, 3), (12, 3)] {
        let (ns, _) = PagedMapNamespace::new(build_tree(dirty_links, dirty_dirs));
        f.catalog = f.catalog.clone().with_derived_namespace(Some(Arc::new(ns)));
        let cand = f.catalog.begin_derived(&mount, &request).await.unwrap();
        let dirty = BTreeSet::from([
            request.plan.root.key.clone(),
            b"dirty-00".to_vec(),
            b"dirty-01".to_vec(),
            b"dirty-02".to_vec(),
        ]);
        let root = f
            .catalog
            .complete_derived_with_reuse(
                &mount,
                &cand.binding,
                &cand.binding.plan,
                Some((&current_gen.binding, &dirty)),
            )
            .await
            .unwrap();
        f.install(root).await;
        current_gen = f
            .catalog
            .derived_generations(&mount)
            .await
            .unwrap()
            .into_iter()
            .find(|g| g.phase == DerivedPhase::Current)
            .unwrap();
    }

    let expected_links: u64 = 20 * 55 + 3 * 12; // 1,136 reachable hardlinks in G4.
    let public4 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let clean_dir = f
        .catalog
        .lookup(&mount, public4.occurrence_id, "clean-00")
        .await
        .unwrap();
    let clean_hot = f
        .catalog
        .lookup(&mount, clean_dir.occurrence_id, "hot-00-00.bin")
        .await
        .unwrap();
    let dirty_dir = f
        .catalog
        .lookup(&mount, public4.occurrence_id, "dirty-00")
        .await
        .unwrap();
    let dirty_hot = f
        .catalog
        .lookup(&mount, dirty_dir.occurrence_id, "hot-d00-000.bin")
        .await
        .unwrap();
    let before_companion = f
        .catalog
        .lookup(&mount, clean_dir.occurrence_id, "00-before.bin")
        .await
        .unwrap();
    let after_companion = f
        .catalog
        .lookup(&mount, clean_dir.occurrence_id, "zz-after.bin")
        .await
        .unwrap();

    assert_eq!(clean_hot.file_id, dirty_hot.file_id);
    assert_eq!(clean_hot.native_incarnation, dirty_hot.native_incarnation);
    let before_fid = before_companion.file_id.0 as i64;
    let hot_fid = clean_hot.file_id.0 as i64;
    let after_fid = after_companion.file_id.0 as i64;
    assert!(
        before_fid < hot_fid && hot_fid < after_fid,
        "expected before_fid ({before_fid}) < hot_fid ({hot_fid}) < after_fid ({after_fid})"
    );

    // Verify link_count via attributes_native on BOTH clean (shared G1 slab via link_override)
    // and dirty (G4 slab) hardlinks.
    let clean_attr = f
        .catalog
        .attributes_native(
            &mount,
            clean_hot.occurrence_id,
            clean_hot.native_incarnation,
        )
        .await
        .unwrap();
    let dirty_attr = f
        .catalog
        .attributes_native(
            &mount,
            dirty_hot.occurrence_id,
            dirty_hot.native_incarnation,
        )
        .await
        .unwrap();
    assert_eq!(clean_attr.attributes.link_count, expected_links);
    assert_eq!(dirty_attr.attributes.link_count, expected_links);

    // Verify total stored rows for `hot_fid` across all generations exceeds REACHABLE_PAGE_ROWS (1,024)
    // AND includes unreachable superseded rows from G1..G3 dirty subtrees.
    let total_stored_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::FileId.eq(hot_fid))
        .filter(vfs_entry::Column::Kind.eq(2))
        .count(f.store.connection())
        .await
        .unwrap();
    let expected_stored = (20 * 55 + 3 * 20) + (3 * 35) + (3 * 50) + (3 * 12); // 1,451 rows!
    assert_eq!(total_stored_rows, expected_stored as u64);

    // Direct verification of `shared::find_reachable_files` across the multi-page boundary,
    // passing IDs in unsorted order with duplicates to verify sorting, dedup, overflow drainage
    // on `hot_fid`, and exact resumption for `after_fid`.
    let g4_header = derived::Entity::find_by_id((mount.clone(), current_gen.binding.generation_id))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    let reachable = shared::find_reachable_files(
        f.store.connection(),
        &mount,
        g4_header.gen_seq,
        g4_header.root_inode,
        &[after_fid, hot_fid, before_fid, hot_fid],
    )
    .await
    .unwrap();
    let hot_info = reachable.get(&hot_fid).expect("hot file reachable");
    assert_eq!(hot_info.count, expected_links as i64);
    // Stored link_count differs between G1 clean slab (1,160) and G4 dirty slab (1,136).
    assert_eq!(hot_info.uniform_stored_link_count, None);
    // Representative MUST be the highest-generation (G4), lowest-child_inode reachable row!
    let expected_rep = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::FileId.eq(hot_fid))
        .filter(vfs_entry::Column::Kind.eq(2))
        .filter(vfs_entry::Column::GenerationSequence.eq(g4_header.gen_seq))
        .order_by_asc(vfs_entry::Column::ChildInode)
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hot_info.representative.child_inode,
        expected_rep.child_inode
    );
    assert_eq!(
        hot_info.representative.generation_sequence,
        g4_header.gen_seq
    );
    for companion_fid in [before_fid, after_fid] {
        let comp_info = reachable
            .get(&companion_fid)
            .expect("companion file reachable");
        assert_eq!(comp_info.count, 1);
        assert_eq!(comp_info.uniform_stored_link_count, Some(1));
    }

    // Verify `vfs_link_override` was recorded for `hot_fid` in G4 with the exact count.
    let override_row =
        vfs_link_override::Entity::find_by_id((mount.clone(), g4_header.gen_seq, hot_fid))
            .one(f.store.connection())
            .await
            .unwrap()
            .expect("override for shared hot file");
    assert_eq!(override_row.link_count, expected_links as i64);

    // Verify `find_reachable_dirs_by_file_id` finds `dirty-00` strictly in G4 (not G1..G3).
    let dirty_dir_fid = dirty_dir.file_id.0 as i64;
    let reachable_dirs = shared::find_reachable_dirs_by_file_id(
        f.store.connection(),
        &mount,
        g4_header.gen_seq,
        g4_header.root_inode,
        dirty_dir_fid,
    )
    .await
    .unwrap();
    assert_eq!(reachable_dirs.len(), 1);
    assert_eq!(reachable_dirs[0].generation_sequence, g4_header.gen_seq);

    // Verify SQLite EXPLAIN QUERY PLAN for BOTH paged queries uses `weft_mount_vfs_file_id`
    // with zero TEMP B-TREE and zero `weft_mount_vfs_gen` scan even after ANALYZE.
    f.store
        .connection()
        .execute_unprepared("ANALYZE")
        .await
        .unwrap();
    let explain_sqls = [
        format!(
            "EXPLAIN QUERY PLAN SELECT * FROM weft_mount_vfs_entry \
             WHERE mount_id = '{mount}' AND file_id IN ({before_fid}, {hot_fid}, {after_fid}) \
             AND kind = 2 AND gen <= {} \
             ORDER BY file_id ASC, gen ASC, child_inode ASC LIMIT 1024",
            g4_header.gen_seq
        ),
        format!(
            "EXPLAIN QUERY PLAN SELECT * FROM weft_mount_vfs_entry \
             WHERE mount_id = '{mount}' AND file_id = {hot_fid} \
             AND kind = 2 AND gen <= {} AND (gen, child_inode) > (0, 0) \
             ORDER BY gen ASC, child_inode ASC LIMIT 1024",
            g4_header.gen_seq
        ),
    ];
    for sql in explain_sqls {
        let details: Vec<String> = f
            .store
            .connection()
            .query_all_raw(Statement::from_string(DbBackend::Sqlite, sql.clone()))
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.try_get("", "detail").unwrap())
            .collect();
        assert!(
            details
                .iter()
                .any(|line| line.contains("weft_mount_vfs_file_id")),
            "expected weft_mount_vfs_file_id seek for {sql}: {details:#?}"
        );
        assert!(
            !details
                .iter()
                .any(|line| line.contains("TEMP B-TREE") || line.contains("weft_mount_vfs_gen")),
            "unexpected temp sort or gen scan for {sql}: {details:#?}"
        );
    }

    // Verify page_native reads across clean and dirty directories expose consistent link counts.
    let clean_page = f
        .catalog
        .page_native(
            &mount,
            NativePageRequest {
                directory: clean_dir.occurrence_id,
                native_incarnation: clean_dir.native_incarnation,
                after: "",
                limit: 100,
                has_lease: false,
            },
            |_| Ok(NativeDirectoryAccess::Held(true)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(clean_page.entries.len(), 57);
    for item in clean_page.entries {
        if item.entry.file_id == clean_hot.file_id {
            assert_eq!(item.attributes.link_count, expected_links);
        } else {
            assert_eq!(item.attributes.link_count, 1);
        }
    }

    // Verify bounded FIFO reachability cache keeps caching new parents after saturation:
    // with cache_cap = 4 across 20 shared G1 directories (55 hardlinks each = 1,100 rows)
    // plus 3 G1..G3 dirty directories, a sticky-full cache would execute >880 subtree lookups
    // whereas FIFO eviction caches each new directory and executes only O(distinct_parents).
    let mut traced_conn = f.store.connection().clone();
    let subtree_queries = Arc::new(AtomicUsize::new(0));
    let counter = subtree_queries.clone();
    traced_conn.set_metric_callback(move |info| {
        if info.statement.sql.contains("weft_mount_vfs_subtree") {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    let capped_reachable = shared::find_reachable_files_with_cache_cap(
        &traced_conn,
        &mount,
        g4_header.gen_seq,
        g4_header.root_inode,
        &[hot_fid],
        4,
    )
    .await
    .unwrap();
    assert_eq!(capped_reachable[&hot_fid].count, expected_links as i64);
    let probes = subtree_queries.load(Ordering::SeqCst);
    assert!(
        probes <= 40,
        "FIFO ReachCache(4) must cache late-arriving parents instead of thrashing; got {probes} subtree probes"
    );

    f.close().await;
}

#[test]
fn reach_cache_evicts_oldest_entries_and_preserves_cap() {
    let mut cache = shared::ReachCache::new(4);
    for i in 0..4 {
        cache.insert((1, i), i % 2 == 0);
    }
    assert_eq!(cache.len(), 4);
    // Updating an existing entry must not evict or grow.
    cache.insert((1, 0), false);
    assert_eq!(cache.len(), 4);
    assert_eq!(cache.get(&(1, 0)), Some(false));

    // Inserting 4 new parents evicts the oldest 4 and caches all 4 new entries.
    for i in 4..8 {
        cache.insert((2, i), true);
        assert_eq!(cache.len(), 4);
    }
    for old in 0..4 {
        assert_eq!(cache.get(&(1, old)), None);
    }
    for fresh in 4..8 {
        assert_eq!(cache.get(&(2, fresh)), Some(true));
    }
}

#[tokio::test]
async fn duplicate_groups_use_bounded_index_seeks_and_report_committed_work() {
    const GROUPS: usize = 1001;
    let mut f = Materialized::open().await;
    let request = f.request(&id(), false);
    let mut entries = Vec::new();
    for i in 0..=GROUPS {
        let member_id = id();
        for j in 0..if i == GROUPS { 1 } else { 2 } {
            let name = format!("member-{i}-{j}");
            entries.push(DerivedEntry {
                identity: name.as_bytes().to_vec(),
                name,
                target: DerivedTarget::MemberFile {
                    member_id: member_id.clone(),
                    canonical_item_id: f.items["old"].clone(),
                    file: f.old.clone(),
                },
                mtime_ns: None,
            });
        }
    }
    let total = entries.len();
    let (ns, _) =
        PagedMapNamespace::new(BTreeMap::from([(request.plan.root.key.clone(), entries)]));
    let ns = Arc::new(ns);
    f.catalog = f.catalog.clone().with_derived_namespace(Some(ns.clone()));
    let statements = Arc::new(Mutex::new(Vec::new()));
    let captured = statements.clone();
    f.catalog.set_metric_callback(move |info| {
        let sql = &info.statement.sql;
        if sql.starts_with("UPDATE") && sql.contains("link_count") {
            let values = info.statement.values.as_ref().unwrap().0.clone();
            captured.lock().unwrap().push((sql.clone(), values));
        }
    });
    let (_, root) = f.prepare(&request).await;
    let event = ns.observations.lock().unwrap().pop().unwrap();
    assert_eq!(event.decision, DerivedBuildDecision::Initial);
    assert_eq!(event.outcome, DerivedBuildOutcome::Ready);
    assert_eq!(
        event.metrics.product_pages,
        total.div_ceil(MAX_PAGE as usize) as u64
    );
    assert_eq!(event.metrics.page_entries, total as u64);
    assert_eq!(event.metrics.written_rows, u64::from(root.nodes));
    assert_eq!(event.metrics.own_duplicate_groups, GROUPS);
    assert_eq!(event.metrics.duplicate_groups, GROUPS);
    assert_eq!(event.metrics.link_rows, (GROUPS * 2) as u64);
    assert_eq!(event.metrics.link_overrides, 0);
    assert_eq!(event.metrics.shared_nodes, 0);
    let updates = std::mem::take(&mut *statements.lock().unwrap());
    assert!(!updates.is_empty());
    for (sql, values) in updates {
        assert!(values.len() <= 999);
        let plan = Statement::from_sql_and_values(
            DbBackend::Sqlite,
            format!("EXPLAIN QUERY PLAN {sql}"),
            values,
        );
        let details: Vec<String> = f
            .store
            .connection()
            .query_all_raw(plan)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.try_get("", "detail").unwrap())
            .collect();
        assert!(
            details
                .iter()
                .any(|line| line.contains("SEARCH weft_mount_vfs_entry")
                    && line.contains("file_id=?")
                    && line.contains("gen=?")),
            "{details:?}"
        );
    }
    let rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&f.config.mount_id))
        .filter(vfs_entry::Column::GenerationSequence.eq(root.root.occurrence_id.0 as i64))
        .order_by_asc(vfs_entry::Column::ChildInode)
        .all(f.store.connection())
        .await
        .unwrap();
    assert_eq!(rows.len(), total);
    for pair in rows[..GROUPS * 2].as_chunks::<2>().0 {
        assert_eq!(pair[0].file_id, pair[1].file_id);
        assert_eq!((pair[0].link_count, pair[1].link_count), (2, 2));
    }
    assert_eq!(rows.last().unwrap().link_count, 1);
    f.close().await;
}

#[tokio::test]
async fn shared_singleton_aliases_reconcile_across_generations_and_reject_changed_bytes() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let build = |extra: Option<&ItemFile>, initial: bool| {
        let mut root = vec![dir_entry("kept", b"kept", None)];
        if initial {
            // This entire old group disappears across a reconciliation page boundary.
            for index in 0..1024 {
                let name = format!("removed-{index}");
                root.push(file_entry_with(
                    &name,
                    name.as_bytes(),
                    &f.items["new"],
                    &f.new,
                    None,
                ));
            }
        }
        if let Some(file) = extra {
            root.push(file_entry_with(
                "added",
                b"added",
                &f.items["old"],
                file,
                None,
            ));
        }
        let (ns, _) = PagedMapNamespace::new(BTreeMap::from([
            (request.plan.root.key.clone(), root),
            (
                b"kept".to_vec(),
                vec![file_entry_with(
                    "original",
                    b"original",
                    &f.items["old"],
                    &f.old,
                    None,
                )],
            ),
        ]));
        Arc::new(ns)
    };
    let first = build(None, true);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(first.clone()));
    let (mut previous, initial) = f.prepare(&request).await;
    let initial_event = first.observations.lock().unwrap().pop().unwrap();
    f.install(initial).await;
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    for (extra, expected) in [(Some(&f.old), 2), (None, 1), (Some(&f.new), 0)] {
        let ns = build(extra, false);
        f.catalog = f.catalog.clone().with_derived_namespace(Some(ns.clone()));
        let candidate = f.catalog.begin_derived(&mount, &request).await.unwrap();
        let result = f
            .catalog
            .complete_derived_with_reuse(
                &mount,
                &candidate.binding,
                &candidate.binding.plan,
                Some((&previous.binding, &dirty)),
            )
            .await;
        let event = ns.observations.lock().unwrap().pop().unwrap();
        assert_eq!(event.decision, DerivedBuildDecision::Partial);
        assert_eq!(event.view_key, initial_event.view_key);
        assert_eq!(event.metrics.product_pages, 1);
        if expected == 2 {
            assert_eq!(event.metrics.prior_pages, 2);
            assert_eq!(event.metrics.prior_rows, 1025);
            assert_eq!(event.metrics.link_overrides, 1);
        }
        assert_eq!(event.metrics.shared_nodes, 1);
        assert_eq!(event.metrics.shared_subtrees, 1);
        assert_eq!(event.metrics.own_duplicate_groups, 0);
        if expected == 0 {
            assert!(matches!(result, Err(CatalogError::Conflict)));
            assert_eq!(event.outcome, DerivedBuildOutcome::Conflict);
            assert_eq!(
                f.catalog
                    .current_derived_generation(&mount, &request.boundary_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .binding,
                previous.binding
            );
            break;
        }
        assert_eq!(event.outcome, DerivedBuildOutcome::Ready);
        assert_eq!(event.metrics.duplicate_groups, usize::from(expected == 2));
        assert_eq!(event.metrics.link_rows, u64::from(expected == 2));
        f.install(result.unwrap()).await;
        let public = f
            .catalog
            .lookup(&mount, request.parent, &request.name)
            .await
            .unwrap();
        let kept = f
            .catalog
            .lookup(&mount, public.occurrence_id, "kept")
            .await
            .unwrap();
        let original = f
            .catalog
            .lookup(&mount, kept.occurrence_id, "original")
            .await
            .unwrap();
        let attr = f
            .catalog
            .attributes_native(&mount, original.occurrence_id, original.native_incarnation)
            .await
            .unwrap();
        assert_eq!(attr.attributes.link_count, expected);
        previous = candidate;
    }
    f.close().await;
}

#[tokio::test]
async fn unchanged_and_equivalent_observations_identify_the_retained_generation() {
    let mut f = Materialized::open().await;
    let request = f.request(&id(), false);
    let (ns, _) = PagedMapNamespace::new(BTreeMap::from([(
        request.plan.root.key.clone(),
        vec![file_entry_with(
            "same",
            b"same",
            &f.items["old"],
            &f.old,
            None,
        )],
    )]));
    let ns = Arc::new(ns);
    f.catalog = f.catalog.clone().with_derived_namespace(Some(ns.clone()));
    let (previous, initial) = f.prepare(&request).await;
    f.install(initial).await;
    f.mutate(&[ItemMutation::SetTitle {
        item: reference(&f.items["old"]),
        title: "first revision".into(),
    }])
    .await;
    let target = f.catalog.derived_input(&f.config.space).await.unwrap();
    assert!(
        f.catalog
            .advance_derived_unchanged(
                &f.config.mount_id,
                &previous.binding,
                &target,
                &previous.binding.plan
            )
            .await
            .unwrap()
    );
    let current = f
        .catalog
        .current_derived_generation(&f.config.mount_id, &request.boundary_id)
        .await
        .unwrap()
        .unwrap();
    f.mutate(&[ItemMutation::SetTitle {
        item: reference(&f.items["old"]),
        title: "second revision".into(),
    }])
    .await;
    let (_, next) = f.prepare(&request).await;
    assert!(
        f.catalog
            .discard_equivalent_derived(&current.binding, &next, &|| Ok(()))
            .await
            .unwrap()
    );
    let events = std::mem::take(&mut *ns.observations.lock().unwrap());
    let [initial, unchanged, full, equivalent] = events.as_slice() else {
        panic!("expected two preparations and two retention decisions");
    };
    assert_eq!(unchanged.decision, DerivedBuildDecision::Unchanged);
    assert_eq!(unchanged.metrics.product_pages, 0);
    assert_eq!(full.decision, DerivedBuildDecision::Full);
    assert_ne!(full.generation_ordinal, initial.generation_ordinal);
    assert_eq!(equivalent.decision, DerivedBuildDecision::Equivalent);
    assert_eq!(equivalent.generation_ordinal, full.generation_ordinal);
    for event in [unchanged, equivalent] {
        assert_eq!(event.view_key, initial.view_key);
        assert_eq!(event.outcome, DerivedBuildOutcome::Retained);
        assert_eq!(event.retained_ordinal, Some(initial.generation_ordinal));
    }
    f.close().await;
}
