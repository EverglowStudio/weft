use super::*;
use crate::{NativeDirectoryAccess, NativePageRequest};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

struct RuleNamespace {
    directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>,
    visited: Arc<Mutex<Vec<Vec<u8>>>>,
    fail_on_dir: Option<Vec<u8>>,
}

impl RuleNamespace {
    fn new(directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>) -> (Self, Arc<Mutex<Vec<Vec<u8>>>>) {
        let visited = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                directories,
                visited: visited.clone(),
                fail_on_dir: None,
            },
            visited,
        )
    }

    fn failing_on(directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>, fail_on_dir: Vec<u8>) -> Self {
        Self {
            directories,
            visited: Arc::new(Mutex::new(Vec::new())),
            fail_on_dir: Some(fail_on_dir),
        }
    }
}

impl DerivedNamespace for RuleNamespace {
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
        _after: &'a str,
        _limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            self.visited.lock().unwrap().push(directory.key.clone());
            if self.fail_on_dir.as_deref() == Some(directory.key.as_slice()) {
                return Err(CatalogError::StaleDirectory);
            }
            Ok(DerivedPage {
                entries: self
                    .directories
                    .get(&directory.key)
                    .cloned()
                    .unwrap_or_default(),
                through: String::new(),
                has_more: false,
            })
        })
    }
}

fn dir_entry(name: &str, key: &[u8]) -> DerivedEntry {
    DerivedEntry {
        identity: key.to_vec(),
        name: name.to_owned(),
        target: DerivedTarget::Directory(DerivedDirectory { key: key.to_vec() }),
        mtime_ns: Some(1_700_000_000_000_000_000),
    }
}

fn file_entry(name: &str, identity: &[u8], item_id: &str, file: &ItemFile) -> DerivedEntry {
    DerivedEntry {
        identity: identity.to_vec(),
        name: name.to_owned(),
        target: DerivedTarget::File {
            canonical_item_id: item_id.to_owned(),
            file: file.clone(),
        },
        mtime_ns: Some(1_700_000_000_100_000_000),
    }
}

fn build_mount(
    boundary_id: &str,
    definition: &[u8],
    renderer_version: &str,
    runtime_components: &[(&str, &[u8])],
) -> DerivedMount {
    let root = DerivedDirectory {
        key: b"rule-root".to_vec(),
    };
    let digest =
        compute_derived_plan_digest(1, &root, definition, renderer_version, runtime_components)
            .unwrap();
    DerivedMount {
        boundary_id: boundary_id.to_owned(),
        parent: OccurrenceId::ROOT,
        name: "adaptive".to_owned(),
        plan: DerivedPlan {
            format: 1,
            bytes: definition.to_vec(),
            digest,
            root,
        },
    }
}

#[tokio::test]
async fn runtime_digest_hot_switch_with_cow_reuse_and_zero_crdt_writes_keeps_old_gen_fds_readable()
{
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let boundary = id();
    let definition = b"adaptive-view-definition-v1";
    let alpha_item = f.items["old"].clone();
    let beta_item = f.items["new"].clone();

    let build_tree = |alpha_filename: &str, beta_filename: &str| {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            b"rule-root".to_vec(),
            vec![
                dir_entry("alpha", b"plugin/alpha"),
                dir_entry("beta", b"plugin/beta"),
            ],
        );
        dirs.insert(
            b"plugin/alpha".to_vec(),
            vec![file_entry(
                alpha_filename,
                b"alpha-work-1",
                &alpha_item,
                &f.old,
            )],
        );
        dirs.insert(
            b"plugin/beta".to_vec(),
            vec![file_entry(
                beta_filename,
                b"beta-work-1",
                &beta_item,
                &f.new,
            )],
        );
        dirs
    };

    // Generation 1: plugin-alpha v1, plugin-beta v1, renderer-v1.
    let mount_v1 = build_mount(
        &boundary,
        definition,
        "renderer-v1",
        &[
            ("plugin-alpha", br#"{"rule":"v1","template":"old"}"#),
            ("plugin-beta", br#"{"rule":"v1","template":"beta"}"#),
        ],
    );
    assert!(
        f.catalog
            .derived_rule_switch_needed(&mount, &mount_v1)
            .await
            .unwrap()
    );

    let (ns1, _visited1) = RuleNamespace::new(build_tree("alpha-v1.bin", "beta-v1.bin"));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let cand1 = f.catalog.begin_derived(&mount, &mount_v1).await.unwrap();
    let root1 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand1.binding,
            &cand1.binding.plan,
            None,
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    f.install(root1.clone()).await;

    let current1 = f
        .catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .expect("gen 1 installed");
    assert_eq!(current1.phase, DerivedPhase::Current);
    assert_eq!(current1.binding.plan.digest, mount_v1.plan.digest);
    assert!(
        !f.catalog
            .derived_rule_switch_needed(&mount, &mount_v1)
            .await
            .unwrap()
    );

    // Capture CRDT state BEFORE any rule hot-switch; it MUST NOT advance.
    let crdt_before = f.store.item_state(&f.config.space).await.unwrap();

    // Open a gen-1 directory handle and a real CAS file descriptor on the old name.
    let public1 = f
        .catalog
        .lookup(&mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap();
    let old_alpha_dir = f
        .catalog
        .lookup_native(
            &mount,
            public1.occurrence_id,
            public1.native_incarnation,
            "alpha",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let old_file_entry = f
        .catalog
        .lookup_native(
            &mount,
            old_alpha_dir.entry.occurrence_id,
            old_alpha_dir.entry.native_incarnation,
            "alpha-v1.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let old_file_meta = old_file_entry.entry.file.clone().unwrap();
    let mut old_fd = f.cas.open_reader(&old_file_meta.hash).unwrap();
    let first_half = old_fd.read_at(0, 3).unwrap();
    assert_eq!(first_half.as_ref(), &OLD[..3]);

    // Generation 2: runtime manifest for plugin-alpha changes (v1 -> v2); plugin-beta stays identical.
    // ZERO CRDT writes!
    let mount_v2 = build_mount(
        &boundary,
        definition,
        "renderer-v1",
        &[
            ("plugin-alpha", br#"{"rule":"v2","template":"renamed"}"#),
            ("plugin-beta", br#"{"rule":"v1","template":"beta"}"#),
        ],
    );
    assert_ne!(mount_v2.plan.digest, mount_v1.plan.digest);
    assert!(
        f.catalog
            .derived_rule_switch_needed(&mount, &mount_v2)
            .await
            .unwrap()
    );

    let (ns2, visited2) = RuleNamespace::new(build_tree("alpha-v2-renamed.bin", "beta-v1.bin"));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &mount_v2).await.unwrap();
    assert_eq!(cand2.binding.input, current1.binding.input);

    let dirty_dirs = BTreeSet::from([b"rule-root".to_vec(), b"plugin/alpha".to_vec()]);
    let dirty_subtrees = BTreeSet::new();
    let reuse = DerivedReuse {
        previous: &current1.binding,
        dirty_directories: &dirty_dirs,
        dirty_subtrees: &dirty_subtrees,
        root_append: None,
    };

    // Strict refresh must still reject cross-digest reuse.
    assert!(matches!(
        f.catalog
            .complete_derived_with_checkpoints(
                &mount,
                &cand2.binding,
                &cand2.binding.plan,
                Some(DerivedReuse {
                    previous: &current1.binding,
                    dirty_directories: &dirty_dirs,
                    dirty_subtrees: &dirty_subtrees,
                    root_append: None,
                }),
                None,
                &|| Ok(()),
            )
            .await,
        Err(CatalogError::StaleDirectory)
    ));

    // Rule hot-switch allows cross-digest CoW subtree reuse (beta is untouched!).
    let root2 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some(reuse),
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    let visited = visited2.lock().unwrap().clone();
    assert_eq!(
        visited,
        vec![b"rule-root".to_vec(), b"plugin/alpha".to_vec()],
        "untouched plugin/beta subtree must be CoW-reused without re-paging"
    );

    // A digest-changed candidate must never be silently discarded as equivalent.
    assert!(
        !f.catalog
            .discard_equivalent_derived(&current1.binding, &root2, &|| Ok(()))
            .await
            .unwrap()
    );

    f.install(root2.clone()).await;

    // ZERO CRDT writes occurred during the entire hot-switch.
    let crdt_after_v2 = f.store.item_state(&f.config.space).await.unwrap();
    assert_eq!(crdt_after_v2.change_head, crdt_before.change_head);
    assert_eq!(crdt_after_v2.applied_version, crdt_before.applied_version);

    // Gen 1 is now Retiring and Gen 2 is Current.
    let gens = f.catalog.derived_generations(&mount).await.unwrap();
    let g1_state = gens
        .iter()
        .find(|g| g.binding.generation_id == current1.binding.generation_id)
        .unwrap();
    let g2_state = gens
        .iter()
        .find(|g| g.binding.generation_id == cand2.binding.generation_id)
        .unwrap();
    assert_eq!(g1_state.phase, DerivedPhase::Retiring);
    assert_eq!(g2_state.phase, DerivedPhase::Current);
    assert_eq!(g2_state.binding.plan.digest, mount_v2.plan.digest);

    // New lookups atomically resolve the gen-2 renamed file and the CoW-shared beta file.
    let public2 = f
        .catalog
        .lookup(&mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap();
    let new_alpha_dir = f
        .catalog
        .lookup_native(
            &mount,
            public2.occurrence_id,
            public2.native_incarnation,
            "alpha",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let new_alpha_file = f
        .catalog
        .lookup_native(
            &mount,
            new_alpha_dir.entry.occurrence_id,
            new_alpha_dir.entry.native_incarnation,
            "alpha-v2-renamed.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(new_alpha_file.entry.file, Some(f.old.clone()));
    assert!(matches!(
        f.catalog
            .lookup_native(
                &mount,
                new_alpha_dir.entry.occurrence_id,
                new_alpha_dir.entry.native_incarnation,
                "alpha-v1.bin",
                |_| Ok(true),
            )
            .await,
        Err(CatalogError::NotFound)
    ));
    let shared_beta_dir = f
        .catalog
        .lookup_native(
            &mount,
            public2.occurrence_id,
            public2.native_incarnation,
            "beta",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let shared_beta_file = f
        .catalog
        .lookup_native(
            &mount,
            shared_beta_dir.entry.occurrence_id,
            shared_beta_dir.entry.native_incarnation,
            "beta-v1.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(shared_beta_file.entry.file, Some(f.new.clone()));

    // Old-generation fd and retiring directory handle remain fully readable during transition!
    let remaining = old_fd.read_at(3, old_file_meta.size).unwrap();
    let mut full_bytes = first_half.to_vec();
    full_bytes.extend_from_slice(&remaining);
    assert_eq!(full_bytes, OLD);

    let still_old_file = f
        .catalog
        .lookup_native(
            &mount,
            old_alpha_dir.entry.occurrence_id,
            old_alpha_dir.entry.native_incarnation,
            "alpha-v1.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(still_old_file.entry.file_id, old_file_entry.entry.file_id);
    let old_page = f
        .catalog
        .page_native(
            &mount,
            NativePageRequest {
                directory: old_alpha_dir.entry.occurrence_id,
                native_incarnation: old_alpha_dir.entry.native_incarnation,
                after: "",
                limit: 16,
                has_lease: false,
            },
            |_| Ok(NativeDirectoryAccess::Held(true)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_page.entries.len(), 1);
    assert_eq!(old_page.entries[0].entry.name, "alpha-v1.bin");

    // Generation 3: renderer_version bump triggers a full hot-switch (reuse = None),
    // still with ZERO CRDT writes.
    let mount_v3 = build_mount(
        &boundary,
        definition,
        "renderer-v2",
        &[
            ("plugin-alpha", br#"{"rule":"v2","template":"renamed"}"#),
            ("plugin-beta", br#"{"rule":"v1","template":"beta"}"#),
        ],
    );
    assert_ne!(mount_v3.plan.digest, mount_v2.plan.digest);
    assert!(
        f.catalog
            .derived_rule_switch_needed(&mount, &mount_v3)
            .await
            .unwrap()
    );
    let (ns3, _visited3) = RuleNamespace::new(build_tree("alpha-r2.bin", "beta-r2.bin"));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns3)));
    let cand3 = f.catalog.begin_derived(&mount, &mount_v3).await.unwrap();
    let root3 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand3.binding,
            &cand3.binding.plan,
            None,
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    f.install(root3).await;

    let current3 = f
        .catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current3.binding.plan.digest, mount_v3.plan.digest);
    assert!(
        !f.catalog
            .derived_rule_switch_needed(&mount, &mount_v3)
            .await
            .unwrap()
    );
    let crdt_after_v3 = f.store.item_state(&f.config.space).await.unwrap();
    assert_eq!(crdt_after_v3.change_head, crdt_before.change_head);
}

#[tokio::test]
async fn failed_candidate_staging_and_failed_publish_leave_old_generation_intact() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let boundary = id();
    let definition = b"stable-definition";
    let alpha_item = f.items["old"].clone();

    let mut dirs_v1 = BTreeMap::new();
    dirs_v1.insert(
        b"rule-root".to_vec(),
        vec![dir_entry("alpha", b"plugin/alpha")],
    );
    dirs_v1.insert(
        b"plugin/alpha".to_vec(),
        vec![file_entry("v1-keep.bin", b"alpha-1", &alpha_item, &f.old)],
    );
    let mount_v1 = build_mount(
        &boundary,
        definition,
        "renderer-v1",
        &[("plugin-alpha", b"manifest-v1")],
    );
    let (ns1, _) = RuleNamespace::new(dirs_v1.clone());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let cand1 = f.catalog.begin_derived(&mount, &mount_v1).await.unwrap();
    let root1 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand1.binding,
            &cand1.binding.plan,
            None,
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    f.install(root1).await;

    let current_before = f
        .catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .unwrap();

    // (a) Candidate fails checkpoint cancellation during staging.
    let mount_v2 = build_mount(
        &boundary,
        definition,
        "renderer-v2",
        &[("plugin-alpha", b"manifest-v2")],
    );
    let cand_abort = f.catalog.begin_derived(&mount, &mount_v2).await.unwrap();
    assert!(matches!(
        f.catalog
            .complete_derived_rule_switch(
                &mount,
                &cand_abort.binding,
                &cand_abort.binding.plan,
                None,
                None,
                &|| Err(CatalogError::Conflict),
            )
            .await,
        Err(CatalogError::Conflict)
    ));
    assert!(
        f.catalog
            .release_unowned_preparation(&mount, &cand_abort)
            .await
            .unwrap()
    );
    while f.catalog.prune_derived(&mount).await.unwrap() {}
    assert_eq!(
        f.catalog
            .current_derived_generation(&mount, &boundary)
            .await
            .unwrap()
            .unwrap()
            .binding,
        current_before.binding
    );

    // (b) Candidate fails mid-compile when a directory page errors.
    let failing_ns = RuleNamespace::failing_on(dirs_v1.clone(), b"plugin/alpha".to_vec());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(failing_ns)));
    let cand_fail_page = f.catalog.begin_derived(&mount, &mount_v2).await.unwrap();
    assert!(matches!(
        f.catalog
            .complete_derived_rule_switch(
                &mount,
                &cand_fail_page.binding,
                &cand_fail_page.binding.plan,
                None,
                None,
                &|| Ok(()),
            )
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    assert!(
        f.catalog
            .release_unowned_preparation(&mount, &cand_fail_page)
            .await
            .unwrap()
    );
    while f.catalog.prune_derived(&mount).await.unwrap() {}

    // (c) Candidate compiles cleanly to Ready, then publish fails with a stale expected stamp.
    let mut dirs_v2 = BTreeMap::new();
    dirs_v2.insert(
        b"rule-root".to_vec(),
        vec![dir_entry("alpha", b"plugin/alpha")],
    );
    dirs_v2.insert(
        b"plugin/alpha".to_vec(),
        vec![file_entry("v2-new.bin", b"alpha-1", &alpha_item, &f.old)],
    );
    let (ns2, _) = RuleNamespace::new(dirs_v2);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand_publish_fail = f.catalog.begin_derived(&mount, &mount_v2).await.unwrap();
    let root_publish_fail = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand_publish_fail.binding,
            &cand_publish_fail.binding.plan,
            None,
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();

    let live_public = f
        .catalog
        .lookup(&mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap();
    let stale_stamp = EntryStamp {
        occurrence_id: live_public.occurrence_id,
        revision: live_public.revision + 99,
    };
    assert!(matches!(
        f.catalog
            .prepare_generation_switch(&GenerationSwitch {
                operation_id: id(),
                next: root_publish_fail.clone(),
                expected: Some(stale_stamp),
            })
            .await,
        Err(CatalogError::Conflict)
    ));
    assert!(
        f.catalog
            .discard_derived_candidate(&root_publish_fail)
            .await
            .unwrap()
    );
    while f.catalog.prune_derived(&mount).await.unwrap() {}

    // Old generation remains untouched, Current, and readable.
    let current_after = f
        .catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current_after.binding, current_before.binding);
    assert!(
        !f.catalog
            .derived_rule_switch_needed(&mount, &mount_v1)
            .await
            .unwrap()
    );
    let public = f
        .catalog
        .lookup(&mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap();
    let alpha_dir = f
        .catalog
        .lookup_native(
            &mount,
            public.occurrence_id,
            public.native_incarnation,
            "alpha",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let kept = f
        .catalog
        .lookup_native(
            &mount,
            alpha_dir.entry.occurrence_id,
            alpha_dir.entry.native_incarnation,
            "v1-keep.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(kept.entry.file, Some(f.old.clone()));
}

#[tokio::test]
async fn reopen_and_peer_component_ordering_produce_identical_digest_and_no_spurious_switch() {
    let root = DerivedDirectory {
        key: b"rule-root".to_vec(),
    };
    let definition = b"peer-shared-definition";

    // Order-independence across independent peers + deduplication of identical component entries.
    let peer_a_digest = compute_derived_plan_digest(
        1,
        &root,
        definition,
        "renderer-v3",
        &[
            ("plugin-a", b"manifest-a"),
            ("plugin-b", b"manifest-b"),
            ("plugin-c", b"manifest-c"),
        ],
    )
    .unwrap();
    let peer_b_digest = compute_derived_plan_digest(
        1,
        &root,
        definition,
        "renderer-v3",
        &[
            ("plugin-c", b"manifest-c"),
            ("plugin-a", b"manifest-a"),
            ("plugin-b", b"manifest-b"),
            ("plugin-a", b"manifest-a"),
        ],
    )
    .unwrap();
    assert_eq!(peer_a_digest, peer_b_digest);
    assert_eq!(peer_a_digest.len(), 64);

    // Validation rejects conflicting duplicate components and invalid inputs.
    assert!(matches!(
        compute_derived_plan_digest(
            1,
            &root,
            definition,
            "renderer-v3",
            &[("plugin-a", b"v1"), ("plugin-a", b"v2")],
        ),
        Err(CatalogError::Invalid)
    ));
    assert!(matches!(
        compute_derived_plan_digest(1, &root, definition, "", &[]),
        Err(CatalogError::Invalid)
    ));
    assert!(matches!(
        compute_derived_plan_digest(0, &root, definition, "renderer-v3", &[]),
        Err(CatalogError::Invalid)
    ));

    // Install on disk, reopen fresh Store + CatalogStore, and verify identical digest + zero switch.
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let boundary = id();
    let alpha_item = f.items["old"].clone();
    let mut dirs = BTreeMap::new();
    dirs.insert(
        b"rule-root".to_vec(),
        vec![file_entry("item.bin", b"item-1", &alpha_item, &f.old)],
    );
    let mount_peer_a = build_mount(
        &boundary,
        definition,
        "renderer-v3",
        &[
            ("plugin-a", b"manifest-a"),
            ("plugin-b", b"manifest-b"),
            ("plugin-c", b"manifest-c"),
        ],
    );
    let (ns, _) = RuleNamespace::new(dirs);
    f.catalog = f.catalog.clone().with_derived_namespace(Some(Arc::new(ns)));
    let cand = f
        .catalog
        .begin_derived(&mount, &mount_peer_a)
        .await
        .unwrap();
    let root_ref = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand.binding,
            &cand.binding.plan,
            None,
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    f.install(root_ref).await;

    let crdt_before = f.store.item_state(&f.config.space).await.unwrap();
    let url = f.url.clone();
    let space = f.config.space.clone();
    let _dir_keepalive = f._dir;
    drop(f.catalog);
    Arc::try_unwrap(f.store)
        .ok()
        .expect("store released before reopen")
        .close()
        .await
        .unwrap();

    // Reopen from disk and recompute desired mount using peer B's component ordering.
    let reopened_store = Store::open(&url).await.unwrap();
    let reopened_catalog = CatalogStore::new(&reopened_store);
    let mount_peer_b = build_mount(
        &boundary,
        definition,
        "renderer-v3",
        &[
            ("plugin-c", b"manifest-c"),
            ("plugin-b", b"manifest-b"),
            ("plugin-a", b"manifest-a"),
        ],
    );
    assert_eq!(mount_peer_a.plan.digest, mount_peer_b.plan.digest);

    let restored = reopened_catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .expect("current generation restored after reopen");
    assert_eq!(restored.binding.plan.digest, mount_peer_b.plan.digest);
    assert!(
        !reopened_catalog
            .derived_rule_switch_needed(&mount, &mount_peer_b)
            .await
            .unwrap(),
        "reopen with identical runtime components must not trigger a spurious rule switch"
    );

    // Structural mismatch returns Conflict rather than silent fallback.
    let mut wrong_format = mount_peer_b.clone();
    wrong_format.plan.format = 2;
    assert!(matches!(
        reopened_catalog
            .derived_rule_switch_needed(&mount, &wrong_format)
            .await,
        Err(CatalogError::Conflict)
    ));

    let crdt_after = reopened_store.item_state(&space).await.unwrap();
    assert_eq!(crdt_after.change_head, crdt_before.change_head);
    drop(reopened_catalog);
    reopened_store.close().await.unwrap();
}

#[tokio::test]
async fn rule_switch_rejects_omitted_intermediate_ancestor_of_dirty_descendant() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let boundary = id();
    let definition = b"nested-rule-definition";
    let alpha_item = f.items["old"].clone();
    let beta_item = f.items["new"].clone();

    let build_nested = |leaf_name: &str, sibling_name: &str| {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            b"rule-root".to_vec(),
            vec![
                dir_entry("group", b"group"),
                dir_entry("clean-group", b"clean-group"),
            ],
        );
        dirs.insert(b"group".to_vec(), vec![dir_entry("mid", b"group/mid")]);
        dirs.insert(
            b"group/mid".to_vec(),
            vec![dir_entry("leaf", b"group/mid/leaf")],
        );
        dirs.insert(
            b"group/mid/leaf".to_vec(),
            vec![file_entry(leaf_name, b"leaf-work", &alpha_item, &f.old)],
        );
        dirs.insert(
            b"clean-group".to_vec(),
            vec![file_entry(sibling_name, b"clean-work", &beta_item, &f.new)],
        );
        dirs
    };

    // Gen 1: rule-root -> group -> mid -> leaf -> old-leaf.bin, clean-group -> clean-v1.bin.
    let mount_v1 = build_mount(
        &boundary,
        definition,
        "renderer-v1",
        &[("plugin-alpha", b"v1"), ("plugin-beta", b"v1")],
    );
    let (ns1, _) = RuleNamespace::new(build_nested("old-leaf.bin", "clean-v1.bin"));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let cand1 = f.catalog.begin_derived(&mount, &mount_v1).await.unwrap();
    let root1 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand1.binding,
            &cand1.binding.plan,
            None,
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    f.install(root1).await;
    let gen1 = f
        .catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .unwrap();

    // Gen 2: CoW-share `group` untouched from Gen 1 while updating only `clean-group`
    // so `group -> mid -> leaf` lives on an older CoW slab!
    let mount_v2 = build_mount(
        &boundary,
        definition,
        "renderer-v1",
        &[("plugin-alpha", b"v1"), ("plugin-beta", b"v2")],
    );
    let (ns2, visited2) = RuleNamespace::new(build_nested("old-leaf.bin", "clean-v2.bin"));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &mount_v2).await.unwrap();
    let dirty_v2 = BTreeSet::from([b"rule-root".to_vec(), b"clean-group".to_vec()]);
    let empty = BTreeSet::new();
    let root2 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some(DerivedReuse {
                previous: &gen1.binding,
                dirty_directories: &dirty_v2,
                dirty_subtrees: &empty,
                root_append: None,
            }),
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(
        *visited2.lock().unwrap(),
        vec![b"rule-root".to_vec(), b"clean-group".to_vec()]
    );
    f.install(root2).await;
    let gen2 = f
        .catalog
        .current_derived_generation(&mount, &boundary)
        .await
        .unwrap()
        .unwrap();

    // Gen 3: plugin-alpha changes (renaming old-leaf.bin -> new-leaf.bin).
    // Attempt reuse with omitted intermediate ancestor (`group` omitted, or `group/mid` omitted):
    // BOTH MUST be rejected with CatalogError::Invalid (even across the Gen 1 -> Gen 2 CoW slab)!
    let mount_v3 = build_mount(
        &boundary,
        definition,
        "renderer-v1",
        &[("plugin-alpha", b"v2"), ("plugin-beta", b"v2")],
    );
    let (ns3, visited3) = RuleNamespace::new(build_nested("new-leaf.bin", "clean-v2.bin"));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns3)));
    let cand3 = f.catalog.begin_derived(&mount, &mount_v3).await.unwrap();

    for bad_dirty in [
        BTreeSet::from([b"rule-root".to_vec(), b"group/mid/leaf".to_vec()]),
        BTreeSet::from([
            b"rule-root".to_vec(),
            b"group".to_vec(),
            b"group/mid/leaf".to_vec(),
        ]),
        BTreeSet::from([
            b"rule-root".to_vec(),
            b"group/mid".to_vec(),
            b"group/mid/leaf".to_vec(),
        ]),
    ] {
        assert!(matches!(
            f.catalog
                .complete_derived_rule_switch(
                    &mount,
                    &cand3.binding,
                    &cand3.binding.plan,
                    Some(DerivedReuse {
                        previous: &gen2.binding,
                        dirty_directories: &bad_dirty,
                        dirty_subtrees: &empty,
                        root_append: None,
                    }),
                    None,
                    &|| Ok(()),
                )
                .await,
            Err(CatalogError::Invalid)
        ));
    }
    assert!(
        visited3.lock().unwrap().is_empty(),
        "invalid ancestor coverage must be rejected before paging the namespace"
    );

    // Covering the intermediate subtree via `dirty_subtrees = { group }` (even without listing
    // `group/mid` explicitly) IS valid because `group` forces full recursive recompilation.
    let dirty_with_subtree = BTreeSet::from([
        b"rule-root".to_vec(),
        b"group".to_vec(),
        b"group/mid/leaf".to_vec(),
    ]);
    let subtrees = BTreeSet::from([b"group".to_vec()]);
    let root3 = f
        .catalog
        .complete_derived_rule_switch(
            &mount,
            &cand3.binding,
            &cand3.binding.plan,
            Some(DerivedReuse {
                previous: &gen2.binding,
                dirty_directories: &dirty_with_subtree,
                dirty_subtrees: &subtrees,
                root_append: None,
            }),
            None,
            &|| Ok(()),
        )
        .await
        .unwrap();
    f.install(root3).await;

    // Verify new-leaf.bin is published and clean-group remained CoW-shared!
    let public3 = f
        .catalog
        .lookup(&mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap();
    let group3 = f
        .catalog
        .lookup_native(
            &mount,
            public3.occurrence_id,
            public3.native_incarnation,
            "group",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let mid3 = f
        .catalog
        .lookup_native(
            &mount,
            group3.entry.occurrence_id,
            group3.entry.native_incarnation,
            "mid",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let leaf3 = f
        .catalog
        .lookup_native(
            &mount,
            mid3.entry.occurrence_id,
            mid3.entry.native_incarnation,
            "leaf",
            |_| Ok(true),
        )
        .await
        .unwrap();
    let file3 = f
        .catalog
        .lookup_native(
            &mount,
            leaf3.entry.occurrence_id,
            leaf3.entry.native_incarnation,
            "new-leaf.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(file3.entry.file, Some(f.old.clone()));
    assert!(!visited3.lock().unwrap().contains(&b"clean-group".to_vec()));
}
