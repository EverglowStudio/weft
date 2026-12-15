//! Real Store and catalog contracts for immutable materialized views.
use super::*;
use sea_orm::{ColumnTrait, QueryFilter};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

mod attribute_page;
mod cow_sharing;
mod equivalent;
mod live;
mod member_page;
mod mtime;
mod point_reads;
mod read_reuse;
mod reclamation;
mod rule_hot_switch;
mod v13_and_perf_boundaries;

struct Files {
    store: Arc<Store>,
    product_pages: Arc<AtomicUsize>,
}

fn file_entry(item: ItemSummary) -> CatalogResult<DerivedEntry> {
    Ok(DerivedEntry {
        identity: item.id.as_bytes().to_vec(),
        name: item.id.clone(),
        target: DerivedTarget::File {
            canonical_item_id: item.id,
            file: item.file.ok_or(CatalogError::NotFile)?,
        },
        mtime_ns: None,
    })
}

impl Files {
    async fn validate(&self, input: &DerivedInputVersion) -> CatalogResult<()> {
        self.store
            .item_properties(
                &input.space,
                &ItemPropertyReadRequest {
                    owners: vec![],
                    paths: vec![],
                    expected: input.version.clone(),
                },
            )
            .await?;
        Ok(())
    }
}
impl DerivedNamespace for Files {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            self.validate(input).await?;
            plan.validate()?;
            // Prepared bytes may differ from the saved definition. Reopen must
            // restore this prepared result, not silently keep the input bytes.
            let mut prepared = plan.clone();
            prepared.bytes.extend_from_slice(b" prepared");
            prepared.validate()?;
            Ok(prepared)
        })
    }
    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            self.product_pages.fetch_add(1, Ordering::SeqCst);
            self.validate(&binding.input).await?;
            if directory.key == b"groups" {
                let first = if after.is_empty() {
                    0
                } else {
                    after.parse::<usize>().map_err(|_| CatalogError::Invalid)?
                };
                let end = (first + limit as usize).min(130);
                return Ok(DerivedPage {
                    entries: (first..end)
                        .map(|i| {
                            let key = format!("group-{i:03}");
                            DerivedEntry {
                                identity: key.as_bytes().to_vec(),
                                name: key.clone(),
                                target: DerivedTarget::Directory(DerivedDirectory {
                                    key: key.into_bytes(),
                                }),
                                mtime_ns: None,
                            }
                        })
                        .collect(),
                    through: end.to_string(),
                    has_more: end < 130,
                });
            }
            let query = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Filter {
                    filter: ItemFilter {
                        types: vec!["weft:file".into()],
                        properties: vec![],
                    },
                },
                order: vec![],
            };
            let page = self
                .store
                .item_query(&binding.input.space, &query, after, limit)
                .await?;
            Ok(DerivedPage {
                entries: page
                    .entries
                    .into_iter()
                    .map(|entry| file_entry(entry.item))
                    .collect::<CatalogResult<_>>()?,
                through: page.through,
                has_more: page.has_more,
            })
        })
    }
}

struct Materialized {
    product_pages: Arc<AtomicUsize>,
    _dir: TempDir,
    url: String,
    store: Arc<Store>,
    catalog: CatalogStore,
    config: MountConfig,
    cas: FileStore,
    items: BTreeMap<String, String>,
    old: ItemFile,
    new: ItemFile,
}
impl Materialized {
    async fn open() -> Self {
        let f = Fixture::open(20_000).await;
        let product_pages = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(f.store);
        let catalog = f.catalog.with_derived_namespace(Some(Arc::new(Files {
            store: store.clone(),
            product_pages: product_pages.clone(),
        })));
        catalog
            .configure_attributes(&f.config.mount_id, 501, 20)
            .await
            .unwrap();
        Self {
            product_pages,
            _dir: f.dir,
            url: f.url,
            store,
            catalog,
            config: f.config,
            cas: f.cas,
            items: f.items,
            old: f.old,
            new: f.new,
        }
    }
    fn request(&self, boundary: &str, groups: bool) -> DerivedMount {
        DerivedMount {
            boundary_id: boundary.into(),
            parent: OccurrenceId::ROOT,
            name: "adaptive".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"saved files definition".to_vec(),
                digest: "1".repeat(64),
                root: DerivedDirectory {
                    key: if groups {
                        b"groups".to_vec()
                    } else {
                        b"files".to_vec()
                    },
                },
            },
        }
    }
    async fn prepare(&self, request: &DerivedMount) -> (DerivedGeneration, GenerationRootRef) {
        let candidate = self
            .catalog
            .begin_derived(&self.config.mount_id, request)
            .await
            .unwrap();
        let plan = self
            .catalog
            .derived_namespace
            .as_ref()
            .unwrap()
            .prepare(&candidate.binding.plan, &candidate.binding.input)
            .await
            .unwrap();
        for invalid in [
            DerivedPlan {
                digest: "f".repeat(64),
                ..plan.clone()
            },
            DerivedPlan {
                root: DerivedDirectory {
                    key: b"different-root".to_vec(),
                },
                ..plan.clone()
            },
            DerivedPlan {
                format: plan.format + 1,
                ..plan.clone()
            },
        ] {
            assert!(matches!(
                self.catalog
                    .complete_derived(&self.config.mount_id, &candidate.binding, &invalid,)
                    .await,
                Err(CatalogError::Conflict)
            ));
        }
        let root = self
            .catalog
            .complete_derived(&self.config.mount_id, &candidate.binding, &plan)
            .await
            .unwrap();
        let saved = self
            .catalog
            .derived_generations(&self.config.mount_id)
            .await
            .unwrap()
            .into_iter()
            .find(|saved| saved.binding.generation_id == candidate.binding.generation_id)
            .unwrap();
        assert_eq!(saved.phase, DerivedPhase::Ready);
        assert_eq!(saved.binding.input, candidate.binding.input);
        assert_eq!(saved.binding.plan, plan);
        let total = crate::entities::vfs_entry::Entity::find()
            .filter(crate::entities::vfs_entry::Column::MountId.eq(&self.config.mount_id))
            .filter(
                crate::entities::vfs_entry::Column::GenerationSequence
                    .eq(root.root.occurrence_id.0 as i64),
            )
            .count(self.store.connection())
            .await
            .unwrap();
        assert_eq!(u64::from(root.nodes), total);

        let count = crate::entities::entry::Entity::find()
            .filter(crate::entities::entry::Column::GenerationId.eq(&root.generation_id))
            .count(self.store.connection())
            .await
            .unwrap();
        assert_eq!(count, 1, "only the selected group's root is allocated");
        (saved, root)
    }
    async fn mutate(&self, operations: &[ItemMutation]) -> ItemMutationResult {
        self.store
            .item_mutate(&self.config.space, &id(), None, operations)
            .await
            .unwrap()
    }
    async fn headers(&self) -> usize {
        self.catalog
            .derived_generations(&self.config.mount_id)
            .await
            .unwrap()
            .len()
    }
    async fn install(&self, root: GenerationRootRef) {
        let expected = self
            .catalog
            .applied_lookup(&self.config.mount_id, OccurrenceId::ROOT, "adaptive")
            .await
            .unwrap()
            .map(|entry| entry.stamp());
        super::generation::install_catalog(&self.catalog, &self.config.mount_id, root, expected)
            .await;
    }
    async fn retire(&self, id: &str) {
        self.catalog
            .release_derived(&self.config.mount_id, id)
            .await
            .unwrap();
        while self
            .catalog
            .prune_derived(&self.config.mount_id)
            .await
            .unwrap()
        {}
    }
    async fn count(&self, root: &Entry) -> usize {
        let mut through = String::new();
        let mut ids = std::collections::BTreeSet::new();
        loop {
            let page = self
                .catalog
                .page(&self.config.mount_id, root.occurrence_id, &through, 37)
                .await
                .unwrap();
            for entry in page.entries {
                assert!(ids.insert(entry.canonical_item_id));
            }
            if !page.has_more {
                return ids.len();
            }
            assert_ne!(through, page.through);
            through = page.through;
        }
    }
    async fn close(self) {
        drop(self.catalog);
        Arc::try_unwrap(self.store)
            .ok()
            .expect("test reader released")
            .close()
            .await
            .unwrap();
    }

    async fn reopen(self) -> Self {
        let Self {
            product_pages,
            _dir,
            url,
            store,
            catalog,
            config,
            cas,
            items,
            old,
            new,
        } = self;
        drop(catalog);
        Arc::try_unwrap(store)
            .ok()
            .expect("test reader released")
            .close()
            .await
            .unwrap();
        let store = Arc::new(Store::open(&url).await.unwrap());
        let catalog = CatalogStore::open(&store)
            .await
            .unwrap()
            .with_derived_namespace(Some(Arc::new(Files {
                store: store.clone(),
                product_pages: product_pages.clone(),
            })));
        Self {
            product_pages,
            _dir,
            url,
            store,
            catalog,
            config,
            cas,
            items,
            old,
            new,
        }
    }
}

#[tokio::test]
async fn first_publish_conflict_discards_exact_owner_and_retries_same_boundary() {
    let mut f = Materialized::open().await;
    let request = f.request(&id(), false);
    let collision = f
        .mutate(&[link(
            "blocking",
            reference(&f.config.root_item_id),
            reference(&f.items["old"]),
            "adaptive",
        )])
        .await;
    let (_, root) = f.prepare(&request).await;
    assert!(matches!(
        f.catalog
            .prepare_generation_switch(&GenerationSwitch {
                operation_id: id(),
                next: root.clone(),
                expected: None,
            })
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(f.headers().await, 1);
    assert!(
        f.catalog
            .pending_generations(&f.config.mount_id)
            .await
            .unwrap()
            .is_empty()
    );
    let mut wrong = root.clone();
    wrong.root.revision += 1;
    assert!(matches!(
        f.catalog.discard_derived_candidate(&wrong).await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        f.headers().await,
        1,
        "a different root is not an absence proof"
    );
    assert!(f.catalog.discard_derived_candidate(&root).await.unwrap());
    assert_eq!(f.headers().await, 0);
    f = f.reopen().await;
    assert!(
        f.catalog
            .derived_generations(&f.config.mount_id)
            .await
            .unwrap()
            .is_empty()
    );
    f.mutate(&[ItemMutation::Unlink {
        edge_id: collision.created_edges["blocking"].clone(),
    }])
    .await;
    let (_, retry) = f.prepare(&request).await;
    assert_eq!(retry.boundary_id, root.boundary_id);
    assert_eq!(retry.root.file_id, root.root.file_id);
    f.install(retry.clone()).await;
    assert!(!f.catalog.discard_derived_candidate(&retry).await.unwrap());
    assert_eq!(f.headers().await, 1);
    assert_eq!(f.count(&retry.root).await, 2);
    f.close().await;
}

#[tokio::test]
async fn an_open_first_directory_allows_two_later_publications() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let request = f.request(&id(), false);
    let (first, root) = f.prepare(&request).await;
    f.install(root).await;
    let opened = f
        .catalog
        .lookup(mount, request.parent, &request.name)
        .await
        .unwrap();
    let lease = f
        .catalog
        .directory_generation(mount, opened.occurrence_id)
        .await
        .unwrap();
    let before = f
        .catalog
        .page_with_generation(mount, opened.occurrence_id, "", 32, Some(&lease))
        .await
        .unwrap();
    let mut added = Vec::new();
    for label in ["second", "third"] {
        let change = f
            .mutate(&[create(label, ItemContentKind::File, Some(f.new.clone()))])
            .await;
        added.push(change.created_items[label].clone());
        let (_, next) = f.prepare(&request).await;
        assert!(matches!(
            f.catalog.begin_derived(mount, &request).await,
            Err(CatalogError::Conflict)
        ));
        f.install(next).await;
        let current = f
            .catalog
            .lookup(mount, request.parent, &request.name)
            .await
            .unwrap();
        for name in &added {
            assert_eq!(
                f.catalog
                    .lookup(mount, current.occurrence_id, name)
                    .await
                    .unwrap()
                    .file
                    .as_ref(),
                Some(&f.new)
            );
        }
    }
    assert_eq!(f.headers().await, 3);
    assert_eq!(
        f.catalog
            .page_with_generation(mount, opened.occurrence_id, "", 32, Some(&lease))
            .await
            .unwrap(),
        before
    );
    f.retire(&first.binding.generation_id).await;
    assert_eq!(f.headers().await, 2);
    f.close().await;
}

#[tokio::test]
async fn held_derived_inputs_resolve_every_batch_within_the_requested_mount() {
    let mut f = Materialized::open().await;
    let request = f.request(&id(), false);
    let (before, root) = f.prepare(&request).await;
    f.install(root.clone()).await;
    let original = f.config.clone();
    let page = f
        .catalog
        .page(&original.mount_id, request.parent, "", MAX_PAGE)
        .await
        .unwrap();
    assert!(page.entries.iter().any(|entry| entry.name == request.name));
    assert!(
        page.entries
            .iter()
            .all(|entry| entry.occurrence_id != root.root.occurrence_id)
    );
    assert!(matches!(
        f.catalog
            .lookup(&original.mount_id, request.parent, &root.root.name)
            .await,
        Err(CatalogError::NotFound)
    ));
    let public = f
        .catalog
        .lookup(&original.mount_id, request.parent, &request.name)
        .await
        .unwrap();
    let old = f
        .catalog
        .lookup(&original.mount_id, public.occurrence_id, &f.items["old"])
        .await
        .unwrap();

    f.config.mount_id = id();
    f.catalog.create_mount(&f.config).await.unwrap();
    let foreign_request = f.request(&id(), true);
    let (_, foreign_root) = f.prepare(&foreign_request).await;
    assert_eq!(root.root.occurrence_id, foreign_root.root.occurrence_id);
    f.install(foreign_root).await;
    let foreign_public = f
        .catalog
        .lookup(
            &f.config.mount_id,
            foreign_request.parent,
            &foreign_request.name,
        )
        .await
        .unwrap();
    let foreign = f
        .catalog
        .lookup(
            &f.config.mount_id,
            foreign_public.occurrence_id,
            "group-129",
        )
        .await
        .unwrap();

    f.config = original;
    let mount = &f.config.mount_id;
    assert!(
        f.catalog
            .held_derived_inputs(mount, &[OccurrenceId::ROOT, foreign.occurrence_id])
            .await
            .unwrap()
            .is_empty()
    );

    let (after, root) = f.prepare(&request).await;
    f.install(root).await;
    let public = f
        .catalog
        .lookup(mount, request.parent, &request.name)
        .await
        .unwrap();
    let new = f
        .catalog
        .lookup(mount, public.occurrence_id, &f.items["old"])
        .await
        .unwrap();
    assert_eq!(
        f.catalog
            .held_derived_inputs(mount, &[old.occurrence_id])
            .await
            .unwrap(),
        [before.binding.generation_id.clone()].into()
    );
    let mut held = vec![OccurrenceId::ROOT; MAX_PAGE as usize];
    held[0] = old.occurrence_id;
    held.extend([old.occurrence_id, new.occurrence_id]);
    assert_eq!(
        f.catalog.held_derived_inputs(mount, &held).await.unwrap(),
        [before.binding.generation_id, after.binding.generation_id].into()
    );
    f.close().await;
}

#[tokio::test]
async fn retained_unvisited_members_negative_lookup_and_old_reader_survive_cutover() {
    tokio::time::timeout(WAIT, async {
        let f = Materialized::open().await;
        let request = f.request(&id(), false);
        let (g0, root0) = f.prepare(&request).await;
        f.install(root0.clone()).await;
        let added = f
            .mutate(&[
                ItemMutation::SetFile {
                    item: reference(&f.items["old"]),
                    file: f.new.clone(),
                },
                ItemMutation::Delete {
                    item: reference(&f.items["new"]),
                },
                create("added", ItemContentKind::File, Some(f.new.clone())),
            ])
            .await
            .created_items["added"]
            .clone();
        let mount = &f.config.mount_id;
        let public0 = f
            .catalog
            .lookup(mount, request.parent, &request.name)
            .await
            .unwrap();
        assert_eq!(
            (public0.kind, public0.link_target.as_ref()),
            (EntryKind::Directory, None)
        );
        let old = f
            .catalog
            .lookup(mount, public0.occurrence_id, &f.items["old"])
            .await
            .unwrap();
        assert_eq!(old.file.as_ref(), Some(&f.old));
        let calls = f.product_pages.load(Ordering::SeqCst);
        assert_eq!(
            f.catalog
                .lookup(mount, public0.occurrence_id, &f.items["old"])
                .await
                .unwrap(),
            old
        );
        assert_eq!(
            f.product_pages.load(Ordering::SeqCst),
            calls,
            "materialized retained member must not rerun the product query"
        );

        assert!(
            f.catalog
                .list_xattrs_native(mount, old.occurrence_id, old.native_incarnation)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            f.catalog
                .get_xattr_native(
                    mount,
                    old.occurrence_id,
                    old.native_incarnation,
                    "user.test"
                )
                .await,
            Err(CatalogError::NoAttribute)
        ));
        assert!(matches!(
            f.catalog
                .validate_native(mount, old.occurrence_id, old.native_incarnation)
                .await,
            Err(CatalogError::PermissionDenied)
        ));
        assert_eq!(
            f.catalog
                .lookup(mount, public0.occurrence_id, &f.items["new"])
                .await
                .unwrap()
                .file
                .as_ref(),
            Some(&f.new)
        );
        assert!(matches!(
            f.catalog.lookup(mount, public0.occurrence_id, &added).await,
            Err(CatalogError::NotFound)
        ));
        let mut reader = f.cas.open_reader(&f.old.hash).unwrap();
        let first = f
            .catalog
            .page(mount, public0.occurrence_id, "", 1)
            .await
            .unwrap();
        let activation = f
            .catalog
            .directory_generation(mount, public0.occurrence_id)
            .await
            .unwrap();
        let mut v2 = request.clone();
        v2.plan.digest = "2".repeat(64);
        v2.plan.bytes = b"explicit definition version 2".to_vec();
        let (g1, root1) = f.prepare(&v2).await;
        assert_ne!(g0.binding.plan.digest, g1.binding.plan.digest);
        assert_eq!(g0.binding.plan.root, g1.binding.plan.root);
        let DirectorySource::Derived { generation_id } = f
            .catalog
            .directory_source(mount, public0.occurrence_id)
            .await
            .unwrap()
        else {
            panic!("old typed source")
        };
        assert_eq!(
            generation_id, g0.binding.generation_id,
            "candidate preparation cannot replace the old plan"
        );
        assert_eq!(
            f.catalog
                .page(mount, public0.occurrence_id, "", 1)
                .await
                .unwrap(),
            first
        );
        assert_eq!(
            f.catalog
                .lookup(mount, public0.occurrence_id, &f.items["old"])
                .await
                .unwrap()
                .file,
            Some(f.old.clone())
        );
        assert_eq!(root0.root.file_id, root1.root.file_id);
        assert_ne!(root0.root.native_incarnation, root1.root.native_incarnation);
        let row = crate::sql::entry(f.store.connection(), mount, root1.root.occurrence_id)
            .await
            .unwrap();
        let mut invalid = row.clone();
        invalid.native_incarnation = 0;
        assert!(matches!(
            crate::sql::snapshot(&invalid),
            Err(CatalogError::Schema)
        ));
        invalid = row.clone();
        invalid.generation_id = None;
        assert!(matches!(
            crate::sql::snapshot(&invalid),
            Err(CatalogError::Schema)
        ));
        // An ordinary cycle link cannot acquire a split native identity.
        {
            invalid = row.clone();
            invalid.kind = "cycle".into();
            invalid.link_target = Some(root0.root.name.clone());
            assert!(matches!(
                crate::sql::snapshot(&invalid),
                Err(CatalogError::Schema)
            ));
            invalid.native_incarnation = invalid.file_id;
            assert!(crate::sql::snapshot(&invalid).is_ok());
        }
        assert_eq!(f.headers().await, 2);
        assert!(matches!(
            f.catalog
                .release_derived(mount, &g0.binding.generation_id)
                .await,
            Err(CatalogError::Conflict)
        ));
        f.install(root1.clone()).await;
        let public1 = f
            .catalog
            .lookup(mount, request.parent, &request.name)
            .await
            .unwrap();
        assert_ne!(public0.occurrence_id, public1.occurrence_id);
        assert_eq!(
            f.catalog
                .held_derived_inputs(
                    mount,
                    &[
                        OccurrenceId::ROOT,
                        old.occurrence_id,
                        public0.occurrence_id,
                        public1.occurrence_id
                    ]
                )
                .await
                .unwrap(),
            std::collections::BTreeSet::from([
                g0.binding.generation_id.clone(),
                g1.binding.generation_id.clone()
            ])
        );
        let DirectorySource::Derived { generation_id } = f
            .catalog
            .directory_source(mount, public1.occurrence_id)
            .await
            .unwrap()
        else {
            panic!("new typed source")
        };
        assert_eq!(generation_id, g1.binding.generation_id);
        assert!(matches!(
            f.catalog
                .page(mount, public0.occurrence_id, &first.through, 1)
                .await,
            Err(CatalogError::StaleDirectory)
        ));
        assert!(matches!(
            f.catalog
                .page(mount, public1.occurrence_id, &first.through, 1)
                .await,
            Err(CatalogError::StaleDirectory)
        ));
        let rest = f
            .catalog
            .page_with_generation(
                mount,
                public0.occurrence_id,
                &first.through,
                128,
                Some(&activation),
            )
            .await
            .unwrap();
        assert_eq!(rest.entries.len(), 1);
        assert_eq!(rest.entries[0].parent, public0.occurrence_id);
        let held = f
            .catalog
            .lookup_with_generation(
                mount,
                public0.occurrence_id,
                &f.items["old"],
                Some(&activation),
            )
            .await
            .unwrap();
        assert_eq!(held, old);
        let exact = f
            .catalog
            .attributes_native(mount, old.occurrence_id, old.native_incarnation)
            .await
            .unwrap();
        assert_eq!(
            f.catalog
                .lookup_native(
                    mount,
                    public0.occurrence_id,
                    public0.native_incarnation,
                    &f.items["old"],
                    |_| Ok(true)
                )
                .await
                .unwrap(),
            exact
        );
        assert!(matches!(
            f.catalog
                .lookup_native(
                    mount,
                    public0.occurrence_id,
                    public0.native_incarnation,
                    &f.items["old"],
                    |_| Ok(false)
                )
                .await,
            Err(CatalogError::StaleDirectory)
        ));
        let current = f
            .catalog
            .lookup_native(
                mount,
                public1.occurrence_id,
                public1.native_incarnation,
                &f.items["old"],
                |_| Ok(false),
            )
            .await
            .unwrap();
        assert_eq!(current.entry.file.as_ref(), Some(&f.new));
        assert_eq!(current.parent_file_id, public1.file_id);
        assert_eq!(
            f.catalog
                .attributes_native(mount, held.occurrence_id, held.native_incarnation)
                .await
                .unwrap()
                .parent_file_id,
            public0.file_id
        );
        assert_eq!(
            f.catalog
                .lookup(mount, public1.occurrence_id, &f.items["old"])
                .await
                .unwrap()
                .file
                .as_ref(),
            Some(&f.new)
        );
        assert!(matches!(
            f.catalog
                .lookup(mount, public1.occurrence_id, &f.items["new"])
                .await,
            Err(CatalogError::NotFound)
        ));
        f.catalog
            .lookup(mount, public1.occurrence_id, &added)
            .await
            .unwrap();
        f.retire(&g0.binding.generation_id).await;
        assert_eq!(f.headers().await, 1);
        assert!(matches!(
            f.catalog
                .attributes_native(mount, old.occurrence_id, old.native_incarnation)
                .await,
            Err(CatalogError::NotFound)
        ));
        assert_eq!(reader.read_at(0, f.old.size).unwrap().as_ref(), OLD);
        drop(reader);
        assert!(
            f.catalog
                .generation_files(mount, OccurrenceId(0))
                .await
                .unwrap()
                .is_empty(),
            "derived files never enter frozen eager pin discovery"
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn materialized_799_800_801_800_pages_and_failed_candidate_keep_current() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let f = Materialized::open().await;
        for start in (0..797).step_by(100) {
            f.mutate(
                &(start..std::cmp::min(start + 100, 797))
                    .map(|n| {
                        create(
                            &format!("unit-{n}"),
                            ItemContentKind::File,
                            Some(f.old.clone()),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
            .await;
        }
        let request = f.request(&id(), false);
        let (mut current, mut root) = f.prepare(&request).await;
        f.install(root.clone()).await;
        assert_eq!(f.count(&root.root).await, 799);
        let stable = root.root.file_id;
        let mut extra: Vec<String> = Vec::new();
        for count in [800, 801, 800] {
            if count == 800 && extra.len() == 2 {
                f.mutate(&[ItemMutation::Delete {
                    item: reference(extra.last().unwrap()),
                }])
                .await;
            } else {
                extra.push(
                    f.mutate(&[create(
                        &format!("extra-{count}"),
                        ItemContentKind::File,
                        Some(f.old.clone()),
                    )])
                    .await
                    .created_items[&format!("extra-{count}")]
                        .clone(),
                );
            }
            f.catalog.dirty_derived(&f.config.mount_id).await.unwrap();
            let bad = f
                .catalog
                .begin_derived(&f.config.mount_id, &request)
                .await
                .unwrap();
            let mut invalid = bad.binding.plan.clone();
            invalid.digest = "2".repeat(64);
            assert!(matches!(
                f.catalog
                    .complete_derived(&f.config.mount_id, &bad.binding, &invalid)
                    .await,
                Err(CatalogError::Conflict)
            ));
            assert_eq!(
                f.count(&root.root).await,
                if count == 800 && extra.len() == 2 {
                    801
                } else {
                    count - 1
                }
            );
            f.retire(&bad.binding.generation_id).await;
            assert_eq!(f.headers().await, 1);
            let (next, new_root) = f.prepare(&request).await;
            f.install(new_root.clone()).await;
            assert_eq!(new_root.root.file_id, stable);
            f.retire(&current.binding.generation_id).await;
            current = next;
            root = new_root;
            assert_eq!(f.count(&root.root).await, count);
        }
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn materialized_descendants_reopen_without_the_product_adapter() {
    tokio::time::timeout(WAIT, async {
        let mut f = Materialized::open().await;
        let mut request = f.request(&id(), true);
        // A real persisted plan exceeds the ordinary 16 KiB receipt codec.
        // Only derived records use the separately bounded plan envelope.
        request.plan.bytes = vec![255; 20 * 1024];
        let (saved, root) = f.prepare(&request).await;
        f.install(root.clone()).await;
        let page1 = f
            .catalog
            .page(&f.config.mount_id, root.root.occurrence_id, "", 128)
            .await
            .unwrap();
        let page2 = f
            .catalog
            .page(
                &f.config.mount_id,
                root.root.occurrence_id,
                &page1.through,
                128,
            )
            .await
            .unwrap();
        assert_eq!(page1.entries.len() + page2.entries.len(), 130);
        for entry in page1.entries.iter().chain(&page2.entries) {
            let DirectorySource::Derived { generation_id } = f
                .catalog
                .directory_source(&f.config.mount_id, entry.occurrence_id)
                .await
                .unwrap()
            else {
                panic!("typed derived source");
            };
            assert_eq!(generation_id, saved.binding.generation_id);
        }
        assert_eq!(
            f.headers().await,
            1,
            "130 directories consume one durable owner"
        );
        let reopened = CatalogStore::open(&f.store).await.unwrap();
        f.catalog = reopened;
        assert_eq!(
            f.catalog
                .derived_generations(&f.config.mount_id)
                .await
                .unwrap()[0]
                .binding,
            saved.binding
        );
        f.catalog
            .page(&f.config.mount_id, page2.entries[0].occurrence_id, "", 128)
            .await
            .unwrap();
        assert_eq!(f.headers().await, 1);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn idle_dirty_derived_and_refresh_work_check_avoid_noop_writes_and_detect_dirty_or_candidates()
 {
    tokio::time::timeout(WAIT, async {
        let f = Materialized::open().await;
        let mut request = f.request(&id(), false);
        request.plan.bytes = vec![42; 24 * 1024];
        let (_saved, root) = f.prepare(&request).await;
        f.install(root).await;

        assert!(
            !f.catalog
                .has_derived_refresh_work(&f.config.mount_id)
                .await
                .unwrap()
        );
        // Clean steady-state dirty_derived must not rewrite the large plan row into SQLite WAL.
        let wal = f._dir.path().join("catalog.sqlite-wal");
        f.catalog.dirty_derived(&f.config.mount_id).await.unwrap();
        let wal_before = std::fs::metadata(&wal).expect("wal file exists").len();
        assert!(wal_before > 0);
        for _ in 0..16 {
            f.catalog.dirty_derived(&f.config.mount_id).await.unwrap();
            assert!(
                !f.catalog
                    .has_derived_refresh_work(&f.config.mount_id)
                    .await
                    .unwrap()
            );
        }
        let wal_after = std::fs::metadata(&wal).expect("wal file exists").len();
        assert_eq!(
            wal_after, wal_before,
            "idle dirty_derived must not emit SQLite WAL writes"
        );

        // A real graph mutation advances head: dirty_derived marks current dirty and work check turns true.
        f.mutate(&[create(
            "dirty-trigger",
            ItemContentKind::File,
            Some(f.old.clone()),
        )])
        .await;
        f.catalog.dirty_derived(&f.config.mount_id).await.unwrap();
        assert!(
            f.catalog
                .has_derived_refresh_work(&f.config.mount_id)
                .await
                .unwrap()
        );

        // Once caught up, a preparing candidate also triggers has_derived_refresh_work.
        let (_next, next_root) = f.prepare(&request).await;
        f.install(next_root).await;
        assert!(
            !f.catalog
                .has_derived_refresh_work(&f.config.mount_id)
                .await
                .unwrap()
        );
        let preparing = f
            .catalog
            .begin_derived(&f.config.mount_id, &request)
            .await
            .unwrap();
        assert!(
            f.catalog
                .has_derived_refresh_work(&f.config.mount_id)
                .await
                .unwrap()
        );
        f.retire(&preparing.binding.generation_id).await;
        assert!(
            !f.catalog
                .has_derived_refresh_work(&f.config.mount_id)
                .await
                .unwrap()
        );
        f.close().await;
    })
    .await
    .unwrap();
}
