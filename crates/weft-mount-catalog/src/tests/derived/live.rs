use super::*;
use crate::{LiveChangeKind, NativePageRequest, entities::entry};
use std::collections::BTreeSet;

struct LiveFiles(Arc<dyn DerivedNamespace>);
impl DerivedNamespace for LiveFiles {
    fn live_directories(&self, _: &DerivedPlan) -> bool {
        true
    }

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        self.0.prepare(plan, input)
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        // Preserve the first day and append another day with the second generation.
        if directory == &binding.plan.root {
            let days = if binding.plan.digest.starts_with('2') {
                &["2026-12-03", "2026-12-04"][..]
            } else {
                &["2026-12-03"][..]
            };
            return Box::pin(async move {
                Ok(DerivedPage {
                    entries: days
                        .iter()
                        .map(|name| DerivedEntry {
                            identity: name.as_bytes().to_vec(),
                            name: (*name).into(),
                            target: DerivedTarget::Directory(DerivedDirectory {
                                key: name.as_bytes().to_vec(),
                            }),
                        })
                        .collect(),
                    through: String::new(),
                    has_more: false,
                })
            });
        }
        if directory.key.starts_with(b"2026-") && !directory.key.contains(&b'/') {
            return Box::pin(async move {
                let mut key = directory.key.clone();
                key.extend_from_slice(b"/video");
                Ok(DerivedPage {
                    entries: vec![DerivedEntry {
                        identity: key.clone(),
                        name: "video".into(),
                        target: DerivedTarget::Directory(DerivedDirectory { key }),
                    }],
                    through: String::new(),
                    has_more: false,
                })
            });
        }
        self.0.page(binding, directory, after, limit)
    }
}

async fn refresh(
    fixture: &Materialized,
    request: &DerivedMount,
    previous: EntryStamp,
    expected: &[(&Entry, &str, LiveChangeKind)],
) -> Entry {
    let (_, next) = fixture.prepare(request).await;
    let switch = GenerationSwitch {
        operation_id: id(),
        next,
        expected: Some(previous),
    };
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;
    let held = expected
        .iter()
        .map(|(parent, _, _)| parent.occurrence_id)
        .collect::<BTreeSet<_>>();
    let held = held.into_iter().collect::<Vec<_>>();
    let changes = catalog.live_changes(&switch, &held).await.unwrap();
    assert_eq!(changes.len(), expected.len());
    let deferred = catalog.defer_live_changes(mount, &changes).unwrap();
    catalog.publish_live_derived(&switch).await.unwrap();
    assert_eq!(catalog.deferred_live_generations(mount).len(), 1);
    for (offset, (parent, name, kind)) in expected.iter().enumerate() {
        let change = changes
            .iter()
            .find(|change| {
                change.member.entry.parent == parent.occurrence_id
                    && change.member.entry.name == *name
            })
            .unwrap();
        assert_eq!(change.kind, *kind);
        assert_eq!(change.member.entry.name, *name);
        assert_eq!(change.member.parent_file_id, parent.file_id);
        assert_eq!(
            change.ancestors.last(),
            Some(&(parent.name.clone(), parent.file_id))
        );

        let prior = child(catalog, mount, parent, name).await;
        catalog.reveal_live_change(mount, change).unwrap();
        let current = child(catalog, mount, parent, name).await;
        let (_, _, input) = catalog
            .begin_directory_native(
                mount,
                parent.occurrence_id,
                parent.native_incarnation,
                |_| Ok(true),
            )
            .await
            .unwrap()
            .unwrap();
        let more_names = expected[offset + 1..]
            .iter()
            .any(|(remaining, _, _)| remaining.occurrence_id == parent.occurrence_id);
        assert_eq!(
            input.as_str(),
            if more_names {
                change.previous_generation.as_str()
            } else {
                switch.next.generation_id.as_str()
            }
        );
        match kind {
            LiveChangeKind::Addition => {
                assert!(matches!(prior, Err(CatalogError::NotFound)));
                assert_eq!(current.unwrap(), change.member.entry);
            }
            LiveChangeKind::Removal => {
                assert_eq!(prior.unwrap(), change.member.entry);
                assert!(matches!(current, Err(CatalogError::NotFound)));
            }
        }
    }
    assert!(catalog.deferred_live_generations(mount).is_empty());
    drop(deferred);
    catalog
        .applied_lookup(mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap()
        .unwrap()
}

async fn child(
    catalog: &CatalogStore,
    mount: &str,
    dir: &Entry,
    name: &str,
) -> CatalogResult<Entry> {
    Ok(catalog
        .lookup_native(
            mount,
            dir.occurrence_id,
            dir.native_incarnation,
            name,
            |seen| {
                assert_eq!(seen.occurrence_id, dir.occurrence_id);
                assert_eq!(seen.file_id, dir.file_id);
                Ok(true)
            },
        )
        .await?
        .entry)
}

async fn page(
    catalog: &CatalogStore,
    mount: &str,
    dir: &Entry,
    after: &str,
    generation: Option<&str>,
) -> NativeDirectoryPage {
    let (page, dots) = catalog
        .live_directory_page(
            mount,
            NativePageRequest {
                directory: dir.occurrence_id,
                native_incarnation: dir.native_incarnation,
                after,
                limit: 1,
                has_lease: generation.is_some(),
            },
            generation,
            true,
            dir.file_id,
        )
        .await
        .unwrap();
    let (current, parent) = dots.unwrap();
    assert_eq!(current.entry.occurrence_id, dir.occurrence_id);
    assert_eq!(parent.entry.occurrence_id, dir.parent);
    assert!(
        page.entries
            .iter()
            .all(|row| row.entry.parent == dir.occurrence_id)
    );
    page
}

#[tokio::test]
async fn live_date_directories_follow_successive_commits_and_keep_old_page_and_bytes() {
    let mut fixture = Materialized::open().await;
    let adapter = Arc::new(LiveFiles(
        fixture.catalog.derived_namespace.clone().unwrap(),
    ));
    fixture.catalog = fixture
        .catalog
        .with_derived_namespace(Some(adapter.clone()));
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;
    let mut request = fixture.request(&id(), false);

    let (first, root) = fixture.prepare(&request).await;
    fixture.install(root).await;
    catalog.register_live_derived(mount).await.unwrap();
    let anchor = catalog
        .applied_lookup(mount, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap()
        .unwrap();
    let date = child(catalog, mount, &anchor, "2026-12-03").await.unwrap();
    let video = child(catalog, mount, &date, "video").await.unwrap();
    let (held, lease, input_generation) = catalog
        .begin_directory_native(mount, video.occurrence_id, video.native_incarnation, |_| {
            Ok(true)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(held.occurrence_id, video.occurrence_id);
    assert_eq!(lease, first.binding.generation_id);
    assert_eq!(input_generation, lease);
    let initial = page(catalog, mount, &video, "", Some(&lease)).await;
    assert!(initial.has_more);
    let first_file = initial.entries[0].entry.clone();
    let old_bytes = first_file.file.clone().unwrap();
    let mut previous = anchor.clone();

    request.plan.digest = "2".repeat(64);
    let mut appended = Vec::new();
    for name in ["second", "third"] {
        let mut contents = vec![create(
            name,
            ItemContentKind::File,
            Some(fixture.new.clone()),
        )];
        if name == "second" {
            contents.push(create(
                "coalesced",
                ItemContentKind::File,
                Some(fixture.new.clone()),
            ));
        }
        let result = fixture.mutate(&contents).await;
        let member = result.created_items[name].clone();
        let mut expected = vec![(&video, member.as_str(), LiveChangeKind::Addition)];
        if let Some(coalesced) = result.created_items.get("coalesced") {
            expected.push((&video, coalesced, LiveChangeKind::Addition));
            appended.push(coalesced.clone());
        }
        if name == "second" {
            expected.push((&anchor, "2026-12-04", LiveChangeKind::Addition));
        }
        previous = refresh(&fixture, &request, previous.stamp(), &expected).await;
        assert_eq!(previous.occurrence_id, anchor.occurrence_id);
        assert_eq!(previous.native_incarnation, anchor.native_incarnation);
        let date_again = child(catalog, mount, &anchor, "2026-12-03").await.unwrap();
        let video_again = child(catalog, mount, &date_again, "video").await.unwrap();
        assert_eq!(date_again.occurrence_id, date.occurrence_id);
        assert_eq!(video_again.occurrence_id, video.occurrence_id);
        assert_eq!(video_again.native_incarnation, video.native_incarnation);
        let newly_read = child(catalog, mount, &video, &member).await.unwrap();
        assert_eq!(newly_read.file, Some(fixture.new.clone()));
        appended.push(member);
    }

    let next_day = child(catalog, mount, &anchor, "2026-12-04").await.unwrap();
    assert_eq!(next_day.parent, anchor.occurrence_id);
    let old_second = page(catalog, mount, &video, &initial.through, Some(&lease)).await;
    assert!(!old_second.has_more);
    assert!(
        appended
            .iter()
            .all(|added| old_second.entries[0].entry.name != *added)
    );
    let exact = catalog
        .attributes_native(
            mount,
            first_file.occurrence_id,
            first_file.native_incarnation,
        )
        .await
        .unwrap();
    assert_eq!(exact.entry.file, Some(old_bytes));
    let original = child(catalog, mount, &video, &appended[0]).await.unwrap();
    let affected = &appended[..2];
    fixture
        .mutate(
            &affected
                .iter()
                .map(|member| ItemMutation::RemoveType {
                    item: ItemRef::Id(member.clone()),
                    type_id: "weft:file".into(),
                })
                .collect::<Vec<_>>(),
        )
        .await;
    let removed = affected
        .iter()
        .map(|name| (&video, name.as_str(), LiveChangeKind::Removal))
        .collect::<Vec<_>>();
    previous = refresh(&fixture, &request, previous.stamp(), &removed).await;
    assert!(matches!(
        child(catalog, mount, &video, &appended[0]).await,
        Err(CatalogError::NotFound)
    ));
    fixture
        .mutate(
            &affected
                .iter()
                .map(|member| ItemMutation::AddType {
                    item: ItemRef::Id(member.clone()),
                    type_id: "weft:file".into(),
                })
                .collect::<Vec<_>>(),
        )
        .await;
    let restored_names = affected
        .iter()
        .map(|name| (&video, name.as_str(), LiveChangeKind::Addition))
        .collect::<Vec<_>>();
    refresh(&fixture, &request, previous.stamp(), &restored_names).await;
    let restored = child(catalog, mount, &video, &appended[0]).await.unwrap();
    assert_eq!(restored.file_id, original.file_id);
    assert_eq!(restored.file, original.file);
    assert_eq!(
        entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.eq(anchor.occurrence_id.0 as i64))
            .count(fixture.store.connection())
            .await
            .unwrap(),
        1
    );

    let reopened = CatalogStore::open(&fixture.store)
        .await
        .unwrap()
        .with_derived_namespace(Some(adapter));
    reopened.register_live_derived(mount).await.unwrap();
    let reopened_date = child(&reopened, mount, &anchor, "2026-12-03")
        .await
        .unwrap();
    let reopened_video = child(&reopened, mount, &reopened_date, "video")
        .await
        .unwrap();
    for member in appended {
        assert_eq!(
            child(&reopened, mount, &reopened_video, &member)
                .await
                .unwrap()
                .file,
            Some(fixture.new.clone())
        );
    }
    drop(reopened);
    fixture.close().await;
}
