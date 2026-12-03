use super::*;
use std::time::Duration;
use weft_storage::sea_orm::TransactionTrait;

fn property(item: &str, key: &str, value: Option<&str>) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(item.to_owned()),
        key: key.to_owned(),
        value: value.map(Into::into),
    }
}

// Hold a real editor's transaction on one pool while the publisher on the
// other pool tries to commit. Its final comparison must see the committed edit.
async fn publish_during_edit(
    store: &Store,
    editor: &Store,
    claim: &JobClaim,
    target: &str,
    edit: ItemMutation,
) -> JobResult<PublicationReceipt> {
    let tx = editor.connection().begin().await.unwrap();
    let space = &claim.snapshot().request.space;
    assert!(
        weft_storage::file_lifecycle::lock_metadata_shared(&tx)
            .await
            .is_ok(),
        "editor must hold the shared file-reference lock"
    );
    let state = publication::publication_state(&tx, space).await.unwrap();
    let (_, committed) = editor
        .item_mutate_for_publish(
            &tx,
            space,
            &uuid::Uuid::now_v7().to_string(),
            &state.applied_version,
            &[edit],
        )
        .await
        .unwrap();
    let publishing = publish_job_target(store, claim, target);
    tokio::pin!(publishing);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut publishing)
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    editor.publish_committed_items(space, committed);
    publishing.await
}

async fn revisions(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let editor = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let r = request(&store).await;
    let (first_claim, target) = prepare(&store, &r, "v1", b"one!").await;
    let first = publish_job_target(&store, &first_claim, &target.key)
        .await
        .unwrap();
    jobs.complete(&first_claim).await.unwrap();
    let id = &first.object.item_id;
    // Initial file creation currently uses empty properties. Seed a persisted
    // baseline with an owned key to exercise the supported stored representation.
    let owned = "publisher:setting";
    mutate(&editor, &r.space, property(id, owned, Some("fixed"))).await;
    let baseline = store.item_get(&r.space, id).await.unwrap().unwrap();
    let reference = &first.object.reference;
    let affected = store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_publication_object"))
                .value(
                    Alias::new("baseline"),
                    serde_json::to_vec(&baseline).unwrap(),
                )
                .and_where(Expr::col(Alias::new("namespace")).eq(&reference.namespace))
                .and_where(
                    Expr::col(Alias::new("publication_scope")).eq(&reference.publication_scope),
                )
                .and_where(Expr::col(Alias::new("target_key")).eq(&reference.target_key)),
        )
        .await
        .unwrap();
    assert_eq!(affected.rows_affected(), 1);
    let key = "application:annotation";
    mutate(
        &editor,
        &r.space,
        property(id, key, Some("initial projection")),
    )
    .await;

    for (revision, version, bytes, annotation) in [
        (2, "v2", b"two!", "  [\"second\", \"µ\"]\n"),
        (3, "v3", b"tri!", "{\"raw\": \"third\", \"n\":1.0} "),
    ] {
        let (claim, t) = prepare(&store, &next(&r), version, bytes).await;
        let receipt = publish_during_edit(
            &store,
            &editor,
            &claim,
            &t.key,
            property(id, key, Some(annotation)),
        )
        .await
        .unwrap();
        assert_eq!(receipt.effect, PublicationEffect::Updated);
        assert_eq!(receipt.object.revision, revision);
        assert_eq!(&receipt.object.item_id, id);
        assert_eq!(receipt.object.source_version, version);
        assert_eq!(receipt.object.file, Some(file(bytes)));
        let live = store.item_get(&r.space, id).await.unwrap().unwrap();
        assert_eq!(live.summary.file, receipt.object.file);
        assert_eq!(live.properties[key].as_str(), Some(annotation));
        assert_eq!(
            store
                .item_local_file(&r.space, id)
                .await
                .unwrap()
                .unwrap()
                .hash,
            file(bytes).hash
        );
        assert_eq!(
            publish_job_target(&store, &claim, &t.key).await.unwrap(),
            receipt
        );
        jobs.complete(&claim).await.unwrap();
    }

    // The same interleaving must detect a change to any protected field.
    let (claim, t) = prepare(&store, &next(&r), "v4", b"four").await;
    for replacement in [Some("changed"), None] {
        assert!(matches!(
            publish_during_edit(
                &store,
                &editor,
                &claim,
                &t.key,
                property(id, owned, replacement)
            )
            .await,
            Err(JobError::Conflict)
        ));
        let item = editor.item_get(&r.space, id).await.unwrap().unwrap();
        assert_eq!(
            item.properties.get(owned).and_then(|v| v.as_str()),
            replacement
        );
        mutate(&editor, &r.space, property(id, owned, Some("fixed"))).await;
    }
    assert!(matches!(
        publish_during_edit(
            &store,
            &editor,
            &claim,
            &t.key,
            ItemMutation::SetTitle {
                item: ItemRef::Id(id.clone()),
                title: "edited".into()
            },
        )
        .await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        editor
            .item_get(&r.space, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "edited"
    );
    mutate(
        &editor,
        &r.space,
        ItemMutation::SetTitle {
            item: ItemRef::Id(id.clone()),
            title: r.name.clone(),
        },
    )
    .await;
    let user_file = file(b"mine");
    assert!(matches!(
        publish_during_edit(
            &store,
            &editor,
            &claim,
            &t.key,
            ItemMutation::SetFile {
                item: ItemRef::Id(id.clone()),
                file: user_file.clone()
            },
        )
        .await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        store
            .item_get(&r.space, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(user_file)
    );
    assert!(
        jobs.target(&claim.snapshot().request.key, &t.key)
            .await
            .unwrap()
            .publication
            .is_none()
    );
    assert_eq!(
        jobs.publication_object(&first.object.reference)
            .await
            .unwrap()
            .unwrap()
            .revision,
        3
    );
    assert_eq!(
        jobs.target(&r.key, &target.key).await.unwrap().publication,
        Some(first)
    );
    jobs.pause(&claim).await.unwrap();
    store.close().await.unwrap();
    editor.close().await.unwrap();
}

#[tokio::test]
async fn file_revisions_preserve_additional_properties_and_guard_concurrent_edits() {
    let dir = tempfile::tempdir().unwrap();
    revisions(&format!(
        "sqlite:{}",
        dir.path().join("revisions.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL fixture"]
async fn postgres_file_revisions_preserve_additional_properties_and_guard_concurrent_edits() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    fixture_store::migrate(&url).await.unwrap();
    revisions(&url).await;
    placements(&url).await;
}

async fn placements(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let r = request(&store).await;
    jobs.submit(r.clone()).await.unwrap();
    let claim = jobs
        .claim(&r.key, &r.target_node, "worker", 60_000)
        .await
        .unwrap();
    let root = SourceTarget {
        id: r.source.clone(),
        name: r.name.clone(),
        version: "v1".into(),
        directory: true,
        size: None,
        public_metadata: vec![],
    };
    let other = SourceTarget {
        id: "other".into(),
        name: "Other".into(),
        ..root.clone()
    };
    let asset = SourceTarget {
        id: "asset".into(),
        name: "Asset".into(),
        directory: false,
        size: Some(4),
        ..root.clone()
    };
    jobs.record_root(&claim, root.clone()).await.unwrap();
    folder(&store, &jobs, &claim, &root.key()).await;
    jobs.record_page(
        &claim,
        &root.key(),
        &[],
        DiscoveryPage {
            targets: &[asset.clone(), other.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    folder(&store, &jobs, &claim, &other.key()).await;
    jobs.record_page(
        &claim,
        &other.key(),
        &[],
        DiscoveryPage {
            targets: std::slice::from_ref(&asset),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let key = asset.key();
    stage_file(&jobs, &claim, &key, b"one!").await;
    let first = publish_job_target(&store, &claim, &key).await.unwrap();
    let id = &first.object.item_id;
    mutate(
        &store,
        &r.space,
        property(id, "application:label", Some("keep")),
    )
    .await;
    let pending = jobs.next_placement(&r.key).await.unwrap().unwrap();
    let placement = publish_job_placement(&store, &claim, &pending.parent_item_id, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&placement.item_id, id);
    assert!(placement.created);

    // Another job pins the very same object and previously published Entry.
    let mut next = next(&r);
    next.source = asset.id;
    next.name = asset.name;
    next.parent_item_id = Some(pending.parent_item_id.clone());
    let (other_claim, t) = prepare(&store, &next, "v2", b"two!").await;
    mutate(
        &store,
        &r.space,
        ItemMutation::SetEdgeName {
            edge_id: placement.edge_id.clone(),
            name: "moved".into(),
        },
    )
    .await;
    assert!(matches!(
        publish_job_target(&store, &other_claim, &t.key).await,
        Err(JobError::Conflict)
    ));
    mutate(
        &store,
        &r.space,
        ItemMutation::SetEdgeName {
            edge_id: placement.edge_id.clone(),
            name: next.name.clone(),
        },
    )
    .await;
    let update = publish_job_target(&store, &other_claim, &t.key)
        .await
        .unwrap();
    assert_eq!(&update.object.item_id, id);
    assert_eq!(update.object.revision, 2);
    assert_eq!(
        jobs.target(&next.key, &key).await.unwrap().edge_id.as_ref(),
        Some(&placement.edge_id)
    );
    assert_eq!(
        store
            .item_get(&r.space, id)
            .await
            .unwrap()
            .unwrap()
            .properties["application:label"],
        "keep"
    );
    assert_eq!(
        publish_job_placement(&store, &claim, &pending.parent_item_id, &key)
            .await
            .unwrap(),
        Some(placement)
    );
    assert_eq!(
        publish_job_target(&store, &claim, &key).await.unwrap(),
        first
    );
    jobs.complete(&other_claim).await.unwrap();
    jobs.complete(&claim).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn file_properties_survive_additional_placement_and_entry_edits_still_conflict() {
    let dir = tempfile::tempdir().unwrap();
    placements(&format!(
        "sqlite:{}",
        dir.path().join("placements.db").display()
    ))
    .await;
}
