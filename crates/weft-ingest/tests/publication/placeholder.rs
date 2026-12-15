use super::*;

#[tokio::test]
async fn only_unchanged_existing_files_can_refine_a_placeholder_in_either_placement() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    let root = SourceTarget {
        id: request.source.clone(),
        name: request.name.clone(),
        directory: true,
        version: "v1".into(),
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
        name: "part.1.bin".into(),
        directory: false,
        size: Some(4),
        ..root.clone()
    };
    let key = asset.key();
    let list = async |claim: &JobClaim, parent: &SourceTarget, targets: &[SourceTarget]| {
        jobs.record_page(
            claim,
            &parent.key(),
            &[],
            DiscoveryPage {
                targets,
                ..Default::default()
            },
        )
        .await
    };
    let begin = async || {
        let r = next(&request);
        jobs.submit(r.clone()).await.unwrap();
        let claim = jobs
            .claim(&r.key, &r.target_node, "worker", 60_000)
            .await
            .unwrap();
        jobs.record_root(&claim, root.clone()).await.unwrap();
        folder(&store, &jobs, &claim, &root.key()).await;
        claim
    };
    let discover = async |name: &str, alias: &str, version: &str, descriptor: ItemFile| {
        let claim = begin().await;
        let source = SourceTarget {
            name: name.into(),
            version: version.into(),
            ..asset.clone()
        };
        list(&claim, &root, &[source.clone(), other.clone()])
            .await
            .unwrap();
        folder(&store, &jobs, &claim, &other.key()).await;
        list(
            &claim,
            &other,
            &[SourceTarget {
                name: alias.into(),
                ..source
            }],
        )
        .await
        .unwrap();
        stage_descriptor(&jobs, &claim, &key, descriptor).await;
        claim
    };
    let publish = async |claim: &JobClaim| publish_job_target(&store, claim, &key).await;
    let original = discover(&asset.name, "alias.bin", "v1", file(b"data")).await;
    let race = discover("part.1.mp4", "alias.mp4", "v1", file(b"data")).await;
    let alias_race = discover(&asset.name, "alias.mp4", "v1", file(b"data")).await;
    let created = publish(&original).await.unwrap();
    let parent = jobs
        .next_placement(&original.snapshot().request.key)
        .await
        .unwrap()
        .unwrap()
        .parent_item_id;
    let place = async |claim: &JobClaim| publish_job_placement(&store, claim, &parent, &key).await;
    let extra = place(&original).await.unwrap().unwrap();
    jobs.complete(&original).await.unwrap();
    let id = &created.object.item_id;
    let entries = store
        .item_parents(&request.space, id, "", 10)
        .await
        .unwrap();
    assert_eq!(entries.entries.len(), 2);
    let before = store.item_state(&request.space).await.unwrap();

    // Both competitors pinned Absent. Even an Unchanged receipt for the
    // primary name cannot authorize a different additional placement name.
    assert!(matches!(publish(&race).await, Err(JobError::Conflict)));
    assert_eq!(
        publish(&alias_race).await.unwrap().effect,
        PublicationEffect::Unchanged
    );
    assert!(matches!(place(&alias_race).await, Err(JobError::Conflict)));

    let retry = discover("part.1.mp4", "alias.jpg", "v1", file(b"data")).await;
    let receipt = publish(&retry).await.unwrap();
    assert_eq!(receipt.effect, PublicationEffect::Unchanged);
    assert_eq!(receipt.object, created.object);
    assert!(receipt.item_receipt.is_none());
    let reused = place(&retry).await.unwrap().unwrap();
    assert_eq!(reused.edge_id, extra.edge_id);
    assert!(!reused.created && reused.item_receipt.is_none());
    assert_eq!(publish(&retry).await.unwrap(), receipt);
    assert_eq!(place(&retry).await.unwrap(), Some(reused));
    jobs.complete(&retry).await.unwrap();
    assert_eq!(
        store
            .item_parents(&request.space, id, "", 10)
            .await
            .unwrap(),
        entries
    );

    for (name, version) in [
        ("different.mp4", "v1"),
        ("part.1.mp4", "v2"),
        ("part.1.", "v1"),
        ("part.1.BIN", "v1"),
        ("part.1.tar.gz", "v1"),
        ("part.1.mp4?", "v1"),
    ] {
        let bad = discover(name, "alias.bin", version, file(b"data")).await;
        assert!(
            matches!(publish(&bad).await, Err(JobError::Conflict)),
            "{name} {version}"
        );
    }
    for descriptor in [
        file(b"diff"),
        ItemFile {
            media_type: "video/mp4".into(),
            ..file(b"data")
        },
    ] {
        let bad = discover("part.1.mp4", "alias.bin", "v1", descriptor).await;
        assert!(matches!(publish(&bad).await, Err(JobError::SourceChanged)));
    }
    let bad = begin().await;
    let refined = SourceTarget {
        name: "part.1.mp4".into(),
        ..asset.clone()
    };
    assert!(matches!(
        list(&bad, &root, &[asset.clone(), refined.clone()]).await,
        Err(JobError::SourceChanged)
    ));
    let unresolved = SourceTarget {
        version: String::new(),
        ..refined
    };
    list(&bad, &root, std::slice::from_ref(&unresolved))
        .await
        .unwrap();
    assert!(matches!(
        jobs.resolved(&bad, &key, unresolved).await,
        Err(JobError::Invalid(_))
    ));
    assert_eq!(store.item_state(&request.space).await.unwrap(), before);
    assert_eq!(
        jobs.publication_object(&created.object.reference)
            .await
            .unwrap(),
        Some(created.object.clone())
    );

    // Updating just the version is enough to keep the additional name strict.
    let updated = discover(&asset.name, "alias.mp4", "v2", file(b"data")).await;
    assert_eq!(
        publish(&updated).await.unwrap().effect,
        PublicationEffect::Updated
    );
    assert!(matches!(place(&updated).await, Err(JobError::Conflict)));

    // A user renaming the Entry to the proposed label still breaks the baseline.
    let edited = discover("part.1.mp4", "alias.mp4", "v2", file(b"data")).await;
    publish(&edited).await.unwrap();
    mutate(
        &store,
        &request.space,
        ItemMutation::SetEdgeName {
            edge_id: extra.edge_id,
            name: "alias.mp4".into(),
        },
    )
    .await;
    assert!(matches!(place(&edited).await, Err(JobError::Conflict)));
    let deleted = discover("part.1.mp4", "alias.mp4", "v2", file(b"data")).await;
    mutate(
        &store,
        &request.space,
        ItemMutation::Delete {
            item: ItemRef::Id(id.clone()),
        },
    )
    .await;
    assert!(matches!(publish(&deleted).await, Err(JobError::Conflict)));
    store.close().await.unwrap();
}

#[tokio::test]
async fn concrete_extensions_and_missing_stems_stay_strict() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let mut r = request(&store).await;
    r.parent_item_id = Some(
        mutate(
            &store,
            &r.space,
            ItemMutation::Create {
                temp_id: "parent".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Parent".into(),
                properties: Default::default(),
                file: None,
            },
        )
        .await
        .created_items["parent"]
            .clone(),
    );
    let jobs = JobStore::new(&store);
    for (old, proposed) in [
        ("part.mov", "part.mp4"),
        ("part.mp4", "part.bin"),
        (".bin", ".mp4"),
        ("part..bin", "part..mp4"),
    ] {
        let mut original = next(&r);
        original.source = old.into();
        original.name = old.into();
        let (first, target) = prepare(&store, &original, "v1", b"data").await;
        publish_job_target(&store, &first, &target.key)
            .await
            .unwrap();
        jobs.complete(&first).await.unwrap();
        let mut changed = next(&original);
        changed.name = proposed.into();
        let (retry, _) = prepare(&store, &changed, "v1", b"data").await;
        assert!(
            matches!(
                publish_job_target(&store, &retry, &target.key).await,
                Err(JobError::Conflict)
            ),
            "{old} to {proposed}"
        );
    }
    store.close().await.unwrap();
}
