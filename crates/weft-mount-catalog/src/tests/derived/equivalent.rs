use super::*;

#[tokio::test]
async fn equivalent_refresh_preserves_public_root_and_member_across_pages() {
    let f = Materialized::open().await;
    let request = f.request(&id(), true);
    let mount = &f.config.mount_id;
    let (previous, initial) = f.prepare(&request).await;
    f.install(initial.clone()).await;
    let public = f
        .catalog
        .lookup(mount, request.parent, &request.name)
        .await
        .unwrap();
    let directory = f
        .catalog
        .lookup(mount, public.occurrence_id, "group-129")
        .await
        .unwrap();
    let retained = f
        .catalog
        .lookup(mount, directory.occurrence_id, &f.items["old"])
        .await
        .unwrap();

    f.mutate(&[ItemMutation::SetTitle {
        item: reference(&f.items["old"]),
        title: "a title not rendered by the fixture".into(),
    }])
    .await;
    let (refreshed, candidate) = f.prepare(&request).await;
    assert!(
        refreshed.binding.input.version.change_head > previous.binding.input.version.change_head
    );
    assert_ne!(candidate.root.occurrence_id, initial.root.occurrence_id);
    let latest = f
        .mutate(&[ItemMutation::SetTitle {
            item: reference(&f.items["old"]),
            title: "another title after sealing".into(),
        }])
        .await
        .state
        .change_head;
    assert!(latest > refreshed.binding.input.version.change_head);
    assert!(
        f.catalog
            .discard_equivalent_derived(&previous.binding, &candidate, &|| Ok(()))
            .await
            .unwrap()
    );

    assert_eq!(
        f.catalog
            .lookup(mount, request.parent, &request.name)
            .await
            .unwrap(),
        public,
    );
    assert_eq!(
        f.catalog
            .lookup(mount, directory.occurrence_id, &f.items["old"])
            .await
            .unwrap(),
        retained,
    );
    let rows = f.catalog.derived_generations(mount).await.unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        if row.binding.generation_id == initial.generation_id {
            assert_eq!(row.phase, DerivedPhase::Current);
            assert_eq!(row.binding.input, refreshed.binding.input);
            assert_eq!(row.binding.plan, refreshed.binding.plan);
            assert_eq!(row.dirty.through, latest);
        } else {
            assert_eq!(row.binding.generation_id, candidate.generation_id);
            assert_eq!(row.phase, DerivedPhase::Released);
        }
    }
    assert!(
        f.catalog
            .pending_generations(mount)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(f.catalog.prune_derived(mount).await.unwrap());
    assert_eq!(f.headers().await, 1);
    f.close().await;
}

#[tokio::test]
async fn same_size_refresh_with_changed_content_still_replaces_generation() {
    let f = Materialized::open().await;
    let request = f.request(&id(), false);
    let mount = &f.config.mount_id;
    let (previous, initial) = f.prepare(&request).await;
    f.install(initial.clone()).await;
    f.mutate(&[ItemMutation::SetFile {
        item: reference(&f.items["old"]),
        file: f.new.clone(),
    }])
    .await;
    let (_, candidate) = f.prepare(&request).await;
    assert_eq!(initial.nodes, candidate.nodes);
    assert!(
        !f.catalog
            .discard_equivalent_derived(&previous.binding, &candidate, &|| Ok(()))
            .await
            .unwrap()
    );
    f.install(candidate).await;
    let root = f
        .catalog
        .lookup(mount, request.parent, &request.name)
        .await
        .unwrap();
    let member = f
        .catalog
        .lookup(mount, root.occurrence_id, &f.items["old"])
        .await
        .unwrap();
    assert_eq!(member.file, Some(f.new.clone()));
    f.close().await;
}
