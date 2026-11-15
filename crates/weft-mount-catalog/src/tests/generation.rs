//! Catalog state contracts only. Callback invocation here is not FSKit evidence.
use super::*;
mod activation;
#[path = "../generation/upgrade/tests.rs"]
mod upgrade;

fn input(f: &Fixture, boundary: &str, count: usize) -> FrozenGeneration {
    FrozenGeneration {
        mount_id: f.config.mount_id.clone(),
        boundary_id: boundary.into(),
        generation_id: id(),
        parent: OccurrenceId::ROOT,
        name: "adaptive".into(),
        nodes: (0..count)
            .map(|n| FrozenNode {
                parent: 0,
                id: id(),
                name: format!("unit-{n:04}"),
                kind: FrozenNodeKind::File(f.old.clone()),
            })
            .collect(),
    }
}

async fn install(
    f: &Fixture,
    next: GenerationRootRef,
    expected: Option<EntryStamp>,
) -> GenerationPublication {
    install_catalog(&f.catalog, &f.config.mount_id, next, expected).await
}

pub(super) async fn install_catalog(
    catalog: &CatalogStore,
    mount: &str,
    next: GenerationRootRef,
    expected: Option<EntryStamp>,
) -> GenerationPublication {
    let request = GenerationSwitch {
        operation_id: id(),
        next,
        expected,
    };
    let publication = catalog.prepare_generation_switch(&request).await.unwrap();
    if catalog.derived_namespace.is_some() {
        assert!(
            !catalog
                .discard_derived_candidate(&request.next)
                .await
                .unwrap()
        );
    }
    let operation = &request.operation_id;
    let stage = catalog.staging(mount, operation).await.unwrap().unwrap();
    assert!(stage.source.is_none());
    assert!(stage.old_temporary.is_none());
    assert_eq!(stage.temporary.kind, EntryKind::Directory);
    assert_eq!(stage.temporary.link_target, None);
    let create = PublicationCallback::Create {
        parent: stage.temporary.parent,
        name: stage.temporary.name.clone(),
        kind: EntryKind::Directory,
        link_target: None,
    };
    if expected.is_none() {
        catalog
            .publication_callback(mount, operation, &create)
            .await
            .unwrap();
    } else {
        assert!(matches!(
            catalog
                .publication_callback(mount, operation, &create)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(
            catalog
                .applied_lookup(mount, stage.temporary.parent, &stage.temporary.name)
                .await
                .unwrap()
                .is_none()
        );
    }
    // The boundary is unchanged and a refresh has no native temp to overwrite.
    assert_eq!(
        catalog
            .applied_lookup(mount, request.next.parent, &request.next.name)
            .await
            .unwrap()
            .as_ref()
            .map(Entry::stamp),
        expected
    );
    let rename = if let Some(old) = &publication.previous {
        PublicationCallback::Rename {
            file_id: old.file_id,
            native_incarnation: old.native_incarnation,
            source_parent: old.parent,
            source_name: old.name.clone(),
            destination_parent: stage.temporary.parent,
            destination_name: stage.temporary.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        }
    } else {
        PublicationCallback::Rename {
            file_id: stage.temporary.file_id,
            native_incarnation: stage.temporary.native_incarnation,
            source_parent: stage.temporary.parent,
            source_name: stage.temporary.name.clone(),
            destination_parent: request.next.parent,
            destination_name: request.next.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        }
    };
    assert!(
        catalog
            .publication_callback(mount, operation, &rename)
            .await
            .is_err(),
        "unissued rename cannot install"
    );
    let step = GenerationStep {
        session_id: id(),
        step: 2,
        callback: rename.clone(),
    };
    catalog
        .generation_issued(mount, operation, &step)
        .await
        .unwrap();
    if catalog.derived_namespace.is_some() {
        assert!(
            !catalog
                .discard_derived_candidate(&request.next)
                .await
                .unwrap()
        );
    }
    let applied = catalog
        .publication_callback(mount, operation, &rename)
        .await
        .unwrap();
    assert!(applied.receipt.is_some());
    if catalog.derived_namespace.is_some() {
        assert!(
            !catalog
                .discard_derived_candidate(&request.next)
                .await
                .unwrap()
        );
    }
    assert_eq!(
        catalog
            .generation_publication(mount, operation)
            .await
            .unwrap()
            .phase,
        GenerationPublicationPhase::Installed
    );
    assert!(
        catalog
            .settle_generation(mount, operation, &step.session_id, step.step)
            .await
            .is_err(),
        "SQL receipt cannot manufacture syscall/reply completion"
    );
    catalog
        .generation_executed(
            mount,
            operation,
            &GenerationExecution {
                session_id: step.session_id.clone(),
                step: step.step,
                syscall_started_ns: 1,
                syscall_returned_ns: 3,
                callbacks_drained_ns: 4,
            },
        )
        .await
        .unwrap();
    let mut last_step = step.step;
    if let Some(old) = &publication.previous {
        assert_eq!(applied.staging.phase, PublicationStagePhase::Installed);
        assert!(
            catalog
                .settle_generation(mount, operation, &step.session_id, step.step + 1)
                .await
                .is_err()
        );
        let cleanup = PublicationCallback::Remove {
            file_id: old.file_id,
            native_incarnation: old.native_incarnation,
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
        };
        let cleaned = catalog
            .publication_callback(mount, operation, &cleanup)
            .await
            .unwrap();
        assert_eq!(cleaned.staging.phase, PublicationStagePhase::Applied);
        assert_eq!(cleaned.receipt, applied.receipt);
        assert_eq!(
            catalog
                .publication_callback(mount, operation, &cleanup)
                .await
                .unwrap(),
            cleaned
        );
        last_step += 1;
    }
    catalog
        .settle_generation(mount, operation, &step.session_id, last_step)
        .await
        .unwrap()
}

#[tokio::test]
async fn frozen_generations_single_rename_states_and_activation_cursors() {
    let f = Fixture::open(4096).await;
    let boundary = id();
    let g0 = f
        .catalog
        .prepare_generation(&input(&f, &boundary, 3))
        .await
        .unwrap();
    let g1 = f
        .catalog
        .prepare_generation(&input(&f, &boundary, 4))
        .await
        .unwrap();
    assert_ne!(g0.root.file_id, g1.root.file_id);
    assert_eq!(g0.boundary_id, g1.boundary_id);
    let first = install(&f, g0.clone(), None).await;
    let public = f
        .catalog
        .lookup(&f.config.mount_id, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap();
    assert_eq!(
        (public.kind, public.link_target.as_ref()),
        (EntryKind::Directory, None)
    );
    assert_ne!(public.occurrence_id, g0.root.occurrence_id);
    assert_eq!(
        f.catalog
            .lookup(&f.config.mount_id, public.occurrence_id, ".")
            .await
            .unwrap(),
        public
    );
    let stamp = public.stamp();
    let page = f
        .catalog
        .page(&f.config.mount_id, public.occurrence_id, "", 1)
        .await
        .unwrap();
    assert!(page.has_more);
    assert_eq!(page.entries[0].parent, public.occurrence_id);
    assert_eq!(
        f.catalog
            .lookup(
                &f.config.mount_id,
                public.occurrence_id,
                &page.entries[0].name
            )
            .await
            .unwrap(),
        page.entries[0]
    );
    let activation = f
        .catalog
        .directory_generation(&f.config.mount_id, public.occurrence_id)
        .await
        .unwrap();
    let second = install(&f, g1.clone(), Some(stamp)).await;
    assert_eq!(
        second.previous.as_ref().unwrap().occurrence_id,
        first.receipt.unwrap().occurrence_id
    );
    assert!(matches!(
        f.catalog
            .page(&f.config.mount_id, public.occurrence_id, &page.through, 1)
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    // A callback admitted before cutover can finish its immutable pages.
    let retained = f
        .catalog
        .page_with_generation(
            &f.config.mount_id,
            public.occurrence_id,
            &page.through,
            128,
            Some(&activation),
        )
        .await
        .unwrap();
    assert_eq!(retained.entries.len(), 2);
    assert!(
        retained
            .entries
            .iter()
            .all(|e| e.parent == public.occurrence_id)
    );
    let stamp = f
        .catalog
        .applied_lookup(&f.config.mount_id, OccurrenceId::ROOT, "adaptive")
        .await
        .unwrap()
        .unwrap()
        .stamp();
    install(&f, g0.clone(), Some(stamp)).await;
    assert_ne!(
        activation,
        f.catalog
            .directory_generation(&f.config.mount_id, g0.root.occurrence_id)
            .await
            .unwrap()
    );
    assert!(matches!(
        f.catalog
            .page(&f.config.mount_id, public.occurrence_id, &page.through, 1)
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    assert_eq!(
        f.catalog
            .held_directory_generation(&f.config.mount_id, public.occurrence_id)
            .await
            .unwrap()
            .as_deref(),
        Some(activation.as_str())
    );
    assert_eq!(
        f.catalog
            .page_with_generation(
                &f.config.mount_id,
                public.occurrence_id,
                &page.through,
                128,
                Some(&activation)
            )
            .await
            .unwrap(),
        retained
    );
    assert_eq!(
        f.catalog
            .page(&f.config.mount_id, g0.root.occurrence_id, "", 128)
            .await
            .unwrap()
            .entries
            .len(),
        3
    );
    assert!(
        f.catalog
            .pending_generations(&f.config.mount_id)
            .await
            .unwrap()
            .is_empty()
    );
    let reopened = CatalogStore::open(&f.store).await.unwrap();
    assert_eq!(
        reopened
            .generation_root(&f.config.mount_id, &g0.generation_id)
            .await
            .unwrap(),
        g0
    );
    drop(reopened);
    f.close().await;
}

#[tokio::test]
async fn generation_targets_and_readonly_names_are_not_ordinary_symlinks() {
    let f = Fixture::open(128).await;
    f.catalog
        .configure_attributes(&f.config.mount_id, 501, 20)
        .await
        .unwrap();
    let boundary = id();
    let input = input(&f, &boundary, 2);
    let g = f.catalog.prepare_generation(&input).await.unwrap();
    assert_eq!(
        generation_target(&g.root.name),
        Some(g.generation_id.clone())
    );
    for value in [
        "..",
        ".",
        "/tmp/elsewhere",
        "../.weft-publish-generation-bad",
        ".weft-publish-generation-bad",
        "a/b",
    ] {
        assert!(generation_target(value).is_none());
    }
    assert!(normalize_name(&g.root.name).is_err());
    assert!(matches!(
        f.catalog.prepare_generation(&input).await,
        Err(CatalogError::AlreadyExists)
    ));
    let mut collision = input.clone();
    collision.generation_id = id();
    collision.nodes[0].id = f.items["old"].clone();
    assert!(matches!(
        f.catalog.prepare_generation(&collision).await,
        Err(CatalogError::Conflict)
    ));
    install(&f, g.clone(), None).await;
    let file = f
        .catalog
        .lookup(&f.config.mount_id, g.root.occurrence_id, "unit-0000")
        .await
        .unwrap();
    assert!(matches!(
        f.catalog
            .validate_native(
                &f.config.mount_id,
                file.occurrence_id,
                file.native_incarnation
            )
            .await,
        Err(CatalogError::PermissionDenied)
    ));
    assert!(
        f.catalog
            .attributes_native(
                &f.config.mount_id,
                file.occurrence_id,
                file.native_incarnation
            )
            .await
            .is_ok()
    );
    assert!(
        !f.catalog
            .observed_directories(&f.config.mount_id, OccurrenceId(0), 128)
            .await
            .unwrap()
            .iter()
            .any(|e| e.occurrence_id == g.root.occurrence_id)
    );
    assert!(matches!(
        f.catalog
            .touch_file(&f.config.mount_id, file.occurrence_id, &id())
            .await,
        Err(CatalogError::PermissionDenied)
    ));
    f.close().await;
}
