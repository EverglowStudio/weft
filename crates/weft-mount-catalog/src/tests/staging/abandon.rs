use super::*;

fn absent(path: &std::path::Path, entry: &Entry) -> NamespaceObservation {
    assert_eq!(
        std::fs::symlink_metadata(path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    NamespaceObservation::Missing {
        parent: entry.parent,
        name: entry.name.clone(),
    }
}

fn request(f: &Fixture, stage: &StagedPublication, step: u64) -> AbandonStaged {
    let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
        unreachable!()
    };
    let mut final_entry = stage.temporary.clone();
    final_entry.parent = desired.parent;
    final_entry.name = desired.name.clone();
    AbandonStaged {
        intent: stage.publication.intent.clone(),
        session_id: id(),
        step,
        temporary: absent(&f.dir.path().join(&stage.temporary.name), &stage.temporary),
        destination: absent(&f.dir.path().join(&desired.name), &final_entry),
    }
}

#[tokio::test]
async fn missing_creation_abandons_without_any_syscall_receipt_and_replays_exactly_after_reopen() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let plan = put_plan(&f, OccurrenceId::ROOT, &f.edges["temporary"], None, None).await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let original = f.catalog.cursor(&plan.mount_id).await.unwrap();
        let proof = request(&f, &stage, 0);
        // An unchanged live incoming edge cannot be abandoned even if the new
        // object has not been physically created yet.
        assert!(matches!(
            f.catalog.abandon_staged(&proof).await,
            Err(CatalogError::Conflict)
        ));
        f.mutate(&[ItemMutation::Unlink {
            edge_id: f.edges["temporary"].clone(),
        }])
        .await;
        let mut wrong = proof.clone();
        wrong.temporary = NamespaceObservation::Present {
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
            file_id: stage.temporary.file_id,
            kind: stage.temporary.kind,
        };
        assert!(matches!(
            f.catalog.abandon_staged(&wrong).await,
            Err(CatalogError::Conflict)
        ));
        let receipt = f.catalog.abandon_staged(&proof).await.unwrap();
        let pending = f
            .catalog
            .publication(&plan.mount_id, &plan.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.intent, plan);
        assert!(pending.receipt.is_none() && pending.superseded.is_none());
        assert_eq!(pending.abandonment, Some(receipt.clone()));
        assert_eq!(
            f.catalog
                .staging(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .phase,
            PublicationStagePhase::Abandoned
        );
        assert!(
            f.catalog
                .pending(&plan.mount_id, "", 128)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &plan.mount_id,
                    &plan.operation_id,
                    &create_operand(&stage.temporary)
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog.apply(&plan.mount_id, &plan.operation_id).await,
            Err(CatalogError::Conflict)
        ));
        f.catalog
            .advance_cursor(&plan.mount_id, &original, &f.cursor().await)
            .await
            .unwrap();
        let f = reopen(f).await;
        assert_eq!(f.catalog.abandon_staged(&proof).await.unwrap(), receipt);
        wrong = proof.clone();
        wrong.step += 1;
        assert!(matches!(
            f.catalog.abandon_staged(&wrong).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(
            f.catalog
                .publication(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            pending
        );
        assert!(matches!(
            f.catalog
                .get(&plan.mount_id, stage.temporary.occurrence_id)
                .await,
            Err(CatalogError::NotFound)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reverted_creation_abandons_only_after_real_temp_removal_and_exact_destination() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let destination = f.path(&["save.tmp"]).await;
        let extra = f
            .mutate(&[
                ItemMutation::Unlink {
                    edge_id: f.edges["temporary"].clone(),
                },
                link(
                    "replace",
                    reference(&f.items["root"]),
                    reference(&f.items["old"]),
                    "save.tmp",
                ),
            ])
            .await;
        let edge = &extra.created_edges["replace"];
        let plan = put_plan(
            &f,
            OccurrenceId::ROOT,
            edge,
            None,
            Some(destination.stamp()),
        )
        .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let path = f.dir.path().join(&stage.temporary.name);
        std::fs::write(&path, OLD).unwrap();
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        f.mutate(&[ItemMutation::Unlink {
            edge_id: edge.clone(),
        }])
        .await;
        let final_path = f.dir.path().join(&destination.name);
        std::fs::write(&final_path, NEW).unwrap();
        let present = NamespaceObservation::Present {
            parent: destination.parent,
            name: destination.name.clone(),
            file_id: destination.file_id,
            kind: destination.kind,
        };
        let mut proof = AbandonStaged {
            intent: plan.clone(),
            session_id: id(),
            step: 1,
            temporary: NamespaceObservation::Missing {
                parent: stage.temporary.parent,
                name: stage.temporary.name.clone(),
            },
            destination: present.clone(),
        };
        assert!(matches!(
            f.catalog.abandon_staged(&proof).await,
            Err(CatalogError::Conflict)
        ));
        std::fs::remove_file(&path).unwrap();
        let reverse = PublicationCallback::RevertRemove {
            file_id: stage.temporary.file_id,
            native_incarnation: stage.temporary.native_incarnation,
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
        };
        let reverted = callback(&f, &plan, &reverse).await;
        proof.step = 2;
        proof.temporary = absent(&path, &stage.temporary);
        assert!(std::fs::symlink_metadata(&final_path).unwrap().is_file());
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert!(reverted.receipt.is_none());
        let f = reopen(f).await;
        let mut wrong = proof.clone();
        wrong.destination = NamespaceObservation::Missing {
            parent: destination.parent,
            name: destination.name.clone(),
        };
        assert!(matches!(
            f.catalog.abandon_staged(&wrong).await,
            Err(CatalogError::Conflict)
        ));
        f.mutate(&[ItemMutation::RestoreEdge {
            edge_id: edge.clone(),
        }])
        .await;
        assert!(matches!(
            f.catalog.abandon_staged(&proof).await,
            Err(CatalogError::Conflict)
        ));
        f.mutate(&[ItemMutation::Unlink {
            edge_id: edge.clone(),
        }])
        .await;
        let receipt = f.catalog.abandon_staged(&proof).await.unwrap();
        assert_eq!(receipt.step, 2);
        assert!(
            f.catalog
                .publication(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        assert_eq!(
            f.catalog
                .get(&plan.mount_id, destination.occurrence_id)
                .await
                .unwrap(),
            destination
        );
        assert!(
            !f.catalog
                .get(&plan.mount_id, materialized.staging.temporary.occurrence_id)
                .await
                .unwrap()
                .present
        );
        assert!(matches!(
            f.catalog
                .publication_callback(&plan.mount_id, &plan.operation_id, &reverse)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(std::fs::read(&final_path).unwrap(), NEW);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn superseded_never_visible_creation_chain_settles_as_abandoned_without_applied_receipts() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let original = put_plan(&f, OccurrenceId::ROOT, &f.edges["temporary"], None, None).await;
        let first = f.catalog.prepare_staged(&original).await.unwrap();
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: f.edges["temporary"].clone(),
            name: "renamed".into(),
        }])
        .await;
        let next = put_plan(&f, OccurrenceId::ROOT, &f.edges["temporary"], None, None).await;
        f.catalog.supersede(&original, &next).await.unwrap();
        let stage = f
            .catalog
            .staging(&next.mount_id, &next.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(stage.temporary.occurrence_id, first.temporary.occurrence_id);
        f.mutate(&[ItemMutation::Unlink {
            edge_id: f.edges["temporary"].clone(),
        }])
        .await;
        let proof = request(&f, &stage, 0);
        let receipt = f.catalog.abandon_staged(&proof).await.unwrap();
        let old = f
            .catalog
            .publication(&original.mount_id, &original.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert!(old.receipt.is_none() && old.abandonment.is_none());
        assert_eq!(
            old.superseded.unwrap().settled_by,
            Some(PublicationSettlement::Abandoned(receipt))
        );
        assert!(
            f.catalog
                .pending(&original.mount_id, "", 128)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            f.catalog
                .staging(&original.mount_id, &original.operation_id)
                .await
                .unwrap()
                .unwrap()
                .phase,
            PublicationStagePhase::Reserved
        );
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &original.mount_id,
                    &original.operation_id,
                    &create_operand(&first.temporary)
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        let row = entities::mount::Entity::find_by_id(original.mount_id)
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.realized_entries, 3);
        f.close().await;
    })
    .await
    .unwrap();
}
