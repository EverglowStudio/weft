use super::*;
use crate::verification::same_identity;
use weft_mount_catalog::temporary_operation;

/// One bounded page per recovery tick. The caller keeps the original intent
/// pending while a present alias publishes canonical content through real calls.
pub(super) async fn content_dependency(
    repository: &Repository,
    stage: &StagedPublication,
    after: OccurrenceId,
) -> Result<Option<Recovery>> {
    let PublicationChange::Put {
        expected: None,
        desired,
        ..
    } = &stage.publication.intent.change
    else {
        return Ok(None);
    };
    if stage.source.is_some() || desired.kind != EntryKind::File {
        return Ok(None);
    }
    let Some(target) = desired_at(repository, desired.parent, desired.entry_id.clone()).await?
    else {
        return Ok(None);
    };
    if target.kind != EntryKind::File
        || target.canonical_item_id != stage.temporary.canonical_item_id
    {
        return Err(CatalogError::Conflict.into());
    }
    let current = match repository.file(stage.temporary.file_id).await {
        Ok(current) => current,
        Err(Error::Catalog(CatalogError::NotFound))
            if stage.phase == PublicationStagePhase::Reserved =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    if current.file_id != stage.temporary.file_id
        || current.canonical_item_id != target.canonical_item_id
    {
        return Err(Error::ReconciliationRequired);
    }
    if target.file.as_ref() == Some(&current.file) {
        return Ok(None);
    }
    let page = repository
        .realized(Some(target.canonical_item_id.clone()), None, after)
        .await?;
    let full = page.len() == MAX_PAGE as usize;
    let mut next = after;
    for candidate in page {
        next = candidate.occurrence_id;
        if !candidate.present
            || candidate.kind != EntryKind::File
            || temporary_operation(&candidate.name).is_some()
        {
            continue;
        }
        let Some(edge) = candidate.entry_id.clone() else {
            continue;
        };
        let exact = match repository.validate_native(&candidate).await {
            Ok(value) => value.entry,
            // Candidate discovery has issued nothing. Old incarnations cannot
            // be promoted merely because they contain a historically equal file.
            Err(Error::Catalog(CatalogError::Conflict | CatalogError::NotFound)) => continue,
            Err(error) => return Err(error),
        };
        if !same_identity(&candidate, &exact) || exact.file_id != current.file_id {
            return Err(Error::ReconciliationRequired);
        }
        let Some(desired) = desired_at(repository, exact.parent, edge).await? else {
            continue;
        };
        if desired.parent != exact.parent
            || desired.name != exact.name
            || desired.kind != EntryKind::File
            || desired.link_target != exact.link_target
            || desired.canonical_item_id != target.canonical_item_id
            || desired.file != target.file
        {
            continue;
        }
        if exact.file == desired.file {
            // Current content changed during discovery. Re-read file/desired;
            // a past receipt or this alias alone is not a current-object fence.
            return Ok(Some(Recovery::Resample));
        }
        if let Some(pending) = pending_for(repository, exact.occurrence_id).await? {
            return Ok(Some(Recovery::Dependency {
                stage: pending,
                recover: true,
            }));
        }
        let state = repository.state().await?;
        let intent = PublicationIntent {
            operation_id: Uuid::now_v7().to_string(),
            mount_id: repository.config.mount_id.clone(),
            cursor: CatalogCursor {
                epoch: state.epoch,
                through: state.change_head,
            },
            change: PublicationChange::Put {
                expected: Some(exact.stamp()),
                desired,
                replace: None,
            },
        };
        return match repository.prepare(intent).await {
            Ok(stage) => Ok(Some(Recovery::Dependency {
                stage,
                recover: false,
            })),
            Err(Error::Catalog(CatalogError::Conflict)) => Ok(Some(Recovery::Resample)),
            Err(error) => Err(error),
        };
    }
    if full {
        Ok(Some(Recovery::Scan(next)))
    } else {
        // No legal current, present, same-path source exists. Keep the original
        // pending intent; never allocate blind source-less content generations.
        Err(CatalogError::Conflict.into())
    }
}
