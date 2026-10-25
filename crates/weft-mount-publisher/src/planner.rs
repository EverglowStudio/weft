use crate::{Error, Result, repository::Repository};
use std::collections::VecDeque;
use uuid::Uuid;
use weft_mount_catalog::{
    CatalogCursor, CatalogError, DesiredEntry, Entry, EntryKind, EntryStamp, MAX_DEPTH, MAX_PAGE,
    OccurrenceId, PublicationChange, PublicationIntent, temporary_operation,
};

pub(crate) enum Tick {
    Continue,
    Inspect(Entry),
    Publish(PublicationIntent),
    Complete,
}

enum Phase {
    Observed,
    Realized,
    Complete,
}

struct DirectoryScan {
    directory: Entry,
    after: String,
    edges: VecDeque<String>,
    done: bool,
}

enum Resolve {
    Desired(DesiredEntry),
    Existing(Entry),
    Source {
        desired: DesiredEntry,
        after: OccurrenceId,
        rows: VecDeque<Entry>,
        tombstone: Option<Entry>,
        done: bool,
    },
    Parent {
        entry: Entry,
        after: String,
    },
    Destination {
        entry: Entry,
        canonical: String,
        after: OccurrenceId,
        rows: VecDeque<Entry>,
        done: bool,
    },
}

/// Memory holds bounded SQL pages and one unresolved occurrence. Reopen starts
/// from zero; only `weft-mount-catalog`'s completed graph cursor is durable. A pass may coalesce
/// changes, but its target advances only after the whole pass is reconciled.
pub(crate) struct Planner {
    pub target: CatalogCursor,
    phase: Phase,
    after: OccurrenceId,
    rows: VecDeque<Entry>,
    done: bool,
    directory: Option<DirectoryScan>,
    resolve: Option<Resolve>,
}

impl Planner {
    #[cfg(test)]
    pub(crate) fn awaiting_source_lookup(&self) -> bool {
        matches!(
            self.resolve.as_ref(),
            Some(Resolve::Source { rows, done: true, .. }) if rows.is_empty()
        )
    }

    pub(crate) fn new(target: CatalogCursor) -> Self {
        Self {
            target,
            phase: Phase::Observed,
            after: OccurrenceId(0),
            rows: VecDeque::new(),
            done: false,
            directory: None,
            resolve: None,
        }
    }

    pub(crate) async fn tick(&mut self, repository: &Repository) -> Result<Tick> {
        if let Some(resolve) = self.resolve.take() {
            return self.resolve(repository, resolve).await;
        }
        match self.phase {
            Phase::Observed => {
                if let Some(directory) = self.directory.as_mut() {
                    let Some(current) =
                        observed_directory(repository, directory.directory.occurrence_id).await?
                    else {
                        self.directory = None;
                        return Ok(Tick::Continue);
                    };
                    directory.directory = current;
                    if let Some(edge) = directory.edges.pop_front() {
                        if let Some(desired) = repository
                            .desired(directory.directory.occurrence_id, edge)
                            .await?
                        {
                            self.resolve = Some(Resolve::Desired(desired));
                        }
                    } else if directory.done {
                        self.directory = None;
                    } else {
                        let page = repository
                            .children(
                                directory.directory.canonical_item_id.clone(),
                                directory.after.clone(),
                            )
                            .await?;
                        directory.after = page.through;
                        directory.done = !page.has_more;
                        directory.edges = page
                            .entries
                            .into_iter()
                            .filter_map(|entry| entry.edge.map(|edge| edge.id))
                            .collect();
                    }
                } else if let Some(cached) = self.rows.pop_front() {
                    if let Some(directory) =
                        observed_directory(repository, cached.occurrence_id).await?
                    {
                        self.directory = Some(DirectoryScan {
                            directory,
                            after: String::new(),
                            edges: VecDeque::new(),
                            done: false,
                        });
                    }
                } else if self.done {
                    self.phase = Phase::Realized;
                    self.after = OccurrenceId(0);
                    self.done = false;
                } else {
                    let page = repository.observed(self.after).await?;
                    self.accept_page(page);
                }
            }
            Phase::Realized => {
                if let Some(entry) = self.rows.pop_front() {
                    if entry.occurrence_id != OccurrenceId::ROOT
                        && temporary_operation(&entry.name).is_none()
                    {
                        self.resolve = Some(Resolve::Existing(entry));
                    }
                } else if self.done {
                    self.phase = Phase::Complete;
                } else {
                    let page = repository.realized(None, None, self.after).await?;
                    self.accept_page(page);
                }
            }
            Phase::Complete => return Ok(Tick::Complete),
        }
        Ok(Tick::Continue)
    }

    fn accept_page(&mut self, page: Vec<Entry>) {
        self.done = page.len() < MAX_PAGE as usize;
        if let Some(last) = page.last() {
            self.after = last.occurrence_id;
        }
        self.rows = page.into();
    }

    async fn resolve(&mut self, repository: &Repository, resolve: Resolve) -> Result<Tick> {
        match resolve {
            Resolve::Desired(desired) => {
                let old = repository
                    .occurrence(desired.parent, desired.entry_id.clone())
                    .await?;
                if let Some(entry) = old {
                    return self.put(repository, desired, Some(entry)).await;
                }
                self.resolve = Some(Resolve::Source {
                    desired,
                    after: OccurrenceId(0),
                    rows: VecDeque::new(),
                    tombstone: None,
                    done: false,
                });
            }
            Resolve::Existing(entry) => {
                let entry = repository.entry(entry.occurrence_id).await?;
                let edge = entry
                    .entry_id
                    .clone()
                    .ok_or(Error::ReconciliationRequired)?;
                match desired_at(repository, entry.parent, edge.clone()).await? {
                    Some(desired) => return self.put(repository, desired, Some(entry)).await,
                    None if !entry.present => return Ok(Tick::Continue),
                    None => {
                        self.resolve = Some(Resolve::Parent {
                            entry,
                            after: String::new(),
                        });
                    }
                }
            }
            Resolve::Source {
                desired,
                mut after,
                mut rows,
                mut tombstone,
                mut done,
            } => {
                if let Some(entry) = rows.pop_front() {
                    if entry.parent != desired.parent
                        && temporary_operation(&entry.name).is_none()
                        && desired_at(repository, entry.parent, desired.entry_id.clone())
                            .await?
                            .is_none()
                    {
                        if entry.present {
                            return self.put(repository, desired, Some(entry)).await;
                        }
                        tombstone.get_or_insert(entry);
                    }
                } else if done {
                    return self.put(repository, desired, tombstone).await;
                } else {
                    let page = repository
                        .realized(None, Some(desired.entry_id.clone()), after)
                        .await?;
                    done = page.len() < MAX_PAGE as usize;
                    if let Some(last) = page.last() {
                        after = last.occurrence_id;
                    }
                    rows = page.into();
                }
                self.resolve = Some(Resolve::Source {
                    desired,
                    after,
                    rows,
                    tombstone,
                    done,
                });
            }
            Resolve::Parent { entry, after } => {
                let page = repository
                    .parents(entry.canonical_item_id.clone(), after)
                    .await?;
                let current = page
                    .entries
                    .into_iter()
                    .filter_map(|entry| entry.edge)
                    .find(|edge| Some(&edge.id) == entry.entry_id.as_ref());
                if let Some(edge) = current {
                    self.resolve = Some(Resolve::Destination {
                        entry,
                        canonical: edge.parent,
                        after: OccurrenceId(0),
                        rows: VecDeque::new(),
                        done: false,
                    });
                } else if page.has_more {
                    self.resolve = Some(Resolve::Parent {
                        entry,
                        after: page.through,
                    });
                } else {
                    return Ok(Tick::Publish(self.remove(repository, &entry)));
                }
            }
            Resolve::Destination {
                entry,
                canonical,
                mut after,
                mut rows,
                mut done,
            } => {
                if let Some(parent) = rows.pop_front() {
                    if parent.present && parent.kind == EntryKind::Directory {
                        let edge = entry
                            .entry_id
                            .clone()
                            .ok_or(Error::ReconciliationRequired)?;
                        if repository
                            .occurrence(parent.occurrence_id, edge.clone())
                            .await?
                            .is_none()
                            && let Some(desired) =
                                desired_at(repository, parent.occurrence_id, edge).await?
                        {
                            return self.put(repository, desired, Some(entry)).await;
                        }
                    }
                } else if done {
                    // No unoccupied realized destination exists. The removed
                    // occurrence is pruned postorder; unvisited paths stay lazy.
                    return Ok(Tick::Publish(self.remove(repository, &entry)));
                } else {
                    let page = repository
                        .realized(Some(canonical.clone()), None, after)
                        .await?;
                    done = page.len() < MAX_PAGE as usize;
                    if let Some(last) = page.last() {
                        after = last.occurrence_id;
                    }
                    rows = page.into();
                }
                self.resolve = Some(Resolve::Destination {
                    entry,
                    canonical,
                    after,
                    rows,
                    done,
                });
            }
        }
        Ok(Tick::Continue)
    }

    async fn put(
        &self,
        repository: &Repository,
        desired: DesiredEntry,
        entry: Option<Entry>,
    ) -> Result<Tick> {
        let entry = match entry {
            Some(entry) => Some(repository.entry(entry.occurrence_id).await?),
            None => None,
        };
        if let Some(entry) = &entry
            && same(entry, &desired)
        {
            return Ok(Tick::Inspect(entry.clone()));
        }
        let destination = repository
            .named(desired.parent, desired.name.clone())
            .await?;
        let replace = destination
            .filter(|destination| {
                entry
                    .as_ref()
                    .is_none_or(|entry| entry.occurrence_id != destination.occurrence_id)
            })
            .map(|entry| entry.stamp());
        Ok(Tick::Publish(PublicationIntent {
            operation_id: Uuid::new_v4().to_string(),
            mount_id: repository.config.mount_id.clone(),
            cursor: self.target.clone(),
            change: put_change(entry.as_ref(), desired, replace),
        }))
    }

    pub(crate) fn remove(&self, repository: &Repository, entry: &Entry) -> PublicationIntent {
        PublicationIntent {
            operation_id: Uuid::new_v4().to_string(),
            mount_id: repository.config.mount_id.clone(),
            cursor: self.target.clone(),
            change: PublicationChange::Remove {
                expected: entry.stamp(),
            },
        }
    }
}

/// An observed page or edge batch can outlive a publication that retires its
/// directory. Discard only that unreachable cached scan; Realized still owns
/// ordinary tombstone restoration. Missing rows and SQL errors remain errors.
async fn observed_directory(
    repository: &Repository,
    occurrence: OccurrenceId,
) -> Result<Option<Entry>> {
    let directory = repository.entry(occurrence).await?;
    let mut current = directory.clone();
    let mut seen = Vec::new();
    for depth in 0..MAX_DEPTH {
        if !current.present || current.kind != EntryKind::Directory {
            return Ok(None);
        }
        if seen.contains(&current.occurrence_id) {
            return Err(CatalogError::Schema.into());
        }
        if current.occurrence_id == OccurrenceId::ROOT {
            return Ok(Some(directory));
        }
        seen.push(current.occurrence_id);
        if depth + 1 < MAX_DEPTH {
            current = repository.entry(current.parent).await?;
        }
    }
    Err(CatalogError::Capacity.into())
}

pub(crate) async fn desired_at(
    repository: &Repository,
    parent: OccurrenceId,
    edge: String,
) -> Result<Option<DesiredEntry>> {
    match repository.desired(parent, edge).await {
        Err(Error::Catalog(CatalogError::NotDirectory | CatalogError::NotFound)) => Ok(None),
        result => result,
    }
}

fn same(entry: &Entry, desired: &DesiredEntry) -> bool {
    entry.present
        && entry.parent == desired.parent
        && entry.entry_id.as_deref() == Some(&desired.entry_id)
        && entry.canonical_item_id == desired.canonical_item_id
        && entry.name == desired.name
        && entry.kind == desired.kind
        && entry.file == desired.file
        && entry.link_target == desired.link_target
}

/// A symlink's target and a physical item's type are immutable for an open
/// identity. Reproject changes projection identity; remote file content keeps
/// Put and reserves a distinct native incarnation in its dedicated catalog stage.
pub(crate) fn put_change(
    entry: Option<&Entry>,
    desired: DesiredEntry,
    replace: Option<EntryStamp>,
) -> PublicationChange {
    if let Some(entry) = entry
        && (entry.kind != desired.kind
            || (entry.kind == EntryKind::CycleLink && entry.link_target != desired.link_target))
    {
        PublicationChange::Reproject {
            expected: entry.stamp(),
            desired,
            replace,
        }
    } else {
        PublicationChange::Put {
            expected: entry.map(Entry::stamp),
            desired,
            replace,
        }
    }
}

#[cfg(test)]
#[path = "planner_retirement_tests.rs"]
mod retirement_tests;
