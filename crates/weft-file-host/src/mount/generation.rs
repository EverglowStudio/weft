//! Immutable namespace admission. All lease ownership stays in Rust.
use super::{Inner, MountHost};
use crate::{Error, Result};
use futures::FutureExt;
use weft_mount_bridge as wire;
use weft_mount_catalog::{
    EntryLease, FrozenGeneration, GenerationPublication, GenerationRootRef, GenerationSwitch,
    NativeDirectoryAccess, NativeDirectoryPage, NativePageRequest, OccurrenceId,
};

pub(super) struct DirectoryLease {
    pub target: wire::ItemRequest,
    pub generation: String,
    pub input_generation: Option<String>,
    pub _pin: EntryLease,
}

impl MountHost {
    /// Frozen inputs are bounded and explicit; no live graph query is relabeled
    /// as an old generation. CAS bytes must exist before this preparation.
    pub async fn prepare_generation(&self, input: FrozenGeneration) -> Result<GenerationRootRef> {
        self.inner
            .owned(None, move |inner| {
                async move {
                    if input.mount_id != inner.options.catalog.mount_id {
                        return Err(Error::Conflict);
                    }
                    if input.nodes.len() > weft_mount_catalog::MAX_GENERATION_NODES {
                        return Err(super::capacity(
                            "host_generation_nodes",
                            input.nodes.len(),
                            weft_mount_catalog::MAX_GENERATION_NODES,
                        ));
                    }
                    let _file_use = inner.acquire_writeback_use().await?;
                    let files: Vec<_> = input
                        .nodes
                        .iter()
                        .filter_map(|node| match &node.kind {
                            weft_mount_catalog::FrozenNodeKind::File(file) => Some(file.clone()),
                            _ => None,
                        })
                        .collect();
                    let pins = inner.pin_generation_files(files).await?;
                    let prepared = inner.catalog.prepare_generation(&input).await?;
                    inner
                        .generation_readers
                        .lock()
                        .expect("generation readers")
                        .extend(pins);
                    Ok(prepared)
                }
                .boxed()
            })
            .await
    }

    /// One accepted task owns the actual publisher Create, single rename-over,
    /// callback/reply completion, verification and durable settlement.
    pub async fn publish_generation(
        &self,
        request: GenerationSwitch,
    ) -> Result<GenerationPublication> {
        self.inner
            .owned(None, move |inner| {
                async move {
                    if request.next.mount_id != inner.options.catalog.mount_id {
                        return Err(Error::Conflict);
                    }
                    let _serial = inner
                        .derived_boundary(&request.next.boundary_id)
                        .lock_owned()
                        .await;
                    let published = inner.publisher.publish_generation(request)?.wait().await?;
                    if inner.options.derived_namespace.is_some() {
                        inner.retire_derived().await?;
                    }
                    inner.wake.notify_one();
                    Ok(published)
                }
                .boxed()
            })
            .await
    }
}

impl Inner {
    // Caller holds snapshots: publication callbacks and derived retirement
    // cannot pass between native identity validation and reader admission.
    pub(super) async fn directory_activation(&self, id: OccurrenceId) -> Result<String> {
        let mount = &self.options.catalog.mount_id;
        match self.catalog.directory_generation(mount, id).await {
            Err(weft_mount_catalog::CatalogError::StaleDirectory)
                if self.held_directory_occurrences().contains(&id) =>
            {
                self.catalog
                    .held_directory_generation(mount, id)
                    .await?
                    .ok_or_else(|| weft_mount_catalog::CatalogError::StaleDirectory.into())
            }
            result => Ok(result?),
        }
    }

    pub(super) async fn begin_directory(
        &self,
        request: wire::BeginDirectoryRequest,
    ) -> Result<wire::DirectoryLease> {
        let _order = self.snapshots.read().await;
        let directory = Self::native_occurrence(&request.target)?;
        let prepared = self
            .catalog
            .begin_directory_native(
                &self.options.catalog.mount_id,
                directory,
                request.target.native_incarnation,
                |entry| {
                    self.admit_native(&request.target, entry)?;
                    Ok(self
                        .items
                        .lock()
                        .expect("native items")
                        .holds_directory(directory))
                },
            )
            .await?;
        let (entry, generation, input_generation) =
            if let Some((entry, activation, input)) = prepared {
                (entry, activation, Some(input))
            } else {
                let observed = self.native_attributes(&request.target).await?;
                if observed.entry.kind != weft_mount_catalog::EntryKind::Directory {
                    return Err(Error::Catalog(
                        weft_mount_catalog::CatalogError::NotDirectory,
                    ));
                }
                let generation = self
                    .directory_activation(observed.entry.occurrence_id)
                    .await?;
                let input_generation = match self
                    .catalog
                    .directory_source_with_generation(
                        &self.options.catalog.mount_id,
                        observed.entry.occurrence_id,
                        Some(&generation),
                    )
                    .await?
                {
                    weft_mount_catalog::DirectorySource::Current => None,
                    weft_mount_catalog::DirectorySource::Derived { generation_id } => {
                        Some(generation_id)
                    }
                };
                (observed.entry, generation, input_generation)
            };
        let mut leases = self.directory_leases.lock().expect("directory leases");
        if let Some(existing) = leases.get(&request.lease_id) {
            if existing.target != request.target {
                return Err(Error::Conflict);
            }
            return Ok(wire::DirectoryLease {
                lease_id: request.lease_id,
                generation: existing.generation.clone(),
            });
        }
        if leases.len() >= wire::MAX_DIRECTORY_LEASES {
            return Err(super::capacity(
                "host_directory_leases",
                leases.len(),
                wire::MAX_DIRECTORY_LEASES,
            ));
        }
        leases.insert(
            request.lease_id.clone(),
            DirectoryLease {
                target: request.target,
                generation: generation.clone(),
                input_generation,
                _pin: self.active.retain(entry)?,
            },
        );
        Ok(wire::DirectoryLease {
            lease_id: request.lease_id,
            generation,
        })
    }

    /// Independent completion lane; remains available during publisher drain.
    pub(super) fn end_directory(&self, request: wire::EndDirectoryRequest) -> Result<()> {
        let admission = self.admission.lock().expect("mount admission");
        let native = admission.session.as_ref().ok_or(Error::Stale)?;
        if native.session != request.session || native.drained {
            return Err(Error::Stale);
        }
        let mut leases = self.directory_leases.lock().expect("directory leases");
        if let Some(lease) = leases.get(&request.lease_id) {
            if lease.target.session != request.session {
                return Err(Error::Stale);
            }
            leases.remove(&request.lease_id);
            self.wake.notify_one();
        }
        Ok(())
    }

    pub(super) fn page_lease(
        &self,
        request: &wire::PageRequest,
    ) -> weft_mount_catalog::CatalogResult<Option<String>> {
        let Some(id) = &request.lease_id else {
            return Ok(None);
        };
        let leases = self.directory_leases.lock().expect("directory leases");
        let lease = leases
            .get(id)
            .filter(|lease| lease.target == request.target)
            .ok_or(weft_mount_catalog::CatalogError::StaleNative)?;
        Ok(Some(lease.generation.clone()))
    }

    pub(super) async fn materialized_page(
        &self,
        request: &wire::PageRequest,
        limit: u32,
    ) -> Result<Option<NativeDirectoryPage>> {
        if request.include_dots {
            return Ok(None);
        }
        let directory = Self::native_occurrence(&request.target)?;
        Ok(self
            .catalog
            .page_native(
                &self.options.catalog.mount_id,
                NativePageRequest {
                    directory,
                    native_incarnation: request.target.native_incarnation,
                    after: &request.through,
                    limit,
                    has_lease: request.lease_id.is_some(),
                },
                |file| {
                    // The catalog has already checked this exact directory incarnation.
                    if file.0 != request.target.item.file_id {
                        return Err(weft_mount_catalog::CatalogError::StaleNative);
                    }
                    Ok(match self.page_lease(request)? {
                        Some(lease) => NativeDirectoryAccess::Lease(lease),
                        None => NativeDirectoryAccess::Held(
                            self.items
                                .lock()
                                .expect("native items")
                                .holds_directory(directory),
                        ),
                    })
                },
            )
            .await?)
    }

    pub(super) async fn directory_page_target(
        &self,
        request: &wire::PageRequest,
    ) -> Result<Option<String>> {
        self.native_attributes(&request.target).await?;
        if let Some(generation) = self.page_lease(request)? {
            return Ok(Some(generation));
        }
        Ok(Some(
            self.directory_activation(OccurrenceId(request.target.item.occurrence_id))
                .await?,
        ))
    }
}

impl Inner {
    async fn pin_generation_files(
        &self,
        files: Vec<weft_storage::items::ItemFile>,
    ) -> Result<std::collections::BTreeMap<String, weft_core::files::FileReader>> {
        let cas = self.files.clone();
        tokio::task::spawn_blocking(move || -> Result<_> {
            let mut readers = std::collections::BTreeMap::new();
            for file in files {
                let reader = match readers.entry(file.hash.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(cas.open_reader(&file.hash)?)
                    }
                };
                if reader.manifest().size != file.size {
                    return Err(Error::Conflict);
                }
            }
            Ok(readers)
        })
        .await?
    }

    pub(super) async fn pin_existing_generations(&self) -> Result<()> {
        let mut after = OccurrenceId(0);
        loop {
            let entries = self
                .catalog
                .generation_files(&self.options.catalog.mount_id, after)
                .await?;
            if entries.is_empty() {
                return Ok(());
            }
            after = entries.last().ok_or(Error::Conflict)?.occurrence_id;
            let files = entries.into_iter().filter_map(|entry| entry.file).collect();
            let readers = self.pin_generation_files(files).await?;
            self.generation_readers
                .lock()
                .expect("generation readers")
                .extend(readers);
        }
    }
}
