use super::*;

const MAX_ENUMERATIONS: usize = 64;
fn cookie_error() -> MountError {
    MountError::new(
        FailureCode::InvalidDirectoryCookie,
        "directory cookie/verifier has retired",
    )
}

impl MountBridge {
    /// FSKit may reclaim between unmount and deactivate. Successful host detach
    /// proves handle drain; a failed detach is never converted to local success.
    pub(super) async fn after_detach(&self) -> Result<bool> {
        let (stopping, detached, completion) = {
            let state = lock(&self.inner.state);
            (state.stopping, state.detached, state.close.clone())
        };
        if detached {
            return Ok(true);
        }
        if !stopping {
            return Ok(false);
        }
        completion.ok_or_else(closed)?.await?;
        if !lock(&self.inner.state).detached {
            return Err(closed());
        }
        Ok(true)
    }
}

#[uniffi::export]
impl MountBridge {
    /// Acquire one host-owned immutable-generation lease per real FSKit callback.
    /// Admission always crosses the host, including cached partial-page replay.
    pub async fn begin_directory(
        &self,
        native_id: u64,
        cookie: u64,
        verifier: u64,
    ) -> Result<String> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            if item.kind != EntryKind::Directory {
                return Err(cookie_error());
            }
            let id = uuid::Uuid::new_v4().to_string();
            {
                let mut state = lock(&inner.state);
                if state.directory_callbacks.len() >= MAX_ENUMERATIONS {
                    return Err(capacity());
                }
                // Reserve before admission. If the response and cleanup both
                // fail, detach still owns this exact possible remote lease.
                state.directory_callbacks.insert(
                    id.clone(),
                    DirectoryCallback {
                        native_id,
                        generation: String::new(),
                    },
                );
            }
            let request = BeginDirectoryRequest {
                target: item.target(inner.session()),
                lease_id: id.clone(),
            };
            let acquired = inner.client.begin_directory(request).await;
            let accepted = match acquired {
                Ok(lease) if lease.lease_id == id => {
                    let mut state = lock(&inner.state);
                    let valid = cookie == 0 && verifier == 0
                        || state.enumerations.iter().any(|e| {
                            e.native_id == native_id
                                && e.verifier == verifier
                                && e.generation == lease.generation
                        });
                    if valid {
                        state.directory_callbacks.insert(
                            id.clone(),
                            DirectoryCallback {
                                native_id,
                                generation: lease.generation,
                            },
                        );
                        Ok(id.clone())
                    } else {
                        Err(cookie_error())
                    }
                }
                Ok(_) => Err(stale()),
                Err(error) => Err(error),
            };
            if let Err(primary) = &accepted {
                // The UUID was fixed before RPC admission, so lost responses
                // still release the exact possible host lease.
                if let Err(cleanup) = inner
                    .client
                    .end_directory(EndDirectoryRequest {
                        session: inner.session(),
                        lease_id: id.clone(),
                    })
                    .await
                {
                    lock(&inner.state)
                        .reply_failure
                        .record(FailureStage::BridgeCleanup, cleanup.clone());
                    let mut failures = ReplyFailures::default();
                    failures.record(FailureStage::Begin, primary.clone());
                    failures.record(FailureStage::BridgeCleanup, cleanup);
                    return Err(failures.error().expect("two recorded failures"));
                }
                lock(&inner.state).directory_callbacks.remove(&id);
            }
            accepted
        })
        .await
    }

    pub async fn end_directory(&self, lease_id: String) -> Result<()> {
        let inner = self.inner.clone();
        self.inner
            .owned_cleanup(async move {
                inner
                    .client
                    .end_directory(EndDirectoryRequest {
                        session: inner.session(),
                        lease_id: lease_id.clone(),
                    })
                    .await?;
                lock(&inner.state).directory_callbacks.remove(&lease_id);
                Ok(())
            })?
            .await
    }

    /// Bounded page history for active enumerations. Cookies stay in Rust and
    /// are scoped to the immutable native directory and its verifier. FSKit may
    /// resume within an earlier page even after a later page has been packed.
    pub async fn enumerate_item(
        &self,
        native_id: u64,
        lease_id: String,
        cookie: u64,
        verifier: u64,
        include_dots: bool,
    ) -> Result<NativeDirectoryPage> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        if item.kind != EntryKind::Directory {
            return Err(MountError::new(
                FailureCode::NotDirectory,
                "native item is not a directory",
            ));
        }
        let generation = {
            let state = lock(&inner.state);
            let lease = state
                .directory_callbacks
                .get(&lease_id)
                .ok_or_else(cookie_error)?;
            if lease.native_id != native_id {
                return Err(cookie_error());
            }
            lease.generation.clone()
        };
        self.owned(async move {
            // One item-local lock serializes cursor changes with reclaim. It is
            // never the native attribute lock and never used by Complete.
            let io = item.io.lock().await;
            if io.reclaimed {
                return Err(stale());
            }
            let (next_verifier, through, start, dots) = {
                let mut state = lock(&inner.state);
                if cookie == 0 && verifier == 0 {
                    state.enumeration_sequence = state
                        .enumeration_sequence
                        .checked_add(1)
                        .ok_or_else(capacity)?;
                    (state.enumeration_sequence, String::new(), 0, include_dots)
                } else {
                    let (e, end) = state
                        .enumerations
                        .iter()
                        .filter(|e| {
                            e.native_id == native_id
                                && e.verifier == verifier
                                && e.generation == generation
                        })
                        .filter_map(|e| {
                            let end = e.start.checked_add(e.rows.len() as u64)?;
                            (e.start <= cookie && cookie <= end).then_some((e, end))
                        })
                        .max_by_key(|(e, _)| e.start)
                        .ok_or_else(cookie_error)?;
                    if cookie < end || !e.has_more {
                        let offset = (cookie - e.start) as usize;
                        return Ok(NativeDirectoryPage {
                            entries: e
                                .rows
                                .iter()
                                .enumerate()
                                .skip(offset)
                                .map(|(index, snapshot)| NativeDirectoryEntry {
                                    snapshot: snapshot.clone(),
                                    next_cookie: e.start + index as u64 + 1,
                                })
                                .collect(),
                            verifier: e.verifier,
                            has_more: e.has_more,
                        });
                    }
                    (e.verifier, e.through.clone(), end, false)
                }
            };
            let mut prefix = Vec::new();
            if dots {
                let mut current = inner.client.get(item.target(inner.session())).await?;
                item.check(&current)?;
                let mut parent = inner
                    .client
                    .lookup(LookupRequest {
                        target: item.target(inner.session()),
                        name: "..".into(),
                    })
                    .await?;
                // A stable directory FileId does not identify its physical
                // incarnation. Resolve the exact parent through the existing
                // lookup operation and release its temporary native retain.
                let retain_id = parent.retain_id.take().ok_or_else(stale)?;
                inner
                    .client
                    .reclaim(ReclaimRequest {
                        target: ItemRequest {
                            session: inner.session(),
                            item: parent.entry.identity(),
                            native_incarnation: parent.native_incarnation,
                        },
                        retain_id,
                    })
                    .await?;
                if parent.entry.kind != EntryKind::Directory
                    || parent.entry.occurrence_id != current.entry.parent
                    || parent.entry.file_id != current.parent_file_id
                {
                    return Err(stale());
                }
                current.entry.name = ".".into();
                parent.entry.name = "..".into();
                prefix.push(current);
                prefix.push(parent);
            }
            let mut scanned = through.clone();
            let mut empty_steps = 0;
            let page = loop {
                let page = inner
                    .client
                    .page(PageRequest {
                        target: item.target(inner.session()),
                        lease_id: Some(lease_id.clone()),
                        through: scanned.clone(),
                        limit: MAX_PAGE_ENTRIES - prefix.len() as u32,
                    })
                    .await?;
                if page.has_more && page.through == scanned {
                    return Err(cookie_error());
                }
                if !page.entries.is_empty() || !page.has_more {
                    break page;
                }
                empty_steps += 1;
                if empty_steps == 32 {
                    return Err(capacity());
                }
                scanned = page.through;
            };
            prefix.extend(page.entries);
            let response = NativeDirectoryPage {
                entries: prefix
                    .iter()
                    .enumerate()
                    .map(|(index, snapshot)| NativeDirectoryEntry {
                        snapshot: snapshot.clone(),
                        next_cookie: start + index as u64 + 1,
                    })
                    .collect(),
                verifier: next_verifier,
                has_more: page.has_more,
            };
            let mut state = lock(&inner.state);
            // Keep earlier pages for kernel replay, including pages belonging
            // to another concurrent enumeration of the same native directory.
            state.enumerations.retain(|e| {
                e.native_id != native_id || e.verifier != next_verifier || e.start != start
            });
            if state.enumerations.len() == MAX_ENUMERATIONS {
                state.enumerations.pop_front();
            }
            state.enumerations.push_back(Enumeration {
                generation,
                native_id,
                verifier: next_verifier,
                start,
                rows: prefix,
                through: page.through,
                has_more: page.has_more,
            });
            Ok(response)
        })
        .await
    }
}
