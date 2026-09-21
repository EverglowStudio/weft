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
    /// One bounded page cache per active enumeration. Cookies stay in Rust and
    /// are scoped to the immutable native directory and its verifier. Replaying
    /// a partially packed page never skips the rows the kernel did not accept.
    pub async fn enumerate_item(
        &self,
        native_id: u64,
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
                    state.enumerations.retain(|e| e.native_id != native_id);
                    (state.enumeration_sequence, String::new(), 0, include_dots)
                } else {
                    let e = state
                        .enumerations
                        .iter()
                        .find(|e| e.native_id == native_id && e.verifier == verifier)
                        .ok_or_else(cookie_error)?;
                    let end = e
                        .start
                        .checked_add(e.rows.len() as u64)
                        .ok_or_else(cookie_error)?;
                    if cookie < e.start || cookie > end {
                        return Err(cookie_error());
                    }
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
                    .get(ItemRequest {
                        session: inner.session(),
                        item: ItemIdentity {
                            occurrence_id: current.entry.parent,
                            file_id: current.parent_file_id,
                        },
                        native_incarnation: current.parent_file_id,
                    })
                    .await?;
                if parent.entry.kind != EntryKind::Directory
                    || parent.entry.occurrence_id != current.entry.parent
                    || parent.entry.file_id != current.parent_file_id
                    || parent.native_incarnation != current.parent_file_id
                {
                    return Err(stale());
                }
                current.entry.name = ".".into();
                parent.entry.name = "..".into();
                prefix.push(current);
                prefix.push(parent);
            }
            let page = inner
                .client
                .page(PageRequest {
                    session: inner.session(),
                    parent: item.identity.occurrence_id,
                    through: through.clone(),
                    limit: MAX_PAGE_ENTRIES - prefix.len() as u32,
                })
                .await?;
            if page.has_more && page.through == through {
                return Err(cookie_error());
            }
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
            state.enumerations.retain(|e| e.native_id != native_id);
            if state.enumerations.len() == MAX_ENUMERATIONS {
                state.enumerations.pop_front();
            }
            state.enumerations.push_back(Enumeration {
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
