use super::*;

const MAX_ENUMERATIONS: usize = 64;
fn cookie_error() -> MountError {
    MountError::new(
        FailureCode::InvalidDirectoryCookie,
        "directory cookie/verifier has retired",
    )
    .with_resource(ResourceDiagnostic::at(ResourceSite::BridgeCookie))
}

// Local validation marks its origin at the failing check. Never forward a
// remote page's error text, identity or cursor across the diagnostic boundary.
fn page_error(error: MountError) -> MountError {
    let MountError::Failure { code, resource, .. } = error;
    let site = match resource.map(|diagnostic| diagnostic.site) {
        Some(
            site @ (ResourceSite::BridgePageParent
            | ResourceSite::BridgePageTarget
            | ResourceSite::BridgePageWire
            | ResourceSite::HostCookie),
        ) => site,
        _ => ResourceSite::DirectoryPage,
    };
    MountError::new(code, "directory page request failed")
        .with_resource(ResourceDiagnostic::at(site))
}

// Only evicted immutable pages need a second history. Bound both the number of
// checkpoints and their strings: a single wire cursor can approach 400 KiB.
const MAX_EVICTED_CHECKPOINTS: usize = MAX_ENUMERATIONS * 4;
const MAX_CHECKPOINT_BYTES: usize = MAX_DIRECTORY_CURSOR_BYTES * 8;

impl DirectoryCheckpoint {
    fn bytes(&self) -> usize {
        self.after.capacity() + self.through.capacity() + self.generation.capacity()
    }
}

impl State {
    fn directory_page(
        &self,
        native_id: u64,
        generation: &str,
        verifier: u64,
        cookie: u64,
    ) -> Option<(&DirectoryCheckpoint, Option<&[Snapshot]>)> {
        self.enumerations
            .iter()
            .map(|p| (&p.checkpoint, Some(p.rows.as_slice())))
            .chain(self.evicted_pages.iter().map(|p| (p, None)))
            .filter(|(p, _)| {
                p.native_id == native_id
                    && p.generation == generation
                    && p.verifier == verifier
                    && (p.start..=p.end).contains(&cookie)
            })
            // At a shared boundary prefer the page starting there.
            .max_by_key(|(p, _)| p.start)
    }

    fn cache_directory_page(&mut self, page: Enumeration) {
        // Verifiers are bridge-wide. On cold replay move this page from
        // checkpoint history back into the payload cache.
        self.evicted_pages
            .retain(|p| p.verifier != page.checkpoint.verifier || p.start != page.checkpoint.start);
        if self.enumerations.len() == MAX_ENUMERATIONS {
            let oldest = self.enumerations.pop_front().expect("full page cache");
            // An empty activation identifies a mutable catalog directory. Its
            // old range cannot safely be reconstructed from newly read rows.
            if !oldest.checkpoint.generation.is_empty() {
                let mut bytes = self
                    .evicted_pages
                    .iter()
                    .map(DirectoryCheckpoint::bytes)
                    .sum::<usize>();
                bytes += oldest.checkpoint.bytes();
                self.evicted_pages.push_back(oldest.checkpoint);
                while self.evicted_pages.len() > MAX_EVICTED_CHECKPOINTS
                    || bytes > MAX_CHECKPOINT_BYTES
                {
                    bytes -= self
                        .evicted_pages
                        .pop_front()
                        .expect("over checkpoint budget")
                        .bytes();
                }
            }
        }
        self.enumerations.push_back(page);
    }

    pub(super) fn forget_directory(&mut self, native_id: u64) {
        self.enumerations
            .retain(|p| p.checkpoint.native_id != native_id);
        self.evicted_pages.retain(|p| p.native_id != native_id);
    }
}

fn suffix(rows: &[Snapshot], point: &DirectoryCheckpoint, cookie: u64) -> NativeDirectoryPage {
    NativeDirectoryPage {
        entries: rows
            .iter()
            .enumerate()
            .skip((cookie - point.start) as usize)
            .map(|(index, snapshot)| NativeDirectoryEntry {
                snapshot: snapshot.clone(),
                next_cookie: point.start + index as u64 + 1,
            })
            .collect(),
        verifier: point.verifier,
        has_more: point.has_more,
    }
}

impl Inner {
    pub(super) async fn end_directory_once(&self, lease_id: &str) -> Result<()> {
        self.client
            .end_directory(EndDirectoryRequest {
                session: self.session(),
                lease_id: lease_id.to_owned(),
            })
            .await?;
        lock(&self.state).directory_callbacks.remove(lease_id);
        Ok(())
    }

    async fn release_directory(&self, lease_id: &str) -> Result<()> {
        let Err(first) = self.end_directory_once(lease_id).await else {
            return Ok(());
        };
        // Latch the first failure before waiting for another reply. EndDirectory
        // is idempotent for this session and UUID, even if only the ACK was lost.
        self.record_failure(FailureStage::BridgeCleanup, &first);
        if matches!(
            first,
            MountError::Failure {
                code: FailureCode::Unavailable | FailureCode::DeadlineExceeded,
                ..
            }
        ) {
            // Only an ACK frees the slot. Detach owns any remaining reservation.
            let _ = self.end_directory_once(lease_id).await;
        }
        Err(first)
    }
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
            let id = uuid::Uuid::now_v7().to_string();
            {
                let mut state = lock(&inner.state);
                if state.directory_callbacks.len() >= MAX_DIRECTORY_LEASES {
                    return Err(capacity_at(
                        ResourceSite::BridgeDirectoryCallbacks,
                        state.directory_callbacks.len(),
                        MAX_DIRECTORY_LEASES,
                    ));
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
                        || state
                            .directory_page(native_id, &lease.generation, verifier, cookie)
                            .is_some();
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
            if let Err(primary) = &accepted
                && let Err(cleanup) = inner.release_directory(&id).await
            {
                let mut failures = ReplyFailures::default();
                failures.record(FailureStage::Begin, primary.clone());
                failures.record(FailureStage::BridgeCleanup, cleanup);
                return Err(failures.error().expect("two recorded failures"));
            }
            accepted
        })
        .await
    }

    pub async fn end_directory(&self, lease_id: String) -> Result<()> {
        let inner = self.inner.clone();
        self.inner
            .owned_cleanup(CleanupLane::Directory, async move {
                inner.release_directory(&lease_id).await
            })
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
        self.owned_cancellable(Lane::Metadata, move |cancel| {
            async move {
                // One item-local lock serializes cursor changes with reclaim. It is
                // never the native attribute lock and never used by Complete.
                let io = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(cancelled()),
                    guard = item.io.lock() => guard,
                };
                if io.reclaimed {
                    return Err(stale()
                        .with_resource(ResourceDiagnostic::at(ResourceSite::DirectoryReclaimed)));
                }
                let (next_verifier, mut scanned, start, dots, replay) = {
                    let mut state = lock(&inner.state);
                    if cookie == 0 && verifier == 0 {
                        state.enumeration_sequence = state
                            .enumeration_sequence
                            .checked_add(1)
                            .ok_or_else(capacity)?;
                        (
                            state.enumeration_sequence,
                            String::new(),
                            0,
                            include_dots,
                            None,
                        )
                    } else {
                        let (point, rows) = state
                            .directory_page(native_id, &generation, verifier, cookie)
                            .ok_or_else(cookie_error)?;
                        if cookie == point.end {
                            if !point.has_more {
                                return Ok(NativeDirectoryPage {
                                    entries: Vec::new(),
                                    verifier,
                                    has_more: false,
                                });
                            }
                            (verifier, point.through.clone(), cookie, false, None)
                        } else if let Some(rows) = rows {
                            return Ok(suffix(rows, point, cookie));
                        } else {
                            (
                                verifier,
                                point.after.clone(),
                                point.start,
                                point.dots,
                                Some((
                                    point.end - point.start,
                                    point.through.clone(),
                                    point.has_more,
                                )),
                            )
                        }
                    }
                };
                let mut prefix = Vec::new();
                let limit = if dots {
                    MAX_PAGE_ENTRIES - 2
                } else {
                    MAX_PAGE_ENTRIES
                };
                let mut empty_steps = 0;
                let page = loop {
                    let mut page = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(cancelled()),
                        result = inner.client.page(PageRequest {
                            target: item.target(inner.session()),
                            lease_id: Some(lease_id.clone()),
                            through: scanned.clone(),
                            limit,
                            // A cold checkpoint may start after skipped empty pages.
                            // Ask once, even when its saved cursor is nonempty.
                            include_dots: dots && prefix.is_empty(),
                        }) => result.map_err(page_error)?,
                    };
                    if let Some(DirectoryDots {
                        mut current,
                        mut parent,
                    }) = page.dots.take()
                    {
                        current.entry.name = ".".into();
                        parent.entry.name = "..".into();
                        prefix.extend([current, parent]);
                    }
                    if page.has_more && page.through == scanned {
                        return Err(cookie_error());
                    }
                    if let Some((len, through, has_more)) = &replay {
                        // Fail closed before exposing a suffix if the exact host
                        // cursor no longer produces the same page boundary.
                        if *len != (prefix.len() + page.entries.len()) as u64
                            || *has_more != page.has_more
                            || through != &page.through
                        {
                            return Err(cookie_error());
                        }
                        break page;
                    }
                    if !page.entries.is_empty() || !page.has_more {
                        break page;
                    }
                    empty_steps += 1;
                    if empty_steps == 32 {
                        return Err(capacity_at(
                            ResourceSite::DirectoryEmptyPages,
                            empty_steps,
                            32,
                        ));
                    }
                    scanned = page.through;
                };
                prefix.extend(page.entries);
                let checkpoint = DirectoryCheckpoint {
                    generation,
                    native_id,
                    verifier: next_verifier,
                    start,
                    end: start
                        .checked_add(prefix.len() as u64)
                        .ok_or_else(capacity)?,
                    after: scanned,
                    through: page.through,
                    dots,
                    has_more: page.has_more,
                };
                let response = suffix(&prefix, &checkpoint, cookie);
                lock(&inner.state).cache_directory_page(Enumeration {
                    checkpoint,
                    rows: prefix,
                });
                Ok(response)
            }
            .boxed()
        })
        .await
    }
}

#[cfg(test)]
mod checkpoint_tests {
    use super::*;

    #[test]
    fn cold_history_retires_by_count_and_bytes_and_excludes_mutable_pages() {
        fn page(verifier: u64, cursor_bytes: usize, generation: &str) -> Enumeration {
            Enumeration {
                checkpoint: DirectoryCheckpoint {
                    generation: generation.into(),
                    native_id: 1,
                    verifier,
                    start: 0,
                    end: 0,
                    after: String::new(),
                    through: "x".repeat(cursor_bytes),
                    dots: false,
                    has_more: false,
                },
                rows: vec![],
            }
        }
        let mut state = State::default();
        let count = MAX_ENUMERATIONS + MAX_EVICTED_CHECKPOINTS + 1;
        for verifier in 1..=count as u64 {
            state.cache_directory_page(page(verifier, 1, "immutable"));
        }
        assert_eq!(state.enumerations.len(), MAX_ENUMERATIONS);
        assert_eq!(state.evicted_pages.len(), MAX_EVICTED_CHECKPOINTS);
        assert!(state.directory_page(1, "immutable", 1, 0).is_none());
        assert!(matches!(
            state.directory_page(1, "immutable", 2, 0),
            Some((_, None))
        ));

        // Flush large cursors into cold history, followed by one mutable page.
        // One byte of generation metadata per point makes eight full cursors
        // exceed the byte budget even though the count is well below its cap.
        let last = count as u64 + 10;
        for verifier in count as u64 + 1..last {
            state.cache_directory_page(page(verifier, MAX_DIRECTORY_CURSOR_BYTES, "g"));
        }
        state.cache_directory_page(page(last, 1, ""));
        for verifier in last + 1..=last + MAX_ENUMERATIONS as u64 {
            state.cache_directory_page(page(verifier, 1, "g"));
        }
        assert!(state.directory_page(1, "g", last - 9, 0).is_none());
        assert!(matches!(
            state.directory_page(1, "g", last - 1, 0),
            Some((_, None))
        ));
        assert!(state.directory_page(1, "", last, 0).is_none());
        assert!(
            state
                .evicted_pages
                .iter()
                .map(DirectoryCheckpoint::bytes)
                .sum::<usize>()
                <= MAX_CHECKPOINT_BYTES
        );
    }
}
