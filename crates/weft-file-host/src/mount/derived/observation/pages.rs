//! Observe only live full-build reads under a pull pause. A candidate-local
//! catalog handle shares the same connections, slots and transaction checks.
use super::{PullPause, key};
use std::{
    future::poll_fn,
    hash::{BuildHasher, RandomState},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use weft_mount_catalog::{
    CatalogError, CatalogResult, CatalogStore, DerivedBinding, DerivedBuildObservation,
    DerivedDirectory, DerivedFuture, DerivedInputVersion, DerivedNamespace, DerivedPage,
    DerivedPlan,
};

const SLOW_PAGE: Duration = Duration::from_millis(100);

impl PullPause<'_> {
    pub(in crate::mount::derived) fn page_catalog(
        &self,
        binding: &DerivedBinding,
    ) -> Option<CatalogStore> {
        if !tracing::enabled!(target: "weft::mount_derived", tracing::Level::INFO) {
            return None;
        }
        let pages = Pages {
            source: self.inner.options.derived_namespace.clone()?,
            generation_key: key(&binding.generation_id),
            view_key: self.view_key,
            reason: self.reason,
            attempt: self.attempt,
            acquired: self.acquired.as_ref()?.0,
            ordinal: AtomicU64::new(0),
            slow_pages: AtomicU64::new(0),
            directories: RandomState::new(),
        };
        Some(
            self.inner
                .catalog
                .clone()
                .with_derived_namespace(Some(Arc::new(pages))),
        )
    }
}

// Installed only for complete_derived_* on this candidate. Keep access checks
// and the product's aggregate observer on the original live adapter.
struct Pages {
    source: Arc<dyn DerivedNamespace>,
    view_key: u64,
    generation_key: u64,
    reason: &'static str,
    attempt: u8,
    acquired: Instant,
    ordinal: AtomicU64,
    slow_pages: AtomicU64,
    // Directory keys can contain business values. Correlate only within this build.
    directories: RandomState,
}

impl DerivedNamespace for Pages {
    fn root_access_key(&self, plan: &DerivedPlan) -> CatalogResult<Option<Vec<u8>>> {
        self.source.root_access_key(plan)
    }

    fn observe_build(&self, event: DerivedBuildObservation) {
        // Bridge the product's catalog ordinal to the eventual publication
        // key, including candidates that go stale and never reach publication.
        tracing::info!(target: "weft::mount_derived", operation = "derived_page_summary",
            view_key = self.view_key, generation_key = self.generation_key,
            generation_ordinal = event.generation_ordinal, reason = self.reason,
            attempt = self.attempt, outcome = ?event.outcome, pages = event.metrics.product_pages,
            slow_pages = self.slow_pages.load(Ordering::Relaxed),
            page_us = event.metrics.page_time.as_micros());
        self.source.observe_build(event);
    }

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        self.source.prepare(plan, input)
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(self.read(binding, directory, after, limit, Instant::now))
    }
}

impl Pages {
    async fn read(
        &self,
        binding: &DerivedBinding,
        directory: &DerivedDirectory,
        after: &str,
        limit: u32,
        mut now: impl FnMut() -> Instant,
    ) -> CatalogResult<DerivedPage> {
        let page = self.ordinal.fetch_add(1, Ordering::Relaxed) + 1;
        let started = now();
        let mut read = self.source.page(binding, directory, after, limit);
        let mut last = started;
        let mut setup = Duration::ZERO;
        let mut polls = 0u64;
        let mut polling = Duration::ZERO;
        let mut pending = Duration::ZERO;
        let mut longest_gap = Duration::ZERO;
        let mut longest_poll = Duration::ZERO;
        // Pending time includes scheduler delay. A poll can itself block.
        // Neither interval alone establishes database or CPU time.
        let result = poll_fn(|cx| {
            let before = now();
            if polls == 0 {
                setup = before - started;
            } else {
                let gap = before - last;
                pending += gap;
                longest_gap = longest_gap.max(gap);
            }
            polls += 1;
            let state = read.as_mut().poll(cx);
            last = now();
            polling += last - before;
            longest_poll = longest_poll.max(last - before);
            state
        })
        .await;
        drop(read);
        let elapsed = last - started;
        let slow = elapsed >= SLOW_PAGE;
        if slow {
            self.slow_pages.fetch_add(1, Ordering::Relaxed);
        }
        if page == 1 || slow || result.is_err() {
            let outcome = match &result {
                Ok(_) => "ok",
                Err(
                    CatalogError::StaleDirectory
                    | CatalogError::Item(weft_storage::items::ItemError::StaleVersion),
                ) => "stale",
                Err(CatalogError::Capacity) => "capacity",
                Err(CatalogError::Closed) => "closed",
                Err(CatalogError::Database(_)) => "database",
                Err(_) => "failed",
            };
            let data = result.as_ref().ok();
            tracing::info!(target: "weft::mount_derived", operation = "derived_page",
                view_key = self.view_key, generation_key = self.generation_key,
                input_head = binding.input.version.change_head, reason = self.reason,
                attempt = self.attempt, page, directory_key = self.directories.hash_one(&directory.key),
                root = directory == &binding.plan.root, continuation = !after.is_empty(), limit,
                entries = data.map(|p| p.entries.len()), has_more = data.map(|p| p.has_more),
                outcome, slow,
                start_after_drain_us = (started - self.acquired).as_micros(),
                elapsed_us = elapsed.as_micros(), setup_us = setup.as_micros(), polls,
                poll_us = polling.as_micros(), pending_us = pending.as_micros(),
                longest_poll_us = longest_poll.as_micros(), longest_gap_us = longest_gap.as_micros());
        }
        result
    }
}

#[cfg(test)]
mod tests;
