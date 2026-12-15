//! Fixed in-process product seam. No provider registry or query interpreter.
use crate::{CatalogError, CatalogResult, OccurrenceId};
use serde::{Deserialize, Serialize};
use std::{future::Future, pin::Pin, time::Duration};
use weft_storage::items::{ItemFile, ItemReadVersion, ItemSortDirection, ItemSpaceKey};

pub const MAX_DERIVED_PLAN_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_DERIVED_BOUNDARIES: usize = 32;
pub const MAX_DERIVED_KEY_BYTES: usize = 16 * 1024;
pub const MAX_DERIVED_CURSOR_BYTES: usize = 64 * 1024;
pub const MAX_DERIVED_PAGE_BYTES: usize = 4 * 1024 * 1024;

pub type DerivedFuture<'a, T> = Pin<Box<dyn Future<Output = CatalogResult<T>> + Send + 'a>>;

/// Canonical product DirectoryKey encoding, including library/view/node/groups.
/// Equal logical directories must keep equal bytes across input generations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivedDirectory {
    pub key: Vec<u8>,
}

/// Immutable resolved product definition, including referenced queries and TZ.
/// The product owns the format; unknown formats fail, never use live defaults.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivedPlan {
    pub format: u32,
    pub bytes: Vec<u8>,
    /// Full resolved-definition digest, stable when only input revision changes.
    pub digest: String,
    /// The affected publication boundary; may be a group below the view root.
    pub root: DerivedDirectory,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivedInputVersion {
    pub space: ItemSpaceKey,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivedBinding {
    pub generation_id: String,
    pub input: DerivedInputVersion,
    pub plan: DerivedPlan,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DerivedTarget {
    Directory(DerivedDirectory),
    File {
        canonical_item_id: String,
        file: ItemFile,
    },
    /// A separately selectable member that reads the canonical item's content.
    MemberFile {
        member_id: String,
        canonical_item_id: String,
        file: ItemFile,
    },
    /// An immutable private record whose authority approves each new read handle.
    /// Its object ID is independent of any mutable file sharing the same bytes.
    GuardedFile {
        object_id: String,
        access_key: Vec<u8>,
        file: ItemFile,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivedEntry {
    /// Canonical product EntryIdentity encoding, never a display-name identity.
    pub identity: Vec<u8>,
    pub name: String,
    pub target: DerivedTarget,
    /// Optional semantic timestamp in nanoseconds since the Unix epoch.
    /// Directories prefer this value over compile time; files apply it when a
    /// new content version is created and keep prior metadata when bytes match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ns: Option<i64>,
}

impl DerivedEntry {
    pub fn with_mtime_ns(mut self, mtime_ns: Option<i64>) -> Self {
        self.mtime_ns = mtime_ns;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedPage {
    pub entries: Vec<DerivedEntry>,
    pub through: String,
    pub has_more: bool,
}

/// The exact occurrence selected in one installed generation, including the
/// product's member identity when several files share a native content identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedFileSelection {
    pub binding: DerivedBinding,
    pub directory: DerivedDirectory,
    pub member_key: Vec<u8>,
    pub entry: crate::Entry,
}

/// Direct children to merge into a directory-only root. The product proves that
/// every previous root name and key still holds, and that names determine order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedRootAppend {
    pub entries: Vec<DerivedEntry>,
    pub direction: ItemSortDirection,
}

/// Rebind a saved plan or materialize only the proven dirty directories. Partial
/// plans include all ancestors of dirty directories, starting at the boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DerivedRefresh {
    Unchanged(DerivedPlan),
    Partial {
        plan: DerivedPlan,
        dirty_directories: std::collections::BTreeSet<Vec<u8>>,
        /// Recompile the entire subtree at each of these dirty keys.
        dirty_subtrees: std::collections::BTreeSet<Vec<u8>>,
        root_append: Option<DerivedRootAppend>,
    },
    Full(DerivedPlan),
}

pub struct DerivedReuse<'a> {
    pub previous: &'a DerivedBinding,
    pub dirty_directories: &'a std::collections::BTreeSet<Vec<u8>>,
    pub dirty_subtrees: &'a std::collections::BTreeSet<Vec<u8>>,
    pub root_append: Option<&'a DerivedRootAppend>,
}

/// An owned read snapshot and the product adapter bound to that snapshot.
/// All planning and page reads through it must describe exactly this input.
pub struct DerivedSnapshot<'a> {
    pub input: DerivedInputVersion,
    pub reader: Box<dyn DerivedNamespace + 'a>,
}

/// Owned by one incremental compilation, including its bounded stale retries.
/// Each call must acquire a fresh snapshot. Only completed product values may
/// survive a pin, and their validity must be proved again at the new input.
pub trait DerivedRefreshPins: Send + Sync {
    fn pin(&mut self) -> DerivedFuture<'_, Option<DerivedSnapshot<'_>>>;
}

/// The catalog's actual preparation path, independent of publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DerivedBuildDecision {
    Initial,
    Full,
    Partial,
    RootAppend,
    Unchanged,
    Equivalent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DerivedBuildOutcome {
    Ready,
    Retained,
    Stale,
    Conflict,
    Closed,
    Capacity,
    Failed,
}

/// Aggregate work for one candidate. Durations overlap the total elapsed time.
/// Link writes describe work attempted in the final transaction, including rollback.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DerivedBuildMetrics {
    pub dirty_directories: usize,
    pub dirty_subtrees: usize,
    pub product_pages: u64,
    pub merged_root_pages: u64,
    pub page_entries: u64,
    pub encoded_page_bytes: u64,
    pub page_time: Duration,
    pub committed_batches: u64,
    pub written_rows: u64,
    pub shared_subtrees: usize,
    pub shared_nodes: u64,
    /// Includes pool acquisition, the immediate transaction and lifecycle lock.
    pub begin_time: Duration,
    pub batch_write_time: Duration,
    pub link_time: Duration,
    /// Previous directory slices visited when reconciling shared links.
    pub prior_pages: u64,
    pub prior_rows: u64,
    /// Repeated file identities within the new physical rows alone.
    pub own_duplicate_groups: usize,
    /// Groups requiring a write to new rows, including aliases in shared slices.
    pub duplicate_groups: usize,
    pub link_rows: u64,
    pub link_overrides: usize,
}

/// Anonymous view correlation, mount-local ordinals and fixed categories only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedBuildObservation {
    /// Short digest of the stable boundary UUID, independent of its name and plan.
    pub view_key: u64,
    pub generation_ordinal: i64,
    pub retained_ordinal: Option<i64>,
    pub decision: DerivedBuildDecision,
    pub outcome: DerivedBuildOutcome,
    pub rule_switch: bool,
    pub elapsed: Duration,
    pub metrics: DerivedBuildMetrics,
}

/// One product implementation on the host's existing Owner/Store. Every read,
/// threshold/count and hydration must use binding.input, including recursion.
/// Calls occur outside catalog transactions and never inside an Owner closure.
/// Live readers must still match the head at finalization. Pinned readers may
/// publish after intervening changes that preserve existing membership and bytes.
pub trait DerivedNamespace: Send + Sync {
    /// Called on the host adapter after catalog transactions finish, even when
    /// a pinned reader supplied the pages. Observers must not block.
    fn observe_build(&self, _observation: DerivedBuildObservation) {}

    /// Existing native directories follow the boundary's committed snapshot.
    /// A file or an in-flight enumeration still owns its exact generation.
    fn live_directories(&self, _plan: &DerivedPlan) -> bool {
        false
    }

    /// Bounded refreshes can proceed while another view compiles. The native
    /// publisher still serializes all directory switches.
    fn foreground_refresh(&self, _plan: &DerivedPlan) -> bool {
        false
    }

    /// Opt into a local sequence of pins for one refresh of this fixed plan.
    /// A snapshot borrows the sequence exclusively until the attempt ends.
    fn refresh_pins<'a>(
        &'a self,
        _plan: &'a DerivedPlan,
        _space: &'a ItemSpaceKey,
    ) -> Option<Box<dyn DerivedRefreshPins + 'a>> {
        None
    }

    fn pin<'a>(
        &'a self,
        _plan: &'a DerivedPlan,
        _space: &'a ItemSpaceKey,
    ) -> DerivedFuture<'a, Option<DerivedSnapshot<'a>>> {
        Box::pin(async { Ok(None) })
    }

    /// A flat private directory may require its bound revision before exposing names.
    fn root_access_key(&self, _plan: &DerivedPlan) -> CatalogResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn authorize_directory<'a>(
        &'a self,
        _space: &'a ItemSpaceKey,
        _key: &'a [u8],
    ) -> DerivedFuture<'a, ()> {
        Box::pin(async { Err(CatalogError::PermissionDenied) })
    }

    fn authorize_open<'a>(
        &'a self,
        _space: &'a ItemSpaceKey,
        _key: &'a [u8],
        _file: &'a ItemFile,
    ) -> DerivedFuture<'a, ()> {
        Box::pin(async { Err(CatalogError::PermissionDenied) })
    }

    /// Commit a logical removal and identify the command that will replicate
    /// into the local Item projection.
    /// Read-only namespaces deny the operation.
    fn remove_file<'a>(
        &'a self,
        _operation: &'a str,
        _selection: &'a DerivedFileSelection,
    ) -> DerivedFuture<'a, String> {
        Box::pin(async { Err(CatalogError::PermissionDenied) })
    }

    /// Rebind the same saved definition to input; bounded layout/count work is
    /// allowed. Return a reopenable plan, never all members or live defaults.
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan>;

    fn plan_refresh<'a>(
        &'a self,
        current: &'a DerivedBinding,
        target: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedRefresh> {
        Box::pin(async move {
            Ok(DerivedRefresh::Full(
                self.prepare(&current.plan, target).await?,
            ))
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedMount {
    pub boundary_id: String,
    pub parent: OccurrenceId,
    pub name: String,
    pub plan: DerivedPlan,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirectorySource {
    /// The original authoritative DIRECTORY_RELATION graph projection.
    Current,
    Derived {
        generation_id: String,
    },
}

/// Durable generation ownership; Retiring remains readable by admitted leases.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DerivedPhase {
    Preparing,
    Ready,
    Current,
    Retiring,
    Released,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedGeneration {
    pub boundary_id: String,
    pub parent: OccurrenceId,
    pub name: String,
    pub binding: DerivedBinding,
    pub phase: DerivedPhase,
    pub dirty: crate::CatalogCursor,
}

impl DerivedDirectory {
    pub fn validate(&self) -> CatalogResult<()> {
        if self.key.is_empty() || self.key.len() > MAX_DERIVED_KEY_BYTES {
            return Err(CatalogError::Invalid);
        }
        Ok(())
    }
}

impl DerivedPlan {
    pub fn validate(&self) -> CatalogResult<()> {
        self.root.validate()?;
        if self.format == 0
            || self.bytes.is_empty()
            || self.bytes.len() > MAX_DERIVED_PLAN_BYTES
            || self.digest.len() != 64
            || !self
                .digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(CatalogError::Invalid);
        }
        Ok(())
    }
}

const MAX_RUNTIME_COMPONENTS: usize = 256;
const MAX_RUNTIME_COMPONENT_ID_BYTES: usize = 256;

/// Compute a deterministic, peer-identical 64-hex-char `DerivedPlan::digest`
/// binding the plan format, boundary root key, canonical definition bytes,
/// renderer version, and an order-independent set of runtime rule/manifest
/// components (`(component_id, component_bytes)`).
///
/// Duplicate `component_id`s with different bytes are rejected with `Invalid`.
pub fn compute_derived_plan_digest(
    format: u32,
    root: &DerivedDirectory,
    definition_bytes: &[u8],
    renderer_version: &str,
    runtime_components: &[(&str, &[u8])],
) -> CatalogResult<String> {
    root.validate()?;
    if format == 0 || definition_bytes.is_empty() {
        return Err(CatalogError::Invalid);
    }
    if definition_bytes.len() > MAX_DERIVED_PLAN_BYTES {
        return Err(CatalogError::Capacity);
    }
    if renderer_version.is_empty()
        || renderer_version.len() > MAX_RUNTIME_COMPONENT_ID_BYTES
        || renderer_version.contains('\0')
    {
        return Err(CatalogError::Invalid);
    }
    if runtime_components.len() > MAX_RUNTIME_COMPONENTS {
        return Err(CatalogError::Capacity);
    }
    let mut canonical = std::collections::BTreeMap::<&str, &[u8]>::new();
    for &(id, bytes) in runtime_components {
        if id.is_empty() || id.len() > MAX_RUNTIME_COMPONENT_ID_BYTES || id.contains('\0') {
            return Err(CatalogError::Invalid);
        }
        if bytes.len() > MAX_DERIVED_PLAN_BYTES {
            return Err(CatalogError::Capacity);
        }
        if let Some(existing) = canonical.insert(id, bytes)
            && existing != bytes
        {
            return Err(CatalogError::Invalid);
        }
    }

    let mut hasher = blake3::Hasher::new_derive_key("weft.mount.derived.plan-digest.v1");
    hasher.update(&format.to_be_bytes());
    hasher.update(&(root.key.len() as u64).to_be_bytes());
    hasher.update(&root.key);
    hasher.update(&(definition_bytes.len() as u64).to_be_bytes());
    hasher.update(definition_bytes);
    hasher.update(&(renderer_version.len() as u64).to_be_bytes());
    hasher.update(renderer_version.as_bytes());
    hasher.update(&(canonical.len() as u64).to_be_bytes());
    for (id, bytes) in canonical {
        hasher.update(&(id.len() as u64).to_be_bytes());
        hasher.update(id.as_bytes());
        hasher.update(&(bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
    Ok(hasher.finalize().to_hex().to_string())
}
