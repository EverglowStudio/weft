//! Fixed in-process product seam. No provider registry or query interpreter.
use crate::{CatalogError, CatalogResult, OccurrenceId};
use serde::{Deserialize, Serialize};
use std::{future::Future, pin::Pin};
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

/// One product implementation on the host's existing Owner/Store. Every read,
/// threshold/count and hydration must use binding.input, including recursion.
/// Calls occur outside catalog transactions and never inside an Owner closure.
/// Live readers must still match the head at finalization. Pinned readers may
/// publish after intervening changes that preserve existing membership and bytes.
pub trait DerivedNamespace: Send + Sync {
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
