//! Fixed in-process product seam. No provider registry or query interpreter.
use crate::{CatalogError, CatalogResult, OccurrenceId};
use serde::{Deserialize, Serialize};
use std::{future::Future, pin::Pin};
use weft_storage::items::{ItemFile, RetainedItemInput};

pub const MAX_DERIVED_PLAN_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_DERIVED_KEY_BYTES: usize = 16 * 1024;
pub const MAX_DERIVED_CURSOR_BYTES: usize = 64 * 1024;
/// Worst-case JSON string escaping plus the fixed catalog identity envelope.
pub const MAX_DERIVED_CATALOG_CURSOR_BYTES: usize = 6 * MAX_DERIVED_CURSOR_BYTES + 4096;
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
pub struct DerivedBinding {
    pub generation_id: String,
    pub input: RetainedItemInput,
    pub plan: DerivedPlan,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DerivedTarget {
    Directory(DerivedDirectory),
    File {
        canonical_item_id: String,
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
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedPage {
    pub entries: Vec<DerivedEntry>,
    pub through: String,
    pub has_more: bool,
}

/// One product implementation on the host's existing Owner/Store. Every read,
/// threshold/count and hydration must use binding.input, including recursion.
/// Calls occur outside catalog transactions and never inside an Owner closure.
/// The host alone owns durable retain/release; cloning these DTOs does neither.
pub trait DerivedNamespace: Send + Sync {
    /// Rebind the same saved definition to input; bounded layout/count work is
    /// allowed. Return a reopenable plan, never all members or live defaults.
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a RetainedItemInput,
    ) -> DerivedFuture<'a, DerivedPlan>;

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage>;

    /// Exact bounded lookup with the same naming/member rules as page. A
    /// negative result must also come from binding.input, never live state.
    fn lookup<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        name: &'a str,
    ) -> DerivedFuture<'a, Option<DerivedEntry>>;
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
        binding: Box<DerivedBinding>,
        directory: DerivedDirectory,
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
