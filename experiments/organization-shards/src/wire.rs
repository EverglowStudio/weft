use crate::{Error, Result, ShardKind, types::*};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Part {
    pub doc_id: String,
    pub kind: ShardKind,
    pub bytes: usize,
    pub hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub operation_id: String,
    pub digest: String,
    pub dependencies: Vec<String>,
    pub parts: Vec<Part>,
    pub result_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Fragment {
    pub operation_id: String,
    pub doc_id: String,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Envelope {
    pub manifest: Manifest,
    pub fragments: Vec<Fragment>,
}

impl Manifest {
    pub(crate) fn validate(&self) -> Result<()> {
        public_id(&self.operation_id)?;
        if self.digest.len() != 64 || !self.digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Invalid("command digest".into()));
        }
        if self.parts.is_empty()
            || self.parts.len() > CANDIDATE_DOCS
            || self.dependencies.len() > MAX_DEPS
            || self.result_ids.len() > SHARD_RECORDS
        {
            return Err(Error::Budget("manifest records"));
        }
        let mut ids = BTreeSet::new();
        let mut bytes = 0;
        for part in &self.parts {
            public_id(&part.doc_id)?;
            if part.bytes == 0 || part.bytes > FRAGMENT_BYTES {
                return Err(Error::Budget("fragment bytes"));
            }
            if !ids.insert(&part.doc_id) || part.hash.len() != 64 {
                return Err(Error::Invalid("manifest part".into()));
            }
            bytes += part.bytes;
        }
        if bytes > ASSEMBLY_BYTES {
            return Err(Error::Budget("assembly bytes"));
        }
        let mut dependencies = BTreeSet::new();
        for dependency in &self.dependencies {
            public_id(dependency)?;
            if dependency == &self.operation_id || !dependencies.insert(dependency) {
                return Err(Error::Invalid("dependency list".into()));
            }
        }
        for id in &self.result_ids {
            public_id(id)?;
        }
        Ok(())
    }
}
