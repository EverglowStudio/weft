use crate::{
    CacheStats, Error, Result,
    crdt::{self, Candidate},
    crdt_error,
    entities::doc,
    types::*,
};
use loro::{LoroDoc, VersionVector};
use std::collections::VecDeque;

struct Resident {
    id: String,
    revision: i64,
    bytes: usize,
    doc: LoroDoc,
}

#[derive(Default)]
pub(crate) struct Cache {
    entries: VecDeque<Resident>,
    pub stats: CacheStats,
}

impl Cache {
    pub fn candidate(&mut self, model: &doc::Model, replica: &str) -> Result<Candidate> {
        if model.snapshot.len() > FRAGMENT_BYTES {
            return Err(Error::Budget("one shard snapshot"));
        }
        let doc = if let Some(index) = self
            .entries
            .iter()
            .position(|entry| entry.id == model.id && entry.revision == model.revision)
        {
            let cached = self.entries.remove(index).expect("located cache entry");
            let result = cached.doc.fork();
            self.entries.push_back(cached);
            self.stats.hits += 1;
            result
        } else {
            let doc = crdt::new_doc(replica, &model.id)?;
            let status = doc.import(&model.snapshot).map_err(crdt_error)?;
            if status.pending.is_some() {
                return Err(Error::Invalid("snapshot contains pending history".into()));
            }
            self.stats.imports += 1;
            let candidate = doc.fork();
            self.insert(model.id.clone(), model.revision, model.snapshot.len(), doc);
            candidate
        };
        doc.set_peer_id(crdt::writer(replica, &model.id))
            .map_err(crdt_error)?;
        Ok(Candidate {
            id: model.id.clone(),
            kind: ShardKind::parse(&model.kind)?,
            base: doc.oplog_vv(),
            doc,
            heads: serde_json::from_str(&model.heads)?,
            revision: model.revision,
            records: model.records as usize,
        })
    }

    pub fn fresh(&self, id: String, kind: ShardKind, replica: &str) -> Result<Candidate> {
        Ok(Candidate {
            doc: crdt::new_doc(replica, &id)?,
            id,
            kind,
            base: VersionVector::default(),
            heads: Default::default(),
            revision: 0,
            records: 0,
        })
    }

    pub fn insert(&mut self, id: String, revision: i64, bytes: usize, doc: LoroDoc) {
        self.entries.retain(|entry| entry.id != id);
        while self.entries.len() >= CACHE_DOCS
            || self.entries.iter().map(|entry| entry.bytes).sum::<usize>() + bytes > CACHE_BYTES
        {
            self.entries.pop_front();
            self.stats.evictions += 1;
        }
        self.entries.push_back(Resident {
            id,
            revision,
            bytes,
            doc,
        });
        self.stats.resident_docs = self.entries.len();
        self.stats.encoded_bytes = self.entries.iter().map(|entry| entry.bytes).sum();
        self.stats.peak_docs = self.stats.peak_docs.max(self.stats.resident_docs);
        self.stats.peak_encoded_bytes = self.stats.peak_encoded_bytes.max(self.stats.encoded_bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loro::ExportMode;

    #[test]
    fn actual_documents_are_evicted_at_the_cache_budget() -> Result<()> {
        let mut cache = Cache::default();
        let replica = uuid::Uuid::new_v4().to_string();
        for _ in 0..12 {
            let id = uuid::Uuid::new_v4().to_string();
            let doc = crdt::new_doc(&replica, &id)?;
            doc.get_graph("items").create_node().map_err(crdt_error)?;
            doc.commit();
            let bytes = doc.export(ExportMode::Snapshot).map_err(crdt_error)?.len();
            cache.insert(id, 1, bytes, doc);
            assert!(cache.stats.resident_docs <= CACHE_DOCS);
            assert!(cache.stats.encoded_bytes <= CACHE_BYTES);
        }
        assert_eq!(cache.stats.resident_docs, CACHE_DOCS);
        assert_eq!(cache.stats.evictions, 4);
        let oversized = doc::Model {
            id: uuid::Uuid::new_v4().to_string(),
            kind: "items".into(),
            allocation_owner: replica.clone(),
            records: 0,
            revision: 1,
            snapshot: vec![0; FRAGMENT_BYTES + 1],
            heads: "[]".into(),
        };
        assert!(matches!(
            cache.candidate(&oversized, &replica),
            Err(Error::Budget(_))
        ));
        Ok(())
    }
}
