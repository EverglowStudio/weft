//! Independent formula/ordinal-map oracle. Never queries storage or calls its SQL helpers.
use super::{Result, fixture::*, millis, require};
use md5::{Digest, Md5};
use serde_json::{Value, json};
use std::{cmp::Ordering, collections::VecDeque, time::Instant};
use weft_storage::items::*;

#[derive(Clone, Copy)]
pub(super) enum Selection {
    Business,
    Work,
    Unique(u64),
    Exact(u64),
    Range,
    Nested,
    AuthorTags,
    HotTag,
    SparseAuthor,
    SparseTag,
}

#[derive(Clone, Copy)]
pub(super) enum Scope {
    All,
    DeletedRoot,
    Descendants {
        root: u64,
        hops: Option<u32>,
        include_self: bool,
    },
}

pub(super) struct Case {
    pub name: &'static str,
    pub query: ItemQuery,
    pub selection: Selection,
    pub scope: Scope,
    pub full: bool,
}

impl Selection {
    fn matches(self, index: u64, salt: u64) -> bool {
        if let Self::Exact(expected) = self {
            return index == expected;
        }
        if matches!(self, Self::Business) {
            return true;
        }
        let Some(work) = index.checked_sub(WORK_START) else {
            return false;
        };
        let v = work + salt;
        match self {
            Self::Business | Self::Work => true,
            Self::Unique(expected) | Self::Exact(expected) => index == expected,
            Self::Range => (50..60).contains(&(v % 101)),
            Self::Nested => v % 13 == 3,
            // Author 0 is the hotspot. Secondary authors are always nonzero.
            // Match all three edge properties on the SAME source assertion.
            Self::AuthorTags => {
                !v.is_multiple_of(5)
                    && !matches!(v % 8, 1 | 2)
                    && (v % 4 != 0 || v.is_multiple_of(257))
                    && !v.is_multiple_of(7)
                    && work % 3 == 2
                    && (20..90).contains(&(v % 101))
            }
            Self::HotTag => true,
            Self::SparseAuthor => {
                let first = if v.is_multiple_of(5) {
                    1 + v / 5 % 255
                } else {
                    0
                };
                (first == 255 && !matches!(v % 8, 1 | 2))
                    || (v.is_multiple_of(97) && 1 + (first + 17) % 255 == 255)
            }
            Self::SparseTag => 3 + v / 32 % 253 == 255,
        }
    }
}

impl Scope {
    fn distances(self) -> Vec<Option<u32>> {
        let mut distance = vec![None; AUTHOR_START as usize];
        let Self::Descendants { root, .. } = self else {
            return distance;
        };
        if root >= AUTHOR_START {
            return distance;
        }
        let mut queue = VecDeque::from([root]);
        distance[root as usize] = Some(0);
        // This small source-formula graph includes parallel edges and the cycle;
        // shortest-distance BFS terminates independently of the SQL recursion.
        while let Some(parent) = queue.pop_front() {
            for child in 1..AUTHOR_START {
                if distance[child as usize].is_none() && directory_parents(child).contains(&parent)
                {
                    distance[child as usize] = Some(distance[parent as usize].unwrap() + 1);
                    queue.push_back(child);
                }
            }
        }
        distance
    }

    fn matches(self, index: u64, distance: &[Option<u32>]) -> bool {
        if matches!(self, Self::DeletedRoot) {
            return false;
        }
        let Self::Descendants {
            root,
            hops,
            include_self,
        } = self
        else {
            return true;
        };
        if index == root {
            return include_self;
        }
        let depth = if index < AUTHOR_START {
            distance[index as usize]
        } else if index >= WORK_START {
            directory_parents(index)
                .into_iter()
                .filter_map(|parent| distance[parent as usize].map(|d| d + 1))
                .min()
        } else {
            None
        };
        depth.is_some_and(|d| hops.is_none_or(|limit| d <= limit))
    }
}

#[derive(Eq, PartialEq)]
enum Key {
    Id,
    Title(Vec<u8>),
    Time(Option<i64>),
    Shuffle([u8; 16]),
}

struct Row {
    ordinal: u64,
    id: uuid::Uuid,
    key: Key,
}

pub(super) fn shuffle_key(seed: u64, id: &str) -> [u8; 16] {
    // Separate implementation of the public ASCII contract; no production helper.
    Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}").as_bytes()).into()
}

fn compare(a: &Row, b: &Row, order: &[ItemQueryOrder]) -> Ordering {
    let primary = match (&a.key, &b.key, order) {
        (Key::Id, Key::Id, []) => Ordering::Equal,
        (Key::Title(a), Key::Title(b), [ItemQueryOrder::Title { direction }]) => {
            if *direction == ItemSortDirection::Asc {
                a.cmp(b)
            } else {
                b.cmp(a)
            }
        }
        (Key::Time(a), Key::Time(b), [ItemQueryOrder::Time { direction, .. }]) => match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(a), Some(b)) => {
                if *direction == ItemSortDirection::Asc {
                    a.cmp(b)
                } else {
                    b.cmp(a)
                }
            }
        },
        (Key::Shuffle(a), Key::Shuffle(b), [ItemQueryOrder::Shuffle { .. }]) => a.cmp(b),
        _ => unreachable!("oracle order and key disagree"),
    };
    primary.then_with(|| a.id.as_bytes().cmp(b.id.as_bytes()))
}

pub(super) struct Oracle {
    rows: Vec<Row>,
    salt: u64,
    preparation_ms: f64,
    identity_digest: String,
    order_digest: String,
}

impl Oracle {
    pub fn prepare(case: &Case, fixture: &Fixture) -> Result<Self> {
        let before = Instant::now();
        let salt = fixture.salt();
        let distance = case.scope.distances();
        let mut rows = Vec::new();
        for record in fixture.identities()? {
            let (ordinal, id) = record?;
            if !case.scope.matches(ordinal, &distance) || !case.selection.matches(ordinal, salt) {
                continue;
            }
            let key = match case.query.order.as_slice() {
                [] => Key::Id,
                [ItemQueryOrder::Title { .. }] => Key::Title(title(ordinal, salt).into_bytes()),
                [ItemQueryOrder::Time { .. }] => Key::Time(
                    ordinal
                        .checked_sub(WORK_START)
                        .and_then(|w| time_key(w, salt)),
                ),
                [ItemQueryOrder::Shuffle { seed }] => Key::Shuffle(shuffle_key(*seed, &id)),
                _ => return Err("scale oracle expects its declared single-key workloads".into()),
            };
            rows.push(Row {
                ordinal,
                id: uuid::Uuid::parse_str(&id)?,
                key,
            });
        }
        rows.sort_unstable_by(|a, b| compare(a, b, &case.query.order));
        let mut ids: Vec<_> = rows.iter().map(|row| row.id).collect();
        ids.sort_unstable();
        require(
            ids.windows(2).all(|pair| pair[0] != pair[1]),
            "source identity map repeats an ID",
        )?;
        let mut identity = blake3::Hasher::new();
        for id in ids {
            identity.update(id.as_bytes());
        }
        let mut order = blake3::Hasher::new();
        order.update(&serde_json::to_vec(&case.query)?);
        for row in &rows {
            order.update(row.id.as_bytes());
            match &row.key {
                Key::Id => {}
                Key::Title(bytes) => {
                    order.update(&(bytes.len() as u64).to_be_bytes());
                    order.update(bytes);
                }
                Key::Time(value) => {
                    order.update(&[u8::from(value.is_none())]);
                    if let Some(value) = value {
                        order.update(&value.to_be_bytes());
                    }
                }
                Key::Shuffle(bytes) => {
                    order.update(bytes);
                }
            }
        }
        Ok(Self {
            rows,
            salt,
            preparation_ms: millis(before),
            identity_digest: identity.finalize().to_hex().to_string(),
            order_digest: order.finalize().to_hex().to_string(),
        })
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }
    pub fn first_ids(&self, limit: usize) -> Vec<String> {
        self.rows
            .iter()
            .take(limit)
            .map(|r| r.id.to_string())
            .collect()
    }

    pub fn validate(&self, page: &ItemList, offset: usize, limit: u32) -> Result<()> {
        let end = (offset + limit as usize).min(self.rows.len());
        require(
            offset <= end
                && page.entries.len() == end - offset
                && page.has_more == (end < self.rows.len()),
            "page membership/length/has_more differs from independent oracle",
        )?;
        require(
            page.entries.is_empty() || !page.through.is_empty(),
            "nonempty page has no cursor",
        )?;
        for (entry, row) in page.entries.iter().zip(&self.rows[offset..end]) {
            require(
                entry.edge.is_none()
                    && entry.item.id == row.id.to_string()
                    && entry.item.title == title(row.ordinal, self.salt)
                    && entry.item.types == types(row.ordinal)
                    && entry.item.kind == ItemContentKind::Metadata
                    && entry.item.alive
                    && entry.item.file.is_none(),
                "query identity/order/summary differs from independent oracle",
            )?;
        }
        Ok(())
    }

    pub fn report(&self) -> Value {
        json!({"rows": self.rows.len(), "identity_set_blake3": self.identity_digest,
            "ordered_keys_and_ids_blake3": self.order_digest, "preparation_ms": self.preparation_ms,
            "source": "versioned formulas + ordinal UUID map, no SQL query output",
            "memory": "One selected result vector plus temporary sorted UUIDs during preparation; included in external process CPU/RSS. No claim of bounded-memory oracle.",
            "preparation_timing": "Excluded from every query-call timer; included in operation/whole-process wall, CPU and RSS"})
    }

    pub fn witness(&self) -> Value {
        json!({"rows": self.rows.len(), "identity_set_blake3": self.identity_digest, "ordered_keys_and_ids_blake3": self.order_digest})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deep_chain_ignores_result_filters_and_cycles_terminate() {
        let all = Scope::Descendants {
            root: 0,
            hops: None,
            include_self: false,
        };
        let bounded = Scope::Descendants {
            root: 0,
            hops: Some(64),
            include_self: false,
        };
        let distances = all.distances();
        assert_eq!(distances[CHAIN_END as usize], Some(96));
        assert!(all.matches(WORK_START + 8, &distances));
        assert!(!bounded.matches(WORK_START + 8, &distances));
        assert!(!all.matches(0, &distances));
        let cycle = Scope::Descendants {
            root: 48,
            hops: None,
            include_self: false,
        };
        assert!(!cycle.matches(48, &cycle.distances()));
        assert!(cycle.matches(96, &cycle.distances()));
    }

    #[test]
    fn time_order_is_precise_missing_last_and_id_ties_always_asc() {
        let id1 = uuid::Uuid::from_u128(1);
        let id2 = uuid::Uuid::from_u128(2);
        let a = Row {
            ordinal: 0,
            id: id1,
            key: Key::Time(Some(9_007_199_254_740_993)),
        };
        let b = Row {
            ordinal: 1,
            id: id2,
            key: Key::Time(Some(9_007_199_254_740_994)),
        };
        let order = vec![ItemQueryOrder::Time {
            path: vec!["published".into()],
            direction: ItemSortDirection::Desc,
        }];
        assert_eq!(compare(&a, &b, &order), Ordering::Greater);
        let missing = Row {
            ordinal: 2,
            id: id1,
            key: Key::Time(None),
        };
        assert_eq!(compare(&missing, &b, &order), Ordering::Greater);
        let tie = Row {
            ordinal: 3,
            id: id2,
            key: Key::Time(Some(9_007_199_254_740_993)),
        };
        assert_eq!(compare(&a, &tie, &order), Ordering::Less);
    }

    #[test]
    fn same_edge_evidence_cannot_mix_role_and_confirmation() {
        // v=9 has creator/unconfirmed and editor/confirmed; neither is a hit.
        assert!(!Selection::AuthorTags.matches(WORK_START + 2, 7));
        assert!(
            authors(2, 7)
                .iter()
                .all(|f| !(f.role == "creator" && f.source == "primary" && f.confirmed))
        );
    }

    #[test]
    fn formula_oracle_matches_source_facts_without_sql() {
        for salt in [0, 1, 4095] {
            for work in 0..20_000 {
                let facts = authors(work, salt);
                let tags = tags(work, salt);
                let v = work + salt;
                let expected = facts.iter().any(|fact| {
                    fact.author == 0
                        && fact.role == "creator"
                        && fact.source == "primary"
                        && fact.confirmed
                }) && tags.contains(&0)
                    && tags.contains(&1)
                    && !tags.contains(&2)
                    && work % 3 == 2
                    && (20..90).contains(&(v % 101));
                assert_eq!(
                    Selection::AuthorTags.matches(WORK_START + work, salt),
                    expected
                );
                let sparse = facts.iter().any(|fact| {
                    fact.author == 255
                        && fact.role == "creator"
                        && fact.source == "primary"
                        && fact.confirmed
                });
                assert_eq!(
                    Selection::SparseAuthor.matches(WORK_START + work, salt),
                    sparse
                );
                let published = published(work, salt);
                let decoded = published.as_ref().and_then(|value| match value {
                    Value::Array(values) => values.iter().filter_map(Value::as_i64).min(),
                    value => value.as_i64(),
                });
                assert_eq!(time_key(work, salt), decoded);
            }
        }
    }

    #[test]
    fn shuffle_ascii_contract_uses_all_seed_bits() {
        let id = "00000000-0000-0000-0000-000000000001";
        // Independently calculated with Python hashlib.md5 over the contract ASCII.
        for (seed, expected) in [
            (0, "2d4b293b4cb244a7bb71e8e3c990d3e0"),
            (u64::MAX, "c6bd7a5081790679fba145837f71efde"),
        ] {
            let actual: String = shuffle_key(seed, id)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            assert_eq!(actual, expected);
        }
    }
}
