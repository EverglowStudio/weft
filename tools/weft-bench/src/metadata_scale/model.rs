//! Deterministic source facts. No Store, SQL, query builder or receipt dependencies.
use serde_json::{Value, json};
use weft_storage::items::*;

pub(super) const FOLDERS: u64 = 192;
pub(super) const CHAIN_END: u64 = 96;
pub(super) const LARGE: u64 = 97;
pub(super) const SMALL: u64 = 98;
pub(super) const WIDE_START: u64 = 99;
pub(super) const SCOPE_ROOT: u64 = 190;
pub(super) const WRONG_RELATION: &str = "fixture:scope_bridge";
pub(super) const DELETED_BRIDGE: &str = "scope-deleted-bridge";
pub(super) const DELETED_EDGE: &str = "scope-deleted-edge";
pub(super) const AUTHORS: u64 = 256;
pub(super) const TAGS: u64 = 256;
pub(super) const AUTHOR_START: u64 = 1 + FOLDERS;
pub(super) const TAG_START: u64 = AUTHOR_START + AUTHORS;
pub(super) const WORK_START: u64 = TAG_START + TAGS;
pub(super) const WORK: &str = "fixture:work";
pub(super) const AUTHOR: &str = "fixture:author";
pub(super) const TAG: &str = "fixture:tag";
pub(super) const AUTHORED: &str = "fixture:authored";
pub(super) const TAGGED: &str = "fixture:tagged";
pub(super) const ASSERTION: &str = "fixture:assertion";
pub(super) const ENTITY: &str = "fixture:entity";
pub(super) const INPUT_VERSION: &str = "metadata-query-source-v3";
pub(super) const MANIFEST_FORMAT: u32 = 4;

pub(super) fn salt(seed: &str) -> u64 {
    u64::from_le_bytes(
        blake3::hash(seed.as_bytes()).as_bytes()[..8]
            .try_into()
            .unwrap(),
    ) % 4096
}

pub(super) fn variant(work: u64, salt: u64) -> u64 {
    work + salt
}

pub(super) fn types(index: u64) -> Vec<String> {
    let mut result = if index < AUTHOR_START {
        vec![DIRECTORY_TYPE.into(), "fixture:folder".into()]
    } else if index < TAG_START {
        vec![AUTHOR.into()]
    } else if index < WORK_START {
        vec![TAG.into()]
    } else {
        vec![
            WORK.into(),
            format!("fixture:media-{}", (index - WORK_START) % 3),
        ]
    };
    result.push(ENTITY.into());
    result.sort();
    result
}

pub(super) fn temp_id(index: u64) -> String {
    format!("fixture-{index:09}")
}

pub(super) fn title(index: u64, salt: u64) -> String {
    if index < WORK_START {
        return temp_id(index);
    }
    // Empty titles, byte-order differences, and many ties deliberately coexist.
    const TITLES: [&str; 12] = [
        "", "A", "a", "10", "2", "é", "e\u{301}", "作品", "🙂", "Z", "alpha", "α",
    ];
    TITLES[(variant(index - WORK_START, salt) % TITLES.len() as u64) as usize].into()
}

pub(super) fn primary_parent(work: u64) -> u64 {
    if work.is_multiple_of(2048) {
        SMALL
    } else if work.is_multiple_of(8) {
        CHAIN_END
    } else if work.is_multiple_of(4) {
        0
    } else {
        WIDE_START + work / 4 % (FOLDERS - WIDE_START + 1)
    }
}

/// Ordered parent assertions, including parallel sources and multiple parents.
pub(super) fn directory_parents(index: u64) -> Vec<u64> {
    if index == 0 || (AUTHOR_START..WORK_START).contains(&index) {
        return vec![];
    }
    if index < AUTHOR_START {
        let mut parents = vec![match index {
            1..=CHAIN_END => index - 1,
            LARGE | SMALL => 0,
            _ => LARGE,
        }];
        if index == 48 {
            parents.push(CHAIN_END);
        } // A bounded graph with an actual cycle.
        if index == LARGE {
            parents.push(0);
        }
        return parents;
    }
    let work = index - WORK_START;
    let parent = primary_parent(work);
    let mut parents = vec![parent];
    if work.is_multiple_of(4093) && parent != SMALL {
        parents.push(SMALL);
    }
    if work.is_multiple_of(127) {
        parents.push(parent);
    }
    parents
}

pub(super) fn author(work: u64, salt: u64) -> u64 {
    let v = variant(work, salt);
    if v.is_multiple_of(5) {
        1 + v / 5 % (AUTHORS - 1)
    } else {
        0
    }
}

#[derive(Clone)]
pub(super) struct AuthorFact {
    pub author: u64,
    pub role: &'static str,
    pub source: &'static str,
    pub confirmed: bool,
}

pub(super) fn authors(work: u64, salt: u64) -> Vec<AuthorFact> {
    let v = variant(work, salt);
    let author = author(work, salt);
    let mut facts = vec![AuthorFact {
        author,
        role: "creator",
        source: if v % 8 == 2 { "archive" } else { "primary" },
        confirmed: v % 8 != 1,
    }];
    if v % 8 == 1 {
        // No single edge satisfies creator AND primary AND confirmed.
        facts.push(AuthorFact {
            author,
            role: "editor",
            source: "primary",
            confirmed: true,
        });
    }
    if v % 8 == 3 {
        facts.push(AuthorFact {
            author,
            role: "creator",
            source: "secondary",
            confirmed: true,
        });
        facts.push(facts[0].clone());
    }
    if v.is_multiple_of(97) {
        facts.push(AuthorFact {
            author: 1 + (author + 17) % (AUTHORS - 1),
            role: "creator",
            source: "primary",
            confirmed: true,
        });
    }
    facts
}

pub(super) fn tags(work: u64, salt: u64) -> Vec<u64> {
    let v = variant(work, salt);
    let mut tags = vec![0]; // Hot tag, intentionally low selectivity.
    if !v.is_multiple_of(4) {
        tags.push(1);
    }
    if v.is_multiple_of(7) {
        tags.push(2);
    } // Exclusion tag.
    tags.push(3 + v / 32 % (TAGS - 3));
    if v.is_multiple_of(257) {
        tags.push(1);
    } // A duplicate assertion, not a new target.
    tags
}

pub(super) fn published(work: u64, salt: u64) -> Option<Value> {
    let v = variant(work, salt);
    let base = 1_700_000_000_000i64 + (v / 12 % 7) as i64;
    match v % 12 {
        0 => None,
        1 => Some(Value::Null),
        2 => Some(json!("not-a-time")),
        3 => Some(json!(u64::MAX)),
        4 => Some(json!(9_007_199_254_740_993i64 + (v / 12 % 3) as i64)),
        5 => Some(json!(i64::MAX - (v / 12 % 3) as i64)),
        6 => Some(json!(i64::MIN + (v / 12 % 3) as i64)),
        7 => Some(json!([base + 1, base, null, "ignored"])),
        8 => Some(json!([-7, -7, 8])),
        9 => Some(json!(0)),
        _ => Some(json!(base)),
    }
}

/// Deliberately derives the expected time from the formula, not JSON/SQL decoding.
pub(super) fn time_key(work: u64, salt: u64) -> Option<i64> {
    let v = variant(work, salt);
    match v % 12 {
        0..=3 => None,
        4 => Some(9_007_199_254_740_993i64 + (v / 12 % 3) as i64),
        5 => Some(i64::MAX - (v / 12 % 3) as i64),
        6 => Some(i64::MIN + (v / 12 % 3) as i64),
        8 => Some(-7),
        9 => Some(0),
        _ => Some(1_700_000_000_000 + (v / 12 % 7) as i64),
    }
}

pub(super) fn properties(index: u64, seed: &str) -> ItemProperties {
    let salt = salt(seed);
    let mut props = ItemProperties::from([
        ("ordinal".into(), json!(index)),
        ("fixture_seed".into(), json!(seed)),
    ]);
    if index >= WORK_START {
        let work = index - WORK_START;
        let v = variant(work, salt);
        props.extend(ItemProperties::from([
            ("rating".into(), json!(v % 101)),
            ("featured".into(), json!(v.is_multiple_of(7))),
            ("author_ordinal".into(), json!(author(work, salt))),
            ("tag_ordinals".into(), json!(tags(work, salt))),
            ("nested".into(), json!({"rank": v % 13, "counter": 0, "local_index": 0, "sync_index": 0, "labels": ["seed", format!("bucket-{}", v % 17)]})),
        ]));
        if let Some(value) = published(work, salt) {
            props.insert("published".into(), value);
        }
    }
    props
}
