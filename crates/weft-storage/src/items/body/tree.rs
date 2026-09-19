//! Restricted Map/List/Text trees and precise operations on attached Loro containers.
use super::*;
use loro::{Container, LoroList, LoroMap, LoroValue, ValueOrContainer};
use std::collections::BTreeMap;

#[derive(Default)]
struct Budget {
    nodes: usize,
    text: usize,
    keys: usize,
}
impl Budget {
    fn visit(&mut self, depth: usize) -> ItemResult<()> {
        self.nodes += 1;
        if depth > MAX_ITEM_BODY_DEPTH || self.nodes > MAX_ITEM_BODY_NODES {
            return Err(ItemError::Capacity);
        }
        Ok(())
    }
    fn text(&mut self, text: &str) -> ItemResult<()> {
        self.text = self
            .text
            .checked_add(text.len())
            .ok_or(ItemError::Capacity)?;
        crdt::validate_text(text, MAX_ITEM_BODY_BYTES)?;
        if self.text > MAX_ITEM_BODY_BYTES {
            return Err(ItemError::Capacity);
        }
        Ok(())
    }
    fn key(&mut self, key: &str) -> ItemResult<()> {
        validate_field(key)?;
        self.keys = self
            .keys
            .checked_add(key.len())
            .ok_or(ItemError::Capacity)?;
        if self.keys > MAX_ITEM_BODY_PROJECTION_BYTES {
            return Err(ItemError::Capacity);
        }
        Ok(())
    }
}

fn validate_field(key: &str) -> ItemResult<()> {
    if key.is_empty() {
        return Err(ItemError::InvalidMutation);
    }
    crdt::validate_text(key, MAX_ITEM_TITLE_BYTES)
}

fn validate_value(value: &ItemBodyValue, depth: usize, budget: &mut Budget) -> ItemResult<()> {
    budget.visit(depth)?;
    match value {
        ItemBodyValue::Null | ItemBodyValue::Bool(_) | ItemBodyValue::Integer(_) => {}
        ItemBodyValue::Text(text) => budget.text(text)?,
        ItemBodyValue::Map(values) => {
            for (key, value) in values {
                budget.key(key)?;
                validate_value(value, depth + 1, budget)?;
            }
        }
        ItemBodyValue::List(values) => {
            for value in values {
                validate_value(value, depth + 1, budget)?;
            }
        }
    }
    Ok(())
}

impl ItemBodyValue {
    /// Validate the same finite tree contract used for local edits and remote projections.
    pub fn validate(&self) -> ItemResult<()> {
        validate_value(self, 0, &mut Budget::default())?;
        if serde_json::to_vec(self)
            .map_err(|_| ItemError::InvalidMutation)?
            .len()
            > MAX_ITEM_BODY_PROJECTION_BYTES
        {
            return Err(ItemError::Capacity);
        }
        Ok(())
    }
}

impl ItemBodyMutation {
    /// Validate a whole command before touching a CRDT candidate or starting a transaction.
    pub fn validate_batch(mutations: &[Self]) -> ItemResult<()> {
        if mutations.is_empty() {
            return Err(ItemError::InvalidMutation);
        }
        if mutations.len() > MAX_ITEM_BODY_MUTATIONS {
            return Err(ItemError::Capacity);
        }
        let mut budget = Budget::default();
        for mutation in mutations {
            let path = match mutation {
                Self::MapSet { path, key, value } => {
                    budget.key(key)?;
                    validate_value(value, path.len() + 1, &mut budget)?;
                    path
                }
                Self::MapDelete { path, key } => {
                    budget.key(key)?;
                    path
                }
                Self::ListInsert { path, values, .. } => {
                    for value in values {
                        validate_value(value, path.len() + 1, &mut budget)?;
                    }
                    path
                }
                Self::TextInsert { path, text, .. } => {
                    budget.text(text)?;
                    path
                }
                Self::ListDelete { path, .. } | Self::TextDelete { path, .. } => path,
            };
            if path.len() > MAX_ITEM_BODY_DEPTH {
                return Err(ItemError::Capacity);
            }
            for segment in path {
                if let ItemBodyPathSegment::Key(key) = segment {
                    budget.key(key)?;
                }
            }
        }
        if serde_json::to_vec(mutations)
            .map_err(|_| ItemError::InvalidMutation)?
            .len()
            > MAX_ITEM_BODY_PROJECTION_BYTES
        {
            return Err(ItemError::Capacity);
        }
        Ok(())
    }
}

fn read(value: ValueOrContainer, depth: usize, budget: &mut Budget) -> ItemResult<ItemBodyValue> {
    budget.visit(depth)?;
    Ok(match value {
        ValueOrContainer::Value(LoroValue::Null) => ItemBodyValue::Null,
        ValueOrContainer::Value(LoroValue::Bool(value)) => ItemBodyValue::Bool(value),
        ValueOrContainer::Value(LoroValue::I64(value)) => ItemBodyValue::Integer(value),
        ValueOrContainer::Container(Container::Text(text)) => {
            // Check bytes before materializing a possibly oversized imported text.
            if text.len_utf8() > MAX_ITEM_BODY_BYTES {
                return Err(ItemError::Capacity);
            }
            let text = text.to_string();
            budget.text(&text)?;
            ItemBodyValue::Text(text)
        }
        ValueOrContainer::Container(Container::Map(map)) => {
            if map.len() > MAX_ITEM_BODY_NODES.saturating_sub(budget.nodes) {
                return Err(ItemError::Capacity);
            }
            let mut entries = BTreeMap::new();
            let mut result: ItemResult<()> = Ok(());
            map.for_each(|key, value| {
                if result.is_ok() {
                    result = (|| {
                        budget.key(key)?;
                        entries.insert(key.to_owned(), read(value, depth + 1, budget)?);
                        Ok(())
                    })();
                }
            });
            result?;
            ItemBodyValue::Map(entries)
        }
        ValueOrContainer::Container(Container::List(list)) => {
            if list.len() > MAX_ITEM_BODY_NODES.saturating_sub(budget.nodes) {
                return Err(ItemError::Capacity);
            }
            let mut entries = Vec::with_capacity(list.len());
            for index in 0..list.len() {
                entries.push(read(
                    list.get(index).ok_or(ItemError::Schema)?,
                    depth + 1,
                    budget,
                )?);
            }
            ItemBodyValue::List(entries)
        }
        // Atomic strings/JSON, movable lists, graphs, counters and rich object values
        // do not belong to this body schema.
        _ => return Err(ItemError::Schema),
    })
}

pub(super) fn project(map: LoroMap) -> ItemResult<String> {
    let value = read(
        ValueOrContainer::Container(Container::Map(map)),
        0,
        &mut Budget::default(),
    )?;
    let json = serde_json::to_string(&value).map_err(|_| ItemError::Schema)?;
    if json.len() > MAX_ITEM_BODY_PROJECTION_BYTES {
        return Err(ItemError::Capacity);
    }
    Ok(json)
}

pub(super) fn decode(json: &str) -> ItemResult<ItemBodyValue> {
    if json.len() > MAX_ITEM_BODY_PROJECTION_BYTES {
        return Err(ItemError::Capacity);
    }
    let value: ItemBodyValue = serde_json::from_str(json).map_err(|_| ItemError::Schema)?;
    if !matches!(value, ItemBodyValue::Map(_)) {
        return Err(ItemError::Schema);
    }
    value.validate()?;
    Ok(value)
}

fn resolve(root: &LoroMap, path: &[ItemBodyPathSegment]) -> ItemResult<Container> {
    let mut current = Container::Map(root.clone());
    for segment in path {
        let next = match (&current, segment) {
            (Container::Map(map), ItemBodyPathSegment::Key(key)) => map.get(key),
            (Container::List(list), ItemBodyPathSegment::Index(index)) => list.get(*index as usize),
            _ => return Err(ItemError::InvalidMutation),
        };
        current = match next {
            Some(ValueOrContainer::Container(container)) => container,
            _ => return Err(ItemError::InvalidMutation),
        };
    }
    Ok(current)
}

// Map and list insertions use the same recursive value contract and attached containers.
macro_rules! insert_value {
    ($parent:expr, $at:expr, $value:expr) => {
        match $value {
            ItemBodyValue::Null => $parent
                .insert($at, LoroValue::Null)
                .map_err(|_| ItemError::Crdt),
            ItemBodyValue::Bool(value) => $parent.insert($at, *value).map_err(|_| ItemError::Crdt),
            ItemBodyValue::Integer(value) => {
                $parent.insert($at, *value).map_err(|_| ItemError::Crdt)
            }
            ItemBodyValue::Text(value) => {
                let text = $parent
                    .insert_container($at, LoroText::new())
                    .map_err(|_| ItemError::Crdt)?;
                if !value.is_empty() {
                    text.insert(0, value).map_err(|_| ItemError::Crdt)?;
                }
                Ok(())
            }
            ItemBodyValue::Map(values) => {
                let map = $parent
                    .insert_container($at, LoroMap::new())
                    .map_err(|_| ItemError::Crdt)?;
                for (key, value) in values {
                    map_insert(&map, key, value)?;
                }
                Ok(())
            }
            ItemBodyValue::List(values) => {
                let list = $parent
                    .insert_container($at, LoroList::new())
                    .map_err(|_| ItemError::Crdt)?;
                for (index, value) in values.iter().enumerate() {
                    list_insert(&list, index, value)?;
                }
                Ok(())
            }
        }
    };
}
fn map_insert(map: &LoroMap, key: &str, value: &ItemBodyValue) -> ItemResult<()> {
    insert_value!(map, key, value)
}
fn list_insert(list: &LoroList, index: usize, value: &ItemBodyValue) -> ItemResult<()> {
    insert_value!(list, index, value)
}
fn range(index: u32, len: u32, size: usize) -> ItemResult<()> {
    if u64::from(index) + u64::from(len) > size as u64 {
        return Err(ItemError::InvalidMutation);
    }
    Ok(())
}

pub(super) fn apply(root: &LoroMap, mutations: &[ItemBodyMutation]) -> ItemResult<()> {
    for mutation in mutations {
        match mutation {
            ItemBodyMutation::MapSet { path, key, value } => {
                let Container::Map(map) = resolve(root, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                map_insert(&map, key, value)?;
            }
            ItemBodyMutation::MapDelete { path, key } => {
                let Container::Map(map) = resolve(root, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                map.delete(key).map_err(|_| ItemError::Crdt)?;
            }
            ItemBodyMutation::ListInsert {
                path,
                index,
                values,
            } => {
                let Container::List(list) = resolve(root, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, 0, list.len())?;
                for (offset, value) in values.iter().enumerate() {
                    list_insert(&list, *index as usize + offset, value)?;
                }
            }
            ItemBodyMutation::ListDelete { path, index, len } => {
                let Container::List(list) = resolve(root, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, *len, list.len())?;
                if *len != 0 {
                    list.delete(*index as usize, *len as usize)
                        .map_err(|_| ItemError::Crdt)?;
                }
            }
            ItemBodyMutation::TextInsert { path, index, text } => {
                let Container::Text(value) = resolve(root, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, 0, value.len_unicode())?;
                if !text.is_empty() {
                    value
                        .insert(*index as usize, text)
                        .map_err(|_| ItemError::Crdt)?;
                }
            }
            ItemBodyMutation::TextDelete { path, index, len } => {
                let Container::Text(value) = resolve(root, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, *len, value.len_unicode())?;
                if *len != 0 {
                    value
                        .delete(*index as usize, *len as usize)
                        .map_err(|_| ItemError::Crdt)?;
                }
            }
        }
    }
    Ok(())
}
