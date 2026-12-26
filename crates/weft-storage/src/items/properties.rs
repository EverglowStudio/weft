//! Bounded property trees: editable containers by default, explicit atomic registers.
//!
//! Deletion removes a map reference. Recreating the same key and container kind
//! reuses its mergeable identity and replaces the currently visible contents;
//! unobserved concurrent child edits can still survive. List insertion always
//! creates a new child identity. Atomic objects/arrays are single LWW values.
//!
//! These helpers mutate an attached transaction candidate. On any error the caller
//! must discard that candidate, just as for the other Item CRDT mutations.
use super::*;
use loro::{Container, ContainerTrait, LoroList, LoroMap, LoroText, LoroValue, ValueOrContainer};
use serde_json::{Map, Number, Value};
use std::collections::BTreeSet;

// The properties map is depth zero. Atomic JSON has the same depth/size bounds.
const MAX_PROPERTY_DEPTH: usize = 32;

struct Budget(usize);

impl Default for Budget {
    fn default() -> Self {
        Self(MAX_ITEM_PROPERTIES_BYTES)
    }
}

impl Budget {
    fn bytes(&mut self, count: usize) -> ItemResult<()> {
        self.0 = self.0.checked_sub(count).ok_or(ItemError::Capacity)?;
        Ok(())
    }

    fn depth(&self, depth: usize) -> ItemResult<()> {
        if depth > MAX_PROPERTY_DEPTH {
            return Err(ItemError::Capacity);
        }
        Ok(())
    }

    fn collection(&mut self, len: usize) -> ItemResult<()> {
        self.bytes(2)?;
        self.bytes(len.saturating_sub(1))
    }

    // Count the exact compact JSON UTF-8 representation before cloning strings.
    fn string(&mut self, value: &str) -> ItemResult<()> {
        self.bytes(2)?;
        for byte in value.bytes() {
            self.bytes(match byte {
                b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
                0..=31 => 6,
                _ => 1,
            })?;
        }
        Ok(())
    }

    fn key(&mut self, key: &str) -> ItemResult<()> {
        self.string(key)?;
        self.bytes(1)
    }
}

fn validate_key(key: &str) -> ItemResult<()> {
    if !crdt::valid_id(key) {
        return Err(ItemError::InvalidMutation);
    }
    Ok(())
}

fn prefixed(key: &str) -> String {
    let mut full = String::with_capacity(crdt::PROPERTY_PREFIX.len() + key.len());
    full.push_str(crdt::PROPERTY_PREFIX);
    full.push_str(key);
    full
}

fn validate_json(value: &Value, depth: usize, budget: &mut Budget) -> ItemResult<()> {
    budget.depth(depth)?;
    match value {
        Value::Null => budget.bytes(4),
        Value::Bool(value) => budget.bytes(if *value { 4 } else { 5 }),
        Value::Number(value) => budget.bytes(value.to_string().len()),
        Value::String(value) => budget.string(value),
        Value::Array(values) => {
            budget.collection(values.len())?;
            for value in values {
                validate_json(value, depth + 1, budget)?;
            }
            Ok(())
        }
        Value::Object(values) => {
            budget.collection(values.len())?;
            for (key, value) in values {
                budget.key(key)?;
                validate_json(value, depth + 1, budget)?;
            }
            Ok(())
        }
    }
}

fn validate_value(value: &ItemPropertyValue, depth: usize, budget: &mut Budget) -> ItemResult<()> {
    match value {
        ItemPropertyValue::Json(value) | ItemPropertyValue::Atomic(value) => {
            validate_json(value, depth, budget)
        }
        ItemPropertyValue::Text(value) => {
            budget.depth(depth)?;
            budget.string(value)
        }
    }
}

// Loro has no u64 scalar, and its Double equality treats -0.0 and 0.0 as equal.
// Fixed nine-byte registers preserve unsigned integers and every finite f64 bit
// pattern without decimal parsing. These are distinct from Loro's child markers.
fn number_register(tag: u8, bytes: [u8; 8]) -> LoroValue {
    let mut encoded = Vec::with_capacity(9);
    encoded.push(tag);
    encoded.extend_from_slice(&bytes);
    LoroValue::Binary(encoded.into())
}

fn atomic(value: &Value) -> ItemResult<LoroValue> {
    Ok(match value {
        Value::Null => LoroValue::Null,
        Value::Bool(value) => LoroValue::Bool(*value),
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                LoroValue::I64(value)
            } else if let Some(value) = value.as_u64() {
                number_register(b'u', value.to_be_bytes())
            } else {
                number_register(
                    b'f',
                    value
                        .as_f64()
                        .ok_or(ItemError::InvalidMutation)?
                        .to_bits()
                        .to_be_bytes(),
                )
            }
        }
        Value::String(value) => LoroValue::String(value.clone().into()),
        Value::Array(values) => LoroValue::List(
            values
                .iter()
                .map(atomic)
                .collect::<ItemResult<Vec<_>>>()?
                .into(),
        ),
        Value::Object(values) => LoroValue::Map(
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), atomic(value)?)))
                .collect::<ItemResult<Vec<_>>>()?
                .into(),
        ),
    })
}

// Loro encodes inert maps in native hash-table order, which varies with
// pointer width. Only registered definitions need identical Updates bytes.
const DEFINITION_TAG: u8 = b'd';

fn is_definition(meta: &LoroMap, key: &str) -> bool {
    key == SCHEMA_DEFINITION_PROPERTY
        && matches!(
            meta.get(crdt::SCHEMA_REGISTRATION),
            Some(ValueOrContainer::Value(LoroValue::String(_)))
        )
}

fn definition_bytes(value: &mut Value) -> ItemResult<Vec<u8>> {
    value.sort_all_objects();
    let mut bytes = transport::bounded_json(value, MAX_ITEM_PROPERTIES_BYTES)?;
    bytes.insert(0, DEFINITION_TAG);
    Ok(bytes)
}

fn atomic_property(meta: &LoroMap, key: &str, value: &Value) -> ItemResult<LoroValue> {
    if value.is_object() && is_definition(meta, key) {
        return Ok(LoroValue::Binary(
            definition_bytes(&mut value.clone())?.into(),
        ));
    }
    atomic(value)
}

fn read_property(
    meta: &LoroMap,
    key: &str,
    value: ValueOrContainer,
    budget: &mut Budget,
) -> ItemResult<Value> {
    if is_definition(meta, key) {
        match &value {
            ValueOrContainer::Value(LoroValue::Map(_)) => return Err(ItemError::Schema),
            ValueOrContainer::Value(LoroValue::Binary(bytes))
                if bytes.first() == Some(&DEFINITION_TAG) =>
            {
                let payload = &bytes[1..];
                if payload.len() > budget.0.min(MAX_ITEM_PROPERTIES_BYTES) {
                    return Err(ItemError::Capacity);
                }
                let mut object: Value =
                    serde_json::from_slice(payload).map_err(|_| ItemError::Schema)?;
                validate_json(&object, 1, budget)?;
                if !object.is_object() || definition_bytes(&mut object)? != bytes.as_slice() {
                    return Err(ItemError::Schema);
                }
                return Ok(object);
            }
            _ => {}
        }
    }
    read_value(value, 1, budget)
}

fn decode_number(bytes: &[u8]) -> ItemResult<Number> {
    if bytes.len() != 9 {
        return Err(ItemError::Schema);
    }
    let payload = bytes[1..].try_into().map_err(|_| ItemError::Schema)?;
    match bytes[0] {
        b'u' => Ok(Number::from(u64::from_be_bytes(payload))),
        b'f' => {
            Number::from_f64(f64::from_bits(u64::from_be_bytes(payload))).ok_or(ItemError::Schema)
        }
        _ => Err(ItemError::Schema),
    }
}

fn read_value(value: ValueOrContainer, depth: usize, budget: &mut Budget) -> ItemResult<Value> {
    budget.depth(depth)?;
    Ok(match value {
        ValueOrContainer::Container(Container::Map(map)) => {
            budget.collection(map.len())?;
            let mut values = Map::new();
            let mut result = Ok(());
            map.for_each(|key, value| {
                if result.is_ok() {
                    result = (|| {
                        if depth == 0 && !crdt::valid_id(key) {
                            return Err(ItemError::Schema);
                        }
                        budget.key(key)?;
                        values.insert(key.to_owned(), read_value(value, depth + 1, budget)?);
                        Ok(())
                    })();
                }
            });
            result?;
            Value::Object(values)
        }
        ValueOrContainer::Container(Container::List(list)) => {
            budget.collection(list.len())?;
            let mut values = Vec::with_capacity(list.len());
            for index in 0..list.len() {
                values.push(read_value(
                    list.get(index).ok_or(ItemError::Schema)?,
                    depth + 1,
                    budget,
                )?);
            }
            Value::Array(values)
        }
        ValueOrContainer::Container(Container::Text(text)) => {
            if text.len_utf8() > budget.0 {
                return Err(ItemError::Capacity);
            }
            let value = text.to_string();
            budget.string(&value)?;
            Value::String(value)
        }
        ValueOrContainer::Value(value) => match value {
            LoroValue::Null => {
                budget.bytes(4)?;
                Value::Null
            }
            LoroValue::Bool(value) => {
                budget.bytes(if value { 4 } else { 5 })?;
                Value::Bool(value)
            }
            LoroValue::I64(value) => {
                budget.bytes(value.to_string().len())?;
                Value::Number(value.into())
            }
            LoroValue::Binary(value) => {
                let number = decode_number(&value)?;
                budget.bytes(number.to_string().len())?;
                Value::Number(number)
            }
            LoroValue::String(value) => {
                budget.string(&value)?;
                Value::String(value.to_string())
            }
            // Inert Loro values are the explicit Atomic register representation.
            // They are never exposed as containers by path resolution.
            LoroValue::Map(values) => {
                budget.collection(values.len())?;
                let mut result = Map::new();
                for (key, value) in values.iter() {
                    budget.key(key)?;
                    result.insert(
                        key.clone(),
                        read_value(ValueOrContainer::Value(value.clone()), depth + 1, budget)?,
                    );
                }
                Value::Object(result)
            }
            LoroValue::List(values) => {
                budget.collection(values.len())?;
                let mut result = Vec::with_capacity(values.len());
                for value in values.iter() {
                    result.push(read_value(
                        ValueOrContainer::Value(value.clone()),
                        depth + 1,
                        budget,
                    )?);
                }
                Value::Array(result)
            }
            _ => return Err(ItemError::Schema),
        },
        _ => return Err(ItemError::Schema),
    })
}

pub(super) fn read(meta: &LoroMap) -> ItemResult<ItemProperties> {
    read_bounded(meta, &mut Budget(MAX_ITEM_SHARD_BYTES))
}

fn read_bounded(meta: &LoroMap, budget: &mut Budget) -> ItemResult<ItemProperties> {
    let count = meta
        .keys()
        .filter(|key| key.starts_with(crdt::PROPERTY_PREFIX))
        .count();
    budget.collection(count)?;
    if count == 0 {
        return Ok(ItemProperties::new());
    }
    let mut values = ItemProperties::new();
    let mut result = Ok(());
    meta.for_each(|key, value| {
        if result.is_ok()
            && let Some(prop_key) = key.strip_prefix(crdt::PROPERTY_PREFIX)
        {
            result = (|| {
                if !crdt::valid_id(prop_key) {
                    return Err(ItemError::Schema);
                }
                budget.key(prop_key)?;
                values.insert(
                    prop_key.to_owned(),
                    read_property(meta, prop_key, value, budget)?,
                );
                Ok(())
            })();
        }
    });
    result?;
    Ok(values)
}

fn write_limit(meta: &LoroMap, limit: usize) -> ItemResult<usize> {
    let mut budget = Budget(limit);
    read_bounded(meta, &mut budget)?;
    // Concurrent writes may already exceed local admission. A local edit can
    // recover that state one deletion or size reduction at a time.
    Ok((limit - budget.0).max(MAX_ITEM_PROPERTIES_BYTES))
}

// A value assignment deliberately replaces a scalar/Atomic or regular child.
// Existing mergeable children remain in place so same-key concurrent creation
// and recursive writes address the same identity. Switching kind or deleting a
// key hides the old child; re-ensuring its kind resurfaces its preserved state.
fn prepare_container(map: &LoroMap, key: &str) -> ItemResult<()> {
    match map.get(key) {
        None => Ok(()),
        Some(ValueOrContainer::Container(value)) if value.id().is_mergeable() => Ok(()),
        _ => map.delete(key).map_err(|_| ItemError::Crdt),
    }
}

fn replace_map<'a>(
    map: &LoroMap,
    values: impl Iterator<Item = (&'a str, &'a Value)>,
) -> ItemResult<()> {
    // Also bound materialization when reactivating previously hidden state.
    if map.len() > MAX_ITEM_SHARD_BYTES {
        return Err(ItemError::Capacity);
    }
    let mut removed = BTreeSet::new();
    let mut keys = Budget(MAX_ITEM_SHARD_BYTES);
    for key in map.keys() {
        keys.key(&key)?;
        removed.insert(key.to_string());
    }
    for (key, value) in values {
        removed.remove(key);
        map_json(map, key, value)?;
    }
    for key in removed {
        map.delete(&key).map_err(|_| ItemError::Crdt)?;
    }
    Ok(())
}

fn replace_list(list: &LoroList, values: &[Value]) -> ItemResult<()> {
    if list.len() > MAX_ITEM_SHARD_BYTES {
        return Err(ItemError::Capacity);
    }
    list.clear().map_err(|_| ItemError::Crdt)?;
    initialize_list(list, values)
}

fn replace_text(text: &LoroText, value: &str) -> ItemResult<()> {
    if text.len_utf8() > MAX_ITEM_SHARD_BYTES {
        return Err(ItemError::Capacity);
    }
    if text.len_unicode() != 0 {
        text.delete(0, text.len_unicode())
            .map_err(|_| ItemError::Crdt)?;
    }
    if !value.is_empty() {
        text.insert(0, value).map_err(|_| ItemError::Crdt)?;
    }
    Ok(())
}

fn map_json(map: &LoroMap, key: &str, value: &Value) -> ItemResult<()> {
    match value {
        Value::Object(values) => {
            prepare_container(map, key)?;
            let child = map.ensure_mergeable_map(key).map_err(|_| ItemError::Crdt)?;
            replace_map(
                &child,
                values.iter().map(|(key, value)| (key.as_str(), value)),
            )
        }
        Value::Array(values) => {
            prepare_container(map, key)?;
            let child = map
                .ensure_mergeable_list(key)
                .map_err(|_| ItemError::Crdt)?;
            replace_list(&child, values)
        }
        _ => map.insert(key, atomic(value)?).map_err(|_| ItemError::Crdt),
    }
}

fn map_value(map: &LoroMap, key: &str, value: &ItemPropertyValue) -> ItemResult<()> {
    match value {
        ItemPropertyValue::Json(value) => map_json(map, key, value),
        ItemPropertyValue::Atomic(value) => {
            map.insert(key, atomic(value)?).map_err(|_| ItemError::Crdt)
        }
        ItemPropertyValue::Text(value) => {
            prepare_container(map, key)?;
            let child = map
                .ensure_mergeable_text(key)
                .map_err(|_| ItemError::Crdt)?;
            replace_text(&child, value)
        }
    }
}

fn initialize_map_value(map: &LoroMap, key: &str, value: &Value) -> ItemResult<()> {
    match value {
        Value::Object(values) => {
            let child = map.ensure_mergeable_map(key).map_err(|_| ItemError::Crdt)?;
            initialize_map(&child, values)
        }
        Value::Array(values) => {
            let child = map
                .ensure_mergeable_list(key)
                .map_err(|_| ItemError::Crdt)?;
            initialize_list(&child, values)
        }
        _ => map.insert(key, atomic(value)?).map_err(|_| ItemError::Crdt),
    }
}

fn initialize_map(map: &LoroMap, values: &Map<String, Value>) -> ItemResult<()> {
    for (key, value) in values {
        initialize_map_value(map, key, value)?;
    }
    Ok(())
}

fn initialize_list(list: &LoroList, values: &[Value]) -> ItemResult<()> {
    for (index, value) in values.iter().enumerate() {
        list_json(list, index, value)?;
    }
    Ok(())
}

fn list_json(list: &LoroList, index: usize, value: &Value) -> ItemResult<()> {
    match value {
        Value::Object(values) => {
            let child = list
                .insert_container(index, LoroMap::new())
                .map_err(|_| ItemError::Crdt)?;
            initialize_map(&child, values)
        }
        Value::Array(values) => {
            let child = list
                .insert_container(index, LoroList::new())
                .map_err(|_| ItemError::Crdt)?;
            initialize_list(&child, values)
        }
        _ => list
            .insert(index, atomic(value)?)
            .map_err(|_| ItemError::Crdt),
    }
}

fn list_value(list: &LoroList, index: usize, value: &ItemPropertyValue) -> ItemResult<()> {
    match value {
        ItemPropertyValue::Json(value) => list_json(list, index, value),
        ItemPropertyValue::Atomic(value) => list
            .insert(index, atomic(value)?)
            .map_err(|_| ItemError::Crdt),
        ItemPropertyValue::Text(value) => {
            let child = list
                .insert_container(index, LoroText::new())
                .map_err(|_| ItemError::Crdt)?;
            replace_text(&child, value)
        }
    }
}

/// Initialize a newly allocated entity. The input is the complete property
/// tree, so its admission limits can be checked before writing any properties.
pub(super) fn validate_map(values: &ItemProperties) -> ItemResult<()> {
    let mut budget = Budget::default();
    budget.collection(values.len())?;
    for (key, value) in values {
        validate_key(key)?;
        budget.key(key)?;
        validate_json(value, 1, &mut budget)?;
    }
    Ok(())
}

pub(super) fn initialize_validated(
    meta: &LoroMap,
    values: &ItemProperties,
    atomic_keys: Option<&BTreeSet<String>>,
) -> ItemResult<()> {
    for (key, value) in values {
        let property = prefixed(key);
        if atomic_keys.is_some_and(|keys| keys.contains(key)) {
            meta.insert(&property, atomic_property(meta, key, value)?)
                .map_err(crdt::loro_error)?;
        } else {
            initialize_map_value(meta, &property, value)?;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn initialize(meta: &LoroMap, values: &ItemProperties) -> ItemResult<()> {
    validate_map(values)?;
    initialize_validated(meta, values, None)
}

pub(super) fn set(meta: &LoroMap, key: &str, value: Option<&Value>) -> ItemResult<()> {
    validate_key(key)?;
    let limit = write_limit(meta, MAX_ITEM_SHARD_BYTES)?;
    if let Some(value) = value {
        let mut budget = Budget(limit);
        budget.collection(1)?;
        budget.key(key)?;
        validate_json(value, 1, &mut budget)?;
    }
    let full = prefixed(key);
    if value.is_none() && meta.get(&full).is_none() {
        return Ok(());
    }
    match value {
        Some(value) => map_json(meta, &full, value)?,
        None => meta.delete(&full).map_err(|_| ItemError::Crdt)?,
    }
    write_limit(meta, limit).map(|_| ())
}

fn validate_mutations(mutations: &[ItemPropertyMutation], limit: usize) -> ItemResult<()> {
    if mutations.is_empty() {
        return Err(ItemError::InvalidMutation);
    }
    if mutations.len() > MAX_ITEM_MUTATIONS {
        return Err(ItemError::Capacity);
    }
    let mut budget = Budget(limit);
    for mutation in mutations {
        let path = match mutation {
            ItemPropertyMutation::MapSet { path, key, value } => {
                if path.is_empty() {
                    validate_key(key)?;
                }
                budget.key(key)?;
                validate_value(value, path.len() + 1, &mut budget)?;
                path
            }
            ItemPropertyMutation::MapDelete { path, key } => {
                if path.is_empty() {
                    validate_key(key)?;
                }
                budget.key(key)?;
                path
            }
            ItemPropertyMutation::ListInsert { path, values, .. } => {
                budget.collection(values.len())?;
                for value in values {
                    validate_value(value, path.len() + 1, &mut budget)?;
                }
                path
            }
            ItemPropertyMutation::TextInsert { path, text, .. } => {
                budget.string(text)?;
                path
            }
            ItemPropertyMutation::ListDelete { path, .. }
            | ItemPropertyMutation::TextDelete { path, .. } => path,
        };
        budget.depth(path.len())?;
        for (index, segment) in path.iter().enumerate() {
            if let ItemPropertyPathSegment::Key(key) = segment {
                if index == 0 {
                    validate_key(key)?;
                }
                budget.string(key)?;
            }
        }
    }
    Ok(())
}

fn resolve(meta: &LoroMap, path: &[ItemPropertyPathSegment]) -> ItemResult<Container> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(Container::Map(meta.clone()));
    };
    let ItemPropertyPathSegment::Key(key) = first else {
        return Err(ItemError::InvalidMutation);
    };
    let mut current = match meta.get(&prefixed(key)) {
        Some(ValueOrContainer::Container(container)) => container,
        _ => return Err(ItemError::InvalidMutation),
    };
    for segment in rest {
        let next = match (&current, segment) {
            (Container::Map(map), ItemPropertyPathSegment::Key(key)) => map.get(key),
            (Container::List(list), ItemPropertyPathSegment::Index(index)) => {
                list.get(*index as usize)
            }
            _ => return Err(ItemError::InvalidMutation),
        };
        current = match next {
            Some(ValueOrContainer::Container(container)) => container,
            _ => return Err(ItemError::InvalidMutation),
        };
    }
    Ok(current)
}

fn range(index: u32, len: u32, size: usize) -> ItemResult<()> {
    if u64::from(index) + u64::from(len) > size as u64 {
        return Err(ItemError::InvalidMutation);
    }
    Ok(())
}

pub(super) fn edit(meta: &LoroMap, mutations: &[ItemPropertyMutation]) -> ItemResult<()> {
    let mut limit = write_limit(meta, MAX_ITEM_SHARD_BYTES)?;
    validate_mutations(mutations, limit)?;
    for mutation in mutations {
        match mutation {
            ItemPropertyMutation::MapSet { path, key, value } => {
                if path.is_empty() {
                    if let ItemPropertyValue::Atomic(value) = value {
                        meta.insert(&prefixed(key), atomic_property(meta, key, value)?)
                            .map_err(|_| ItemError::Crdt)?;
                    } else {
                        map_value(meta, &prefixed(key), value)?;
                    }
                } else {
                    let Container::Map(map) = resolve(meta, path)? else {
                        return Err(ItemError::InvalidMutation);
                    };
                    map_value(&map, key, value)?;
                }
            }
            ItemPropertyMutation::MapDelete { path, key } => {
                if path.is_empty() {
                    let full = prefixed(key);
                    if meta.get(&full).is_some() {
                        meta.delete(&full).map_err(|_| ItemError::Crdt)?;
                    }
                } else {
                    let Container::Map(map) = resolve(meta, path)? else {
                        return Err(ItemError::InvalidMutation);
                    };
                    map.delete(key).map_err(|_| ItemError::Crdt)?;
                }
            }
            ItemPropertyMutation::ListInsert {
                path,
                index,
                values,
            } => {
                let Container::List(list) = resolve(meta, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, 0, list.len())?;
                for (offset, value) in values.iter().enumerate() {
                    list_value(&list, *index as usize + offset, value)?;
                }
            }
            ItemPropertyMutation::ListDelete { path, index, len } => {
                let Container::List(list) = resolve(meta, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, *len, list.len())?;
                if *len != 0 {
                    list.delete(*index as usize, *len as usize)
                        .map_err(|_| ItemError::Crdt)?;
                }
            }
            ItemPropertyMutation::TextInsert { path, index, text } => {
                let Container::Text(value) = resolve(meta, path)? else {
                    return Err(ItemError::InvalidMutation);
                };
                range(*index, 0, value.len_unicode())?;
                if !text.is_empty() {
                    value
                        .insert(*index as usize, text)
                        .map_err(|_| ItemError::Crdt)?;
                }
            }
            ItemPropertyMutation::TextDelete { path, index, len } => {
                let Container::Text(value) = resolve(meta, path)? else {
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
        limit = write_limit(meta, limit)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "properties_tests.rs"]
mod tests;
