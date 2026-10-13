use super::*;
use loro::{ID, VersionVector};
use std::collections::BTreeMap;

pub(super) fn namespace(value: &str) -> PrivateResult<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(PrivateError::Invalid);
    }
    Ok(())
}

pub(super) fn uuid(value: &str) -> PrivateResult<()> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value) {
        Ok(())
    } else {
        Err(PrivateError::Invalid)
    }
}

pub(super) fn scope(scope: &AccountPrivateScope) -> PrivateResult<()> {
    namespace(&scope.space.app_id)?;
    namespace(&scope.space.workspace_id)?;
    uuid(&scope.account_id)
}

pub(super) fn binding(binding: &AccountBinding) -> PrivateResult<()> {
    namespace(&binding.provider)?;
    if binding.remote_id.is_empty()
        || binding.remote_id.len() > 1024
        || binding.remote_id.chars().any(char::is_control)
    {
        return Err(PrivateError::Invalid);
    }
    Ok(())
}

pub(super) fn key(key: &PrivateKey) -> PrivateResult<()> {
    scope(&key.scope)?;
    namespace(&key.resource)
}

pub(super) fn resources(resources: &[String]) -> PrivateResult<()> {
    if resources.is_empty() || resources.len() > MAX_RESOURCES {
        return Err(PrivateError::Capacity);
    }
    let mut previous: Option<&str> = None;
    for resource in resources {
        namespace(resource)?;
        if previous.is_some_and(|p| p >= resource.as_str()) {
            return Err(PrivateError::Invalid);
        }
        previous = Some(resource);
    }
    Ok(())
}

/// Canonicalize JSON objects without changing array order or any business field.
pub fn canonical_payload(bytes: &[u8]) -> PrivateResult<Vec<u8>> {
    if bytes.is_empty() || bytes.len() > MAX_PAYLOAD_BYTES {
        return Err(PrivateError::Capacity);
    }
    let mut value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| PrivateError::Invalid)?;
    if !value.is_object() {
        return Err(PrivateError::Invalid);
    }
    fn sort(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                for child in map.values_mut() {
                    sort(child);
                }
                map.sort_keys();
            }
            serde_json::Value::Array(array) => array.iter_mut().for_each(sort),
            _ => {}
        }
    }
    sort(&mut value);
    let bytes = serde_json::to_vec(&value).map_err(|_| PrivateError::Invalid)?;
    if bytes.len() > MAX_PAYLOAD_BYTES {
        return Err(PrivateError::Capacity);
    }
    Ok(bytes)
}

pub(super) fn vector(clock: &[Dot]) -> PrivateResult<VersionVector> {
    if clock.len() > MAX_CLOCK_WRITERS {
        return Err(PrivateError::Capacity);
    }
    let mut result = VersionVector::default();
    let mut previous = None;
    for dot in clock {
        if dot.counter == 0
            || dot.counter > i32::MAX as u32
            || previous.is_some_and(|w| w >= dot.writer)
        {
            return Err(PrivateError::Invalid);
        }
        result.set_last(ID::new(dot.writer, dot.counter as i32 - 1));
        previous = Some(dot.writer);
    }
    Ok(result)
}

pub(super) fn clock(vv: &VersionVector) -> PrivateResult<Clock> {
    let mut result: Clock = vv
        .iter()
        .filter(|(_, end)| **end > 0)
        .map(|(&writer, &end)| Dot {
            writer,
            counter: end as u32,
        })
        .collect();
    result.sort_unstable_by_key(|d| d.writer);
    vector(&result)?;
    Ok(result)
}

pub(super) fn phase(state: &PrivateState) -> PrivatePhase {
    match state.candidates.first() {
        Some(first)
            if state
                .candidates
                .iter()
                .all(|candidate| candidate.payload == first.payload) =>
        {
            PrivatePhase::Ready
        }
        Some(_) => PrivatePhase::Conflict,
        None if !state.delete_clock.is_empty() => PrivatePhase::Deleted,
        None => PrivatePhase::Missing,
    }
}

pub(super) fn validate(state: &PrivateState) -> PrivateResult<()> {
    key(&state.key)?;
    binding(&state.binding)?;
    let seen = vector(&state.clock)?;
    let deleted = vector(&state.delete_clock)?;
    if !seen.includes_vv(&deleted) {
        return Err(PrivateError::Invalid);
    }
    if state.candidates.len() > MAX_CANDIDATES {
        return Err(PrivateError::Capacity);
    }
    let mut previous = None;
    for candidate in &state.candidates {
        let dot = candidate.dot;
        if dot.counter == 0
            || dot.counter > i32::MAX as u32
            || previous.is_some_and(|p| p >= dot)
            || !seen.includes_id(ID::new(dot.writer, dot.counter as i32 - 1))
        {
            return Err(PrivateError::Invalid);
        }
        let barrier = vector(&candidate.delete_clock_seen)?;
        if !deleted.includes_vv(&barrier)
            || !barrier.includes_vv(&deleted)
            || deleted.includes_id(ID::new(dot.writer, dot.counter as i32 - 1))
        {
            return Err(PrivateError::Invalid);
        }
        if canonical_payload(&candidate.payload)? != candidate.payload {
            return Err(PrivateError::Invalid);
        }
        previous = Some(dot);
    }
    if state.candidates.is_empty() && state.delete_clock.is_empty() && !state.clock.is_empty() {
        return Err(PrivateError::Invalid);
    }
    if serde_json::to_vec(state)
        .map_err(|_| PrivateError::Invalid)?
        .len()
        > MAX_STATE_BYTES
    {
        return Err(PrivateError::Capacity);
    }
    Ok(())
}

/// Merge bounded causal multi-values, retaining a permanent delete barrier.
pub fn merge_states(left: &PrivateState, right: &PrivateState) -> PrivateResult<PrivateState> {
    validate(left)?;
    validate(right)?;
    if left.key != right.key || left.binding != right.binding {
        return Err(PrivateError::BindingMismatch);
    }
    let a = vector(&left.clock)?;
    let b = vector(&right.clock)?;
    let mut seen = a.clone();
    seen.merge(&b);
    let mut deleted = vector(&left.delete_clock)?;
    deleted.merge(&vector(&right.delete_clock)?);
    let mut candidates = BTreeMap::new();
    for (source, other, other_seen) in [(left, right, &b), (right, left, &a)] {
        for candidate in &source.candidates {
            let common = other
                .candidates
                .iter()
                .find(|other| other.dot == candidate.dot);
            if common.is_some_and(|other| other != candidate) {
                return Err(PrivateError::Invalid);
            }
            let id = ID::new(candidate.dot.writer, candidate.dot.counter as i32 - 1);
            if (common.is_some() || !other_seen.includes_id(id))
                && vector(&candidate.delete_clock_seen)?.includes_vv(&deleted)
            {
                candidates.insert(candidate.dot, candidate.clone());
            }
        }
    }
    let result = PrivateState {
        key: left.key.clone(),
        binding: left.binding.clone(),
        clock: clock(&seen)?,
        delete_clock: clock(&deleted)?,
        candidates: candidates.into_values().collect(),
    };
    validate(&result)?;
    Ok(result)
}

pub fn state_digest(state: &PrivateState) -> PrivateResult<String> {
    validate(state)?;
    let mut hash = blake3::Hasher::new_derive_key("weft.account-private.state.v1");
    hash.update(&serde_json::to_vec(state).map_err(|_| PrivateError::Invalid)?);
    Ok(hash.finalize().to_hex().to_string())
}

pub(super) fn cursor(cursor: &PrivateCursor) -> PrivateResult<()> {
    uuid(&cursor.epoch)?;
    if cursor.position > i64::MAX as u64 {
        return Err(PrivateError::Capacity);
    }
    Ok(())
}
