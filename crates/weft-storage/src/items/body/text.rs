use super::{ItemError, ItemResult, LoroText, MAX_ITEM_BODY_BYTES};

// This bounds fine-diff work, not accepted document size. Larger changed windows
// use a linear replacement of the middle while retaining the surrounding text.
const FINE_DIFF_SCALARS: usize = 1024;

pub(super) fn update(body: &LoroText, next: &str) -> ItemResult<()> {
    let previous = body.to_string();
    if previous == next {
        return Ok(());
    }
    let (mut prefix_scalars, mut prefix_bytes) = (0, 0);
    for (old, new) in previous.chars().zip(next.chars()) {
        if old != new {
            break;
        }
        prefix_scalars += 1;
        prefix_bytes += old.len_utf8();
    }
    // Restrict both suffix scans to the remaining text so equal edges cannot
    // overlap, even when one string consists entirely of the common prefix.
    let suffix_bytes: usize = previous[prefix_bytes..]
        .chars()
        .rev()
        .zip(next[prefix_bytes..].chars().rev())
        .take_while(|(old, new)| old == new)
        .map(|(ch, _)| ch.len_utf8())
        .sum();
    let old_middle = &previous[prefix_bytes..previous.len() - suffix_bytes];
    let new_middle = &next[prefix_bytes..next.len() - suffix_bytes];
    let old_scalars = old_middle.chars().count();
    let new_scalars = new_middle.chars().count();

    if old_scalars != 0
        && new_scalars != 0
        && old_scalars + new_scalars <= FINE_DIFF_SCALARS
        && previous.len() + new_middle.len() <= MAX_ITEM_BODY_BYTES
    {
        // Loro's diff hooks mutate the candidate before recursive diff finishes;
        // a timeout can leave partial edits. Choose the algorithm before mutation
        // and bound its input instead of retrying a timed-out candidate. The common
        // edges are removed by Loro before its bounded quadratic middle search.
        // The byte check permits even an insert-first diff without exceeding the
        // body limit. Small separated edits can still retain unchanged interiors.
        return body
            .update(next, loro::UpdateOptions::default())
            .map_err(|_| ItemError::Crdt);
    }

    // Preserve the text container and common scalar identities. Deletion comes
    // first so every exported raw frontier stays within the final body budget.
    // The caller commits these operations and the receipt in one SQL transaction.
    if old_scalars != 0 {
        body.delete(prefix_scalars, old_scalars)
            .map_err(|_| ItemError::Crdt)?;
    }
    if !new_middle.is_empty() {
        body.insert(prefix_scalars, new_middle)
            .map_err(|_| ItemError::Crdt)?;
    }
    Ok(())
}
