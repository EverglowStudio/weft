use super::{ItemError, MAX_ITEM_POSITION_BYTES, open_position, positions};
use loro::GraphPosition;

fn canonical(position: &[u8], width: usize) {
    assert_eq!(position.len(), width);
    assert!(width <= MAX_ITEM_POSITION_BYTES);
    let parsed = GraphPosition::try_from_bytes(position.to_vec()).unwrap();
    assert_eq!(parsed.as_bytes(), position);
}

#[test]
fn million_open_end_allocations_stay_fixed_width() {
    for after in [false, true] {
        let mut previous = open_position(None, after).unwrap();
        canonical(&previous, 16);
        for _ in 0..1_000_000 {
            let next = open_position(Some(&previous), after).unwrap();
            canonical(&next, 16);
            assert_eq!(next > previous, after);
            assert_ne!(next, previous);
            previous = next;
        }
    }
}

#[test]
fn long_tail_batches_leave_room_for_between_insertions() {
    // The million-Item seed failed from this 252-byte tail during a 64-link run.
    let mut tail = vec![u8::MAX; 250];
    tail.extend_from_slice(&[0x85, 0x80]);
    for _ in 0..32 {
        let batch = positions(Some(&tail), None, 64).unwrap();
        assert_eq!(batch.len(), 64);
        for next in batch {
            assert!(tail < next);
            canonical(&next, 256);
            let between = positions(Some(&tail), Some(&next), 3).unwrap();
            assert_eq!(between.len(), 3);
            assert!(between.windows(2).all(|pair| pair[0] < pair[1]));
            for middle in between {
                assert!(tail < middle && middle < next);
                canonical(&middle, middle.len());
            }
            tail = next;
        }
    }
}

#[test]
fn open_ends_handle_short_long_and_exhausted_blocks() {
    for width in 1..=MAX_ITEM_POSITION_BYTES {
        for digit in [0, 0x7f, 0x80, 0x81, u8::MAX] {
            let mut bound = vec![digit; width];
            bound[width - 1] = 0x80;
            for after in [false, true] {
                let result = open_position(Some(&bound), after);
                let exhausted =
                    width == MAX_ITEM_POSITION_BYTES && digit == if after { u8::MAX } else { 0 };
                if exhausted {
                    assert_eq!(result, Err(ItemError::Capacity));
                    continue;
                }
                let next = result.unwrap();
                assert_eq!(next > bound, after);
                assert_ne!(next, bound);
                assert_eq!(next.len() % 16, 0);
                assert!(next.len() >= width.max(16));
                canonical(&next, next.len());
            }
        }
    }
}

#[test]
fn end_batches_and_start_batches_preserve_gaps_and_never_wrap() {
    for after in [false, true] {
        let mut bound = vec![if after { u8::MAX } else { 0 }; MAX_ITEM_POSITION_BYTES];
        bound[MAX_ITEM_POSITION_BYTES - 1] = 0x80;
        // Exactly one integer remains; a full reserved gap no longer fits.
        bound[MAX_ITEM_POSITION_BYTES - 2] = if after { u8::MAX - 1 } else { 1 };
        let (lower, upper) = if after {
            (Some(bound.as_slice()), None)
        } else {
            (None, Some(bound.as_slice()))
        };
        let last = positions(lower, upper, 1).unwrap().remove(0);
        canonical(&last, MAX_ITEM_POSITION_BYTES);
        assert_eq!(last > bound, after);
        assert_eq!(open_position(Some(&last), after), Err(ItemError::Capacity));
        assert_eq!(positions(lower, upper, 2), Err(ItemError::Capacity));
    }

    let middle = open_position(None, true).unwrap();
    let before = positions(None, Some(&middle), 64).unwrap();
    let after = positions(Some(&middle), None, 64).unwrap();
    let all = [before, vec![middle], after].concat();
    assert_eq!(all.len(), 129);
    assert!(all.windows(2).all(|pair| pair[0] < pair[1]));
    for pair in all.windows(2) {
        let between = positions(Some(&pair[0]), Some(&pair[1]), 1).unwrap();
        assert!(pair[0] < between[0] && between[0] < pair[1]);
        canonical(&between[0], between[0].len());
    }
}

#[test]
fn closed_intervals_reject_equal_and_reversed_bounds() {
    let lower = open_position(None, true).unwrap();
    let upper = open_position(Some(&lower), true).unwrap();
    for (a, b) in [(&lower, &lower), (&upper, &lower)] {
        assert_eq!(
            positions(Some(a), Some(b), 1),
            Err(ItemError::InvalidMutation)
        );
    }
}
