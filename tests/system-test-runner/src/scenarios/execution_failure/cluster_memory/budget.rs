// SPDX-License-Identifier: Apache-2.0
//! Fixed fixture input sizes. Runtime checks separately reject a missing
//! placement, a reduced effective pool, or a larger live business balance.
use super::{Layout, MIB};

pub(super) const KEYS: u64 = 262_144;
const BATCH: u64 = 8192; // ENGINE_OUTPUT_POLICY
const STATE_BLOCK: u64 = 64 * 1024; // compiled_aggregate
const SEGMENT: u64 = MIB; // RootProfileV1
// Per row: BIGINT, payload, two 64-bit offsets, validity and framing.
// The receiver also checks the actual advertised range at grant time.
const BRANCH: u64 = KEYS * (8 + 64 + 2 * 8 + 8);
pub(super) const WINDOW: u64 = 3 * BRANCH;
const ROOT: u64 = BATCH * (64 * 6 + 20 + 4) + 2 * SEGMENT;
const SCANS: u64 = 3 * KEYS * (8 + 8);
const GROUPS: u64 = KEYS * (8 + 8 + 8 + 2 * 8) + STATE_BLOCK;
const INITIAL: u64 = SCANS + 2 * GROUPS + ROOT + 2 * WINDOW;
pub(in super::super) const UNIT_BYTES: u64 = INITIAL.div_ceil(MIB) * MIB;
const UNIT_MB: u64 = UNIT_BYTES / MIB;
const POOL_MB: u64 = 12 * UNIT_MB;
// Nine independent creates, each with wire, request and decoded ownership.
// Charge the full simultaneous payload to the outside budget, not to a Task.
pub(super) const CREATES_MB: u64 = 9 * 9 * 3;
const HEADROOM_MB: u64 = CREATES_MB + UNIT_MB;
const SCALE: u64 = (POOL_MB + HEADROOM_MB).div_ceil(9);
pub(super) const LAYOUT: Layout = Layout(10 * SCALE, 9 * SCALE - POOL_MB, 10 * UNIT_MB);

pub(super) fn overlap_layout(page: u64) -> Layout {
    // Smallest whole layout fitting all binary extents and the descriptor page.
    let mut scale = (10 * POOL_MB).div_ceil(9);
    loop {
        let process = 9 * scale * MIB;
        let resident = 9 * process / 10 / page * page;
        if resident <= process - POOL_MB * MIB
            && resident + (1 + resident.count_ones() as u64) * page + UNIT_BYTES < process
        {
            break;
        }
        scale += 1;
    }
    Layout(10 * scale, 9 * scale - POOL_MB, 10 * UNIT_MB)
}

pub(super) const INPUT: &str = file!();

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_balances_can_fill_and_recover_without_a_second_limit() {
        let Layout(configured, headroom, limit) = LAYOUT;
        let pool = configured * 9 / 10 - headroom;
        assert_eq!(pool, 12 * UNIT_MB);
        assert!(headroom >= HEADROOM_MB);
        for balances in [&[8, 3, 2][..], &[8, 5], &[5, 8]] {
            let sum = balances.iter().sum::<u64>() * UNIT_MB;
            assert!(sum - UNIT_MB >= pool);
            assert!(sum - 8 * UNIT_MB + UNIT_MB < pool);
            assert!(balances.iter().all(|v| (v + 1) * UNIT_MB < limit));
        }
        let limit = 14 * UNIT_BYTES;
        let (min, max) = (5 * UNIT_BYTES, 7 * UNIT_BYTES);
        assert_eq!(2 * max, limit);
        assert!(3 * min > limit && 3 * max < super::super::DEFAULT_USER);
    }
}
