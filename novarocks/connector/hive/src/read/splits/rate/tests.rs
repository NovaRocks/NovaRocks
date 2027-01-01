// SPDX-License-Identifier: Apache-2.0

//! Inspect the permission deadline independently of operating system timers.
use super::*;

#[test]
fn borrow_is_capped_and_idle_credit_expires_after_one_second() {
    let mut rate = Rate::new(4);
    let start = rate.next;
    let quarter = Duration::from_millis(250);
    assert_eq!(rate.reserve(start, 8), Ok(4));
    assert_eq!(rate.reserve(start + quarter, 1), Err(start + quarter * 4));
    assert_eq!(rate.reserve(start + quarter * 4, 1), Ok(1));
    assert_eq!(
        rate.reserve(start + quarter * 4, 1),
        Err(start + quarter * 5)
    );
    let idle = start + quarter * 16;
    assert_eq!(rate.reserve(idle, 4), Ok(4));
    assert_eq!(rate.reserve(idle, 2), Ok(2));
    assert_eq!(rate.reserve(idle, 1), Err(idle + quarter * 2));
}
