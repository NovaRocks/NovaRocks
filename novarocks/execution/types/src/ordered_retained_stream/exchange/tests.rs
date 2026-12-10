// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;

fn seq(sequence: u64) -> ExchangeUnitSequence {
    ExchangeUnitSequence::try_new(sequence).unwrap()
}

fn backlog(lengths: &[u64], pending_wire_bytes: u64) -> ExchangeBacklog {
    ExchangeBacklog {
        next_sequence: ExchangeUnitSequence::FIRST,
        start_offset: 0,
        pending_wire_bytes,
        head_wire_bytes: lengths[0],
        following_wire_lengths: lengths[1..].to_vec(),
    }
}

#[test]
fn same_head_and_total_do_not_imply_the_same_unit_boundaries() {
    let prefix = ExchangeCreditPrefix::default();
    let a = backlog(&[3, 5, 7], 15);
    let b = backlog(&[3, 8, 4], 15);
    let a_credit = prefix.extend(a.checked_ranges().unwrap().take(2)).unwrap();
    let b_credit = prefix.extend(b.checked_ranges().unwrap().take(2)).unwrap();
    assert_eq!(a_credit.end_offset(), 8);
    assert_eq!(b_credit.end_offset(), 11);
    assert_eq!(a_credit.next(), seq(3));
    assert!(prefix.extend(a.checked_ranges().unwrap().skip(1)).is_err());
    assert_eq!(
        prefix
            .extend(backlog(&[3], 15).checked_ranges().unwrap())
            .unwrap()
            .end_offset(),
        3
    );
}

#[test]
fn backlog_validates_full_extent_and_all_visible_lengths() {
    assert!(backlog(&[3, 5, 7], 14).checked_ranges().is_err());
    assert!(backlog(&[3, 0], 15).checked_ranges().is_err());
    assert!(backlog(&[3, u64::MAX], u64::MAX).checked_ranges().is_err());
    let mut value = backlog(&[3, 5], 15);
    value.next_sequence = seq(u64::MAX - 1);
    assert!(value.checked_ranges().is_err());
    value.next_sequence = seq(1);
    value.start_offset = u64::MAX;
    assert!(value.checked_ranges().is_err());
}

#[test]
fn end_can_precede_credit_but_the_last_extent_must_meet_both_coordinates() {
    let end = ExchangeEnd {
        sequence: seq(3),
        end_offset: 8,
    };
    let credit = ExchangeCreditPrefix::default();
    credit.check_end(end).unwrap();
    let pending = backlog(&[3, 5], 8);
    let mut granted = pending.checked_ranges().unwrap();
    end.check_data_before(granted.next().unwrap()).unwrap();
    let last = granted.next().unwrap();
    end.check_data_before(last).unwrap();
    assert!(
        end.check_data_before(ExchangeUnitRange {
            wire_bytes: 4,
            ..last
        })
        .is_err()
    );
    let complete = credit.extend(pending.checked_ranges().unwrap()).unwrap();
    complete.check_end(end).unwrap();
    assert!(
        complete
            .check_end(ExchangeEnd {
                end_offset: 7,
                ..end
            })
            .is_err()
    );
}
