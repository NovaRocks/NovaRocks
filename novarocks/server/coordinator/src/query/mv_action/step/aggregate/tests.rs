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
use novarocks_result_types::DeleteVerificationCounts;

#[test]
fn state_coverage_and_required_withdrawals_precede_commit() {
    let zero = DeleteVerificationCounts::try_new(0, 0, 0, 0).unwrap();
    let short = DeleteVerificationCounts::try_new(3, 2, 1, 0).unwrap();
    for write in [
        AggregateStateWrite::Incremental,
        AggregateStateWrite::Complete,
    ] {
        assert!(verify_state_computation(write, false, Some(zero)).is_err());
    }
    let write = AggregateStateWrite::Incremental;
    assert!(verify_state_computation(write, true, None).is_err());
    assert!(verify_state_computation(write, true, Some(short)).is_err());
    assert!(verify_state_computation(write, true, Some(zero)).is_ok());
    assert!(verify_aggregate_withdrawals("the result table", Some(short)).is_err());
}

#[test]
fn only_incremental_state_can_continue_without_a_new_snapshot() {
    assert_eq!(
        state_publication_snapshot(
            AggregateStateWrite::Incremental,
            Some(11),
            Some(CommittedWriteEffect::NoOp)
        )
        .unwrap(),
        None
    );
    assert!(
        state_publication_snapshot(
            AggregateStateWrite::Complete,
            Some(11),
            Some(CommittedWriteEffect::NoOp)
        )
        .is_err()
    );
    assert!(state_publication_snapshot(AggregateStateWrite::Incremental, Some(11), None).is_err());
}
