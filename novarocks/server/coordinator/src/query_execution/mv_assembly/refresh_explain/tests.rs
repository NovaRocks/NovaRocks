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

use super::empty_refresh_explain_lines;
use crate::mv::domain::refresh::planning::{RefreshPlanningInput, decide_requested_refresh_plan};
use crate::mv::domain::refresh::snapshot::{
    BaseSnapshotPolicy as Policy, BaseSnapshotStatus as Status,
};

#[test]
fn empty_explain_preserves_the_original_single_all_and_partial_join_policy() {
    let single = [Status::new("ice.ns.left", None, None)];
    let mixed = [
        Status::new("ice.ns.left", None, Some(17)),
        Status::new("ice.ns.right", None, None),
    ];
    for (policy, statuses, skips) in [
        (Policy::SingleBase, single.as_slice(), true),
        (Policy::AllBasesRequired, mixed.as_slice(), false),
        (Policy::JoinPairPartialInitialSkip, mixed.as_slice(), true),
    ] {
        let original = decide_requested_refresh_plan(
            &RefreshPlanningInput {
                snapshot_policy: policy,
                base_snapshots: statuses,
                label: "EXPLAIN REFRESH",
            },
            false,
        );
        if skips {
            let lines = empty_refresh_explain_lines(original.unwrap().refresh).unwrap();
            assert!(lines.iter().any(|line| line.contains("SkipEmpty")));
            assert!(lines.iter().any(|line| line.contains("Data read: none")));
        } else {
            assert!(original.is_err());
        }
    }
}

#[test]
fn empty_explain_never_hides_a_lost_predecessor_or_changes_full_policy() {
    for (previous, full) in [(Some(17), false), (None, true)] {
        let statuses = [Status::new("ice.ns.source", previous, None)];
        let refused = decide_requested_refresh_plan(
            &RefreshPlanningInput {
                snapshot_policy: Policy::SingleBase,
                base_snapshots: &statuses,
                label: "EXPLAIN REFRESH",
            },
            full,
        );
        assert!(refused.is_err());
    }
}

#[test]
fn replacing_the_result_does_not_imply_recomputing_the_state() {
    use novarocks_mv::aggregate_refresh::{
        AggregateResultPublication as ResultAction, AggregateStateWrite as Write,
    };
    for (action, label) in [
        (Write::None, "None"),
        (Write::Incremental, "Incremental"),
        (Write::Complete, "Complete"),
    ] {
        let lines = super::aggregate_explain_lines("Replace", action, ResultAction::Replace);
        assert_eq!(lines[1], format!("Aggregate state write: {label}"));
        assert_eq!(lines[2], "Aggregate result publication: Replace");
    }
}
