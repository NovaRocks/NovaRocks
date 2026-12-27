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

#[test]
fn full_reason_and_prior_policy_are_independent() {
    for (marker, expected) in [
        (None, "NoPublication"),
        (Some(true), "true"),
        (Some(false), "false"),
    ] {
        let lines = super::describe_strategy(
            vec!["MV refresh: FullReplace".into()],
            super::RefreshReason::IncrementalRefreshDisabled,
            marker,
        );
        assert_eq!(lines[1], "Reason: IncrementalRefreshDisabled");
        assert_eq!(lines[2], format!("Published policy applied: {expected}"));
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
