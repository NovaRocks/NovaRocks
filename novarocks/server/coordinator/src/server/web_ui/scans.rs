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
//! What each scan of the output waits for, read from the coordinator alone.
//!
//! It names stages and plan nodes and says how a filter ended. A missing plan
//! or a missing Worker report hides none of it.

use super::query::duration;
use novarocks_coordination::split::{
    ScanNodeKey,
    observation::{
        FilterOutcome, FilterUse, ScanFilterSnapshot, ScanSnapshot, ScanWait, SourceProgress,
        WaitState,
    },
    supply::ScopePresence,
};
use novarocks_physical_plan::FragmentId;
use novarocks_query::query_control::{ClientQueryDescription, StatementDetailAttempt};
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScanId {
    #[serde(skip_serializing_if = "Option::is_none")]
    stage_id: Option<String>,
    /// The id of the scan in the plan of its stage, unless that plan is
    /// missing.
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_node_id: Option<String>,
}

#[derive(Serialize)]
struct Wait {
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Filter {
    filter_id: u32,
    usage: &'static str,
    wait: Wait,
    /// Left out while the first batch still waits.
    #[serde(skip_serializing_if = "Option::is_none")]
    at_first_wait: Option<&'static str>,
    latest: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Scan {
    #[serde(flatten)]
    id: ScanId,
    build_wait: Wait,
    waiting_for: Vec<ScanId>,
    dynamic_filter_wait: Wait,
    dynamic_filters: Vec<Filter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    required_scope: Option<&'static str>,
    source: &'static str,
    has_unplaced_splits: bool,
    all_splits_enumerated: bool,
    unsealed_tasks: u32,
}

pub(super) fn project(
    query: &ClientQueryDescription,
    output: &StatementDetailAttempt,
) -> Option<Vec<Scan>> {
    let scans = output.scans.as_ref()?.snapshot();
    let query = query.observation.query_id.as_str();
    let id = |scan: ScanNodeKey| ScanId::new(query, output, scan);
    Some(scans.iter().map(|scan| Scan::new(scan, id)).collect())
}

impl ScanId {
    fn new(query: &str, output: &StatementDetailAttempt, scan: ScanNodeKey) -> Self {
        let (fragment, node) = (scan.fragment_id(), scan.plan_node_id());
        let display = output.display.as_ref().ok();
        Self {
            stage_id: output
                .stages
                .iter()
                .find(|stage| stage.fragment == fragment)
                .map(|stage| format!("{query}.{}", stage.output_number)),
            plan_node_id: display
                .and_then(|display| display.fragment(FragmentId::new(fragment)))
                .and_then(|plan| plan.operator_node(u32::try_from(node).ok()?))
                .map(|node| node.id.to_string()),
        }
    }
}

impl From<ScanWait> for Wait {
    fn from(wait: ScanWait) -> Self {
        Self {
            state: match wait.state {
                WaitState::None => "NONE",
                WaitState::Waiting => "WAITING",
                WaitState::Finished => "FINISHED",
                WaitState::TimedOut => "TIMED_OUT",
                WaitState::Stopped => "STOPPED",
                WaitState::Unknown => "UNKNOWN",
            },
            duration: wait.duration.map(duration),
        }
    }
}

const fn outcome(outcome: Option<FilterOutcome>) -> &'static str {
    match outcome {
        None => "PENDING",
        Some(FilterOutcome::Exact) => "EXACT",
        Some(FilterOutcome::Empty) => "EMPTY",
        Some(FilterOutcome::Range) => "RANGE",
        Some(FilterOutcome::Unconstrained) => "UNCONSTRAINED",
        Some(FilterOutcome::Unavailable) => "UNAVAILABLE",
    }
}

impl From<&ScanFilterSnapshot> for Filter {
    fn from(filter: &ScanFilterSnapshot) -> Self {
        Self {
            filter_id: filter.channel,
            usage: match filter.usage {
                FilterUse::Awaited => "AWAITED",
                FilterUse::NotTarget => "NOT_A_TARGET",
                FilterUse::Cycle => "BUILD_NEEDS_THIS_SCAN",
                FilterUse::NoWait => "NO_WAIT",
                FilterUse::Unknown => "UNKNOWN",
            },
            wait: filter.wait.into(),
            at_first_wait: filter.at_first_wait.map(outcome),
            latest: outcome(filter.latest),
        }
    }
}

impl Scan {
    fn new(scan: &ScanSnapshot, id: impl Fn(ScanNodeKey) -> ScanId) -> Self {
        Self {
            id: id(scan.scan),
            build_wait: scan.build_wait.into(),
            waiting_for: scan.builds.iter().map(|build| id(*build)).collect(),
            dynamic_filter_wait: scan.filter_wait.into(),
            dynamic_filters: scan.filters.iter().map(Filter::from).collect(),
            required_scope: scan.required_scope.map(|presence| match presence {
                None => "PENDING",
                Some(ScopePresence::Present) => "PRESENT",
                Some(ScopePresence::Empty) => "EMPTY",
            }),
            source: match scan.supply.source {
                SourceProgress::Unopened => "UNOPENED",
                SourceProgress::Opening => "OPENING",
                SourceProgress::Idle => "IDLE",
                SourceProgress::Fetching => "FETCHING",
                SourceProgress::NotReady => "NOT_READY",
                SourceProgress::Closed => "CLOSED",
            },
            has_unplaced_splits: scan.supply.unplaced,
            all_splits_enumerated: scan.supply.enumerated,
            unsealed_tasks: scan.supply.unsealed_tasks,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::statement::{Details, OutputGraph};
    use novarocks_coordination::split::observation::SupplyProgress;
    use novarocks_execution_types::{QueryId, RuntimeEndpoint};
    use novarocks_query::query_control::StatementDetailWorker;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn a_waiting_scan_names_its_builds_and_filters_by_public_ids() {
        let details = Details::open();
        let worker = StatementDetailWorker {
            process: novarocks_cluster_types::testkit::worker_process_id(),
            node_id: "worker".into(),
            data_endpoint: RuntimeEndpoint::new("::1", 9010).unwrap(),
        };
        let _graph = OutputGraph::register(
            details.writer(),
            details.window(),
            QueryId::new(7, 1),
            &[worker],
        );
        let (query, output) = details.output();
        let output = output.expect("the current output");
        let stage = |number| {
            let mut stages = output.stages.iter();
            stages.find(|stage| stage.output_number == number).unwrap()
        };
        let wait = |state, millis| ScanWait {
            state,
            duration: Some(Duration::from_millis(millis)),
        };
        let scan = ScanSnapshot {
            scan: ScanNodeKey::new(stage(1).fragment, 900),
            builds: vec![ScanNodeKey::new(stage(0).fragment, 901)].into(),
            build_wait: wait(WaitState::Waiting, 600),
            filter_wait: wait(WaitState::TimedOut, 200),
            filters: vec![ScanFilterSnapshot {
                channel: 3,
                binding: 30,
                usage: FilterUse::Awaited,
                wait: wait(WaitState::TimedOut, 200),
                at_first_wait: Some(None),
                latest: Some(FilterOutcome::Range),
            }]
            .into(),
            required_scope: Some(None),
            supply: SupplyProgress {
                source: SourceProgress::Unopened,
                unplaced: false,
                enumerated: false,
                unsealed_tasks: 2,
            },
        };
        let name = query.observation.query_id.as_str();
        let shown = Scan::new(&scan, |scan| ScanId::new(name, &output, scan));
        let wait = |state: &str, millis| json!({"state": state, "duration": duration(Duration::from_millis(millis))});
        // The plan has no such nodes, so only their stages are known.
        assert_eq!(
            serde_json::to_value(shown).unwrap(),
            json!({
                "stageId": format!("{name}.1"),
                "buildWait": wait("WAITING", 600),
                "waitingFor": [{"stageId": format!("{name}.0")}],
                "dynamicFilterWait": wait("TIMED_OUT", 200),
                "dynamicFilters": [{
                    "filterId": 3,
                    "usage": "AWAITED",
                    "wait": wait("TIMED_OUT", 200),
                    "atFirstWait": "PENDING",
                    "latest": "RANGE",
                }],
                "requiredScope": "PENDING",
                "source": "UNOPENED",
                "hasUnplacedSplits": false,
                "allSplitsEnumerated": false,
                "unsealedTasks": 2,
            })
        );
    }
}
