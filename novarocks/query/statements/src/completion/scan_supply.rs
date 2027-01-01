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
//! Joins what the coordinator knows of each scan with what its Tasks did.

use novarocks_cluster_types::UniqueId;
use novarocks_coordination::{
    diagnostics::{
        profile::ProfileDiagnosticSnapshot,
        rollup::{RuntimeFilterParticipantTerminalTelemetryValue as Telemetry, TerminalConsumer},
    },
    split::observation::{
        FilterOutcome, FilterUse, ScanFilterSnapshot, ScanSnapshot, ScanWait, WaitState,
    },
};
use novarocks_sql::compiler::{
    SqlExplainFilterApplication, SqlExplainNodeKey, SqlExplainScanFilter, SqlExplainScanSupply,
    SqlExplainScanWait,
};
use std::collections::BTreeSet;

pub(super) type ScanSupplies = Vec<(SqlExplainNodeKey, SqlExplainScanSupply)>;

pub(super) fn collect(snapshot: &ProfileDiagnosticSnapshot) -> Result<ScanSupplies, String> {
    let consumers = reported_consumers(snapshot);
    snapshot
        .scans
        .iter()
        .map(|scan| {
            let fragment = scan.scan.fragment_id();
            let node = u32::try_from(scan.scan.plan_node_id())
                .map_err(|_| "EXPLAIN ANALYZE scan has a negative plan node".to_string())?;
            let key = SqlExplainNodeKey::new(
                novarocks_physical_plan::FragmentId::new(fragment),
                novarocks_physical_plan::NodeId::new(node),
            );
            let tasks: BTreeSet<_> = snapshot
                .origins
                .iter()
                .filter(|origin| origin.fragment == fragment)
                .map(|origin| origin.task.task_key())
                .collect();
            let applied = |filter: &ScanFilterSnapshot| {
                consumers
                    .as_ref()
                    .map(|consumers| application(filter, &tasks, consumers))
            };
            Ok((key, describe(scan, applied)))
        })
        .collect()
}

fn application(
    filter: &ScanFilterSnapshot,
    tasks: &BTreeSet<UniqueId>,
    consumers: &[&TerminalConsumer],
) -> SqlExplainFilterApplication {
    let mut total = SqlExplainFilterApplication {
        tasks: tasks.len() as u64,
        ..Default::default()
    };
    for consumer in consumers.iter().filter(|consumer| {
        consumer.channel_id == filter.channel
            && consumer.consumer_binding_id == filter.binding
            && tasks.contains(&consumer.task_key)
    }) {
        total.applied_tasks += u64::from(consumer.latest_applied_logical_version.is_some());
        total.input_rows = total.input_rows.saturating_add(consumer.input_rows);
        total.output_rows = total.output_rows.saturating_add(consumer.output_rows);
    }
    total
}

/// Nothing if one Worker is missing, because its Tasks would look as if they
/// had not applied a filter.
fn reported_consumers(snapshot: &ProfileDiagnosticSnapshot) -> Option<Vec<&TerminalConsumer>> {
    if !snapshot.runtime_filters.is_complete() {
        return None;
    }
    let mut consumers = Vec::new();
    for (_, telemetry) in snapshot.runtime_filters.contributions() {
        match telemetry {
            Telemetry::Available(details) => consumers.extend(&details.consumers),
            Telemetry::Unavailable(_) => return None,
        }
    }
    Some(consumers)
}

fn describe(
    scan: &ScanSnapshot,
    applied: impl Fn(&ScanFilterSnapshot) -> Option<SqlExplainFilterApplication>,
) -> SqlExplainScanSupply {
    SqlExplainScanSupply {
        build_wait: wait(scan.build_wait),
        filter_wait: wait(scan.filter_wait),
        filters: scan
            .filters
            .iter()
            .map(|filter| SqlExplainScanFilter {
                id: filter.channel,
                usage: match filter.usage {
                    FilterUse::Awaited => "awaited",
                    FilterUse::NotTarget => "not a target",
                    FilterUse::Cycle => "build needs this scan",
                    FilterUse::NoWait => "no wait",
                    FilterUse::Unknown => "unknown",
                },
                wait: wait(filter.wait),
                at_first_wait: filter.at_first_wait.map_or("unknown", outcome),
                latest: outcome(filter.latest),
                applied: applied(filter),
            })
            .collect(),
    }
}

fn wait(wait: ScanWait) -> SqlExplainScanWait {
    SqlExplainScanWait {
        state: match wait.state {
            WaitState::None => "none",
            WaitState::Waiting => "waiting",
            WaitState::Finished => "finished",
            WaitState::TimedOut => "timed out",
            WaitState::Stopped => "stopped",
            WaitState::Unknown => "unknown",
        },
        duration: wait.duration,
    }
}

const fn outcome(outcome: Option<FilterOutcome>) -> &'static str {
    match outcome {
        None => "pending",
        Some(FilterOutcome::Exact) => "exact",
        Some(FilterOutcome::Empty) => "empty",
        Some(FilterOutcome::Range) => "range",
        Some(FilterOutcome::Unconstrained) => "unconstrained",
        Some(FilterOutcome::Unavailable) => "unavailable",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_filter_counts_only_the_tasks_and_the_binding_of_its_own_scan() {
        let task = |low| UniqueId::new(1, low);
        let consumer = |channel, binding, lo, applied, rows: (u64, u64)| TerminalConsumer {
            channel_binding_id: 0,
            channel_id: channel,
            consumer_binding_id: binding,
            task_key: task(lo),
            latest_delivered_logical_version: Some(1),
            latest_applied_logical_version: applied,
            subscription_terminal: "ACQUIRED",
            row_evaluations: rows.0,
            input_rows: rows.0,
            output_rows: rows.1,
        };
        let reported = [
            consumer(3, 30, 1, Some(1), (100, 10)),
            // Delivered after its last batch.
            consumer(3, 30, 2, None, (0, 0)),
            consumer(3, 31, 1, Some(1), (7, 7)),
            consumer(4, 30, 1, Some(1), (7, 7)),
            consumer(3, 30, 9, Some(1), (7, 7)),
        ];
        let none = ScanWait {
            state: WaitState::None,
            duration: Some(std::time::Duration::ZERO),
        };
        let filter = ScanFilterSnapshot {
            channel: 3,
            binding: 30,
            usage: FilterUse::NoWait,
            wait: none,
            at_first_wait: Some(None),
            latest: Some(FilterOutcome::Exact),
        };
        let tasks = [task(1), task(2), task(3)].into();
        let applied = application(&filter, &tasks, &reported.iter().collect::<Vec<_>>());
        assert_eq!(
            applied,
            SqlExplainFilterApplication {
                tasks: 3,
                applied_tasks: 1,
                input_rows: 100,
                output_rows: 10,
            }
        );
    }
}
