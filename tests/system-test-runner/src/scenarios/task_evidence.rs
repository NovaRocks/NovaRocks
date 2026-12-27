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

//! Task-protocol evidence for "one distributed query really ran end to end".
//!
//! Match the coordinator's closure report against per-process header,
//! creation and release facts for the very same execution.

use std::collections::BTreeSet;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{QueryLifecycleStructuredSnapshot, TestClusterOwner};

use crate::scenario::ScenarioContext;

/// A backend accepted the original creation header.
pub const NODE_EXECUTION_HEADER_APPLIED: &str =
    novarocks_observation_markers::NODE_EXECUTION_HEADER_APPLIED;

/// A backend closed admission on Release. Physical cleanup can still be running.
pub const RELEASE_APPLIED: &str = novarocks_observation_markers::NODE_EXECUTION_RELEASE_APPLIED;

/// Backend markers are written by an asynchronous log pump, so a marker the
/// coordinator has already accounted for can be a few milliseconds behind the
/// snapshot that proves it happened.
const MARKER_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Whether a retained Task state is a normal end for a successful statement.
///
/// A consumer that has read everything ends the demand for its producer. The
/// producer then retires as `CANCELED` when it had delivered every row but its
/// sender had not left yet, so `FINISHED` alone is not guaranteed.
pub fn ended_normally(state: &str) -> bool {
    matches!(state, "FINISHED" | "CANCELED")
}

/// Which backends' own logs carry `marker` for exactly this execution.
///
/// The execution identity is matched with a trailing space because every
/// node-execution-scoped marker prints further `key=value` words after it: without the
/// separator, attempt 1 of a query would also match attempt 11 of the same
/// query.
///
/// Matched per line so the marker name and the identity have to come from the
/// same emission rather than from two unrelated lines in the same log.
pub fn backends_with_marker(
    context: &mut ScenarioContext,
    marker: &str,
    execution_id: &str,
) -> Result<BTreeSet<usize>> {
    let token = format!("execution_id={execution_id} ");
    let mut backends = BTreeSet::new();
    for index in 0..context.handle().be_count() {
        let log = context
            .handle()
            .be_log_contents(index)
            .with_context(|| format!("read BE[{index}] log for task-protocol evidence"))?;
        if log
            .lines()
            .any(|line| line.contains(marker) && line.contains(&token))
        {
            backends.insert(index);
        }
    }
    Ok(backends)
}

/// Confirms that the query behind `snapshot` was carried across the FE/BE
/// boundary and completed there, and returns the backends that took part.
///
/// RF diagnostics are optional and independent of the closure acknowledgement.
/// Compare the backends with actual Task admissions to those with accepted
/// headers and normal releases.
///
/// # Why no expected backend count
///
/// A node execution exists only where the scheduler placed a task, so the
/// number of participating backends is a property of the plan and of the
/// splits, never of the cluster size. Measured on a real 1FE+3BE run, 285 of
/// 1289 executions established exactly one node execution and every one of those had
/// no split assignment at all -- which is precisely the shape of the constant
/// queries these scenarios issue. An assertion pinned at "all three backends"
/// would therefore be asserting the scheduler's current choice. Scenarios that
/// genuinely need per-backend coverage must obtain it from something
/// placement-independent, such as the coordinator's live backend registry.
pub fn assert_query_completed_across_boundary(
    context: &mut ScenarioContext,
    snapshot: &QueryLifecycleStructuredSnapshot,
    subject: &str,
) -> Result<BTreeSet<usize>> {
    let execution_id = snapshot
        .execution_id
        .clone()
        .with_context(|| format!("{subject} terminal snapshot carries no execution identity"))?;

    // The published attribution has to be the identity's own, not a second
    // reading of coordinator state that could disagree with it. This is what the
    // retired per-backend `query_process_namespace=` assertion proved, kept as
    // a direct field comparison now that the namespace and the local sequence
    // are the high and low halves of the query id the backends are told.
    let attributed = format!(
        "{}:{}:{}",
        snapshot.process_namespace as i64, snapshot.local_sequence, snapshot.attempt_id
    );
    ensure!(
        execution_id == attributed,
        "{subject} terminal snapshot execution id {execution_id} does not match its own \
         published attribution {attributed}"
    );

    ensure!(
        snapshot.worker_node_executions_converged,
        "{subject} attempt {execution_id} did not report closure of every node execution"
    );

    loop {
        let admitted = backends_with_marker(
            context,
            novarocks_observation_markers::TASK_CREATE_APPLIED,
            &execution_id,
        )?;
        let established =
            backends_with_marker(context, NODE_EXECUTION_HEADER_APPLIED, &execution_id)?;
        let released = backends_with_marker(context, RELEASE_APPLIED, &execution_id)?;
        if !admitted.is_empty() && admitted == established && released == established {
            return Ok(established);
        }
        // Only the pump can still be behind: the coordinator publishes its
        // convergence evidence after the drain that collected every release
        // acknowledgement, so both markers were printed before this snapshot
        // became readable. A divergence that outlasts the deadline is real,
        // and the message names which side is short.
        let remaining = context.remaining(&format!(
            "{subject} attempt {execution_id} awaiting task-protocol evidence \
             (admitted={admitted:?}, headers={established:?}, released={released:?})"
        ))?;
        thread::sleep(remaining.min(MARKER_POLL_INTERVAL));
    }
}
