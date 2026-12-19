// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Host inventory derived from the attempt's frozen sources and existing limits.
//! These counts describe the positions the original Source will reserve. The
//! common ledger and workload owner still authorize every actual occupation.

use super::pumps::AttemptPumpSource;
use novarocks_attempt::{
    effect::PumpKind,
    input::AttemptSourceId,
    start::{AttemptSources, AttemptStart, PayloadRef},
};
use novarocks_control_runtime::{actor::ActorConfig, causal_input::CAUSAL_INPUT_POSITIONS};
use novarocks_control_runtime_core::{identity::ScopeId, mailbox::InputClass};
use std::num::{NonZeroU64, NonZeroUsize};

/// Each original outbound port family owns an independent causal/Join role.
/// Process observation, payload release, read confirmation and subscription
/// control each have one position. Publication alternates two positions when
/// the preceding call's receipt is the input committing the next call.
pub(super) const CALL_SOURCES: usize = super::port::facts::FactRole::ALL.len() + 6;
const OVERFLOW: &str = "attempt host geometry overflows";

#[derive(Debug)]
pub(crate) struct AttemptHostGeometry {
    pub(crate) sources: AttemptSources,
    /// Independent Ordinary and Control transport purposes, in that order.
    pub(crate) send_results: [usize; 2],
    pub(crate) transport_joins: usize,
    node_execution_count: NonZeroUsize,
    tasks: usize,
    diagnostic_node_executions: usize,
    pumps: Pumps,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Pumps {
    split: bool,
    dynamic: bool,
    diagnostics: bool,
}

impl Pumps {
    fn from_plan(
        pumps: &[(PayloadRef, PumpKind)],
        diagnostics: bool,
    ) -> Result<Self, &'static str> {
        let mut original = Self {
            split: false,
            dynamic: false,
            diagnostics,
        };
        for &(_, kind) in pumps {
            let present = match kind {
                PumpKind::SplitAssignment => &mut original.split,
                PumpKind::DynamicFilters => &mut original.dynamic,
            };
            if std::mem::replace(present, true) {
                return Err("attempt host pump appears more than once");
            }
        }
        Ok(original)
    }

    fn join_roles(self) -> usize {
        // Split Start and Stop have independent causal reply roles. Dormant
        // disposal can reuse the Start role after its original physical exit.
        AttemptPumpSource::role_count(self.dynamic, self.diagnostics) + 2 * usize::from(self.split)
    }

    fn callback_positions(self) -> (usize, usize) {
        // Split failure is Lifecycle causal. Profile is Ordinary causal with
        // a Lifecycle predecessor. One more Ordinary position carries delivery.
        let split = usize::from(self.split);
        ((CAUSAL_INPUT_POSITIONS + 1) * split, 2 * split)
    }
}

impl AttemptHostGeometry {
    pub(crate) fn derive(
        scope: ScopeId,
        node_execution_count: NonZeroUsize,
        tasks: usize,
        control_permits: usize,
        pumps: &[(PayloadRef, PumpKind)],
        read_final_task_info: bool,
        diagnostic_node_executions: usize,
    ) -> Result<Self, &'static str> {
        let pumps = Pumps::from_plan(pumps, read_final_task_info)?;
        // Ordinary work can split down to a single Task per request, plus
        // standalone headers. Keep the configured per-participant control
        // storage independent from these requests. A control-only Update
        // and a Cancel can overlap, and closure still has its own position.
        let ordinary = sum([tasks, node_execution_count.get()]).ok_or(OVERFLOW)?;
        let control_floor = node_execution_count
            .get()
            .checked_mul(control_permits)
            .ok_or(OVERFLOW)?;
        let control = sum([tasks, tasks, node_execution_count.get()])
            .ok_or(OVERFLOW)?
            .max(control_floor);
        let send_results = [ordinary, control];
        let transport_joins = sum([
            ordinary,
            control,
            CALL_SOURCES,
            // SubscriptionExited may be the input authorizing the next
            // Open. Both original result positions still require custody.
            node_execution_count.get(),
            node_execution_count.get(),
            pumps.join_roles(),
            // One short read per eligible node execution can overlap the
            // original Task read and every other participant's short read.
            diagnostic_node_executions,
        ])
        .ok_or(OVERFLOW)?;
        // Every actual physical send owns a start position alongside the
        // original operation receipts. A header and a close are independent.
        let report_positions = sum([
            tasks,
            tasks,
            node_execution_count.get(),
            node_execution_count.get(),
            ordinary,
            control,
        ])
        .ok_or(OVERFLOW)?;
        let (split_lifecycle, split_ordinary) = pumps.callback_positions();

        // Every Join role has a Lifecycle causal reply (predecessor and
        // event). Standalone Lifecycle positions are startup, local exit,
        // the infrastructure failure marker, the ordered observation writer
        // and one phase publisher per live
        // covered subscription. The split callbacks have their own roles.
        let lifecycle = sum([
            transport_joins
                .checked_mul(CAUSAL_INPUT_POSITIONS)
                .ok_or(OVERFLOW)?,
            report_positions,
            5, // also reserve counter-observation closure
            node_execution_count.get(),
            split_lifecycle,
        ])
        .ok_or(OVERFLOW)?;
        // Control is one Abort per participant plus root, Stop and BeginConvergence.
        let control = node_execution_count.get().checked_add(3).ok_or(OVERFLOW)?;
        // Ordinary is one read-progress role per participant plus membership,
        // and the independent split delivery and profile when enabled.
        let ordinary = sum([node_execution_count.get(), 1, split_ordinary]).ok_or(OVERFLOW)?;
        // CR owns one Timer occurrence. Its builtin IsolateScope failure
        // input and batch are funded independently by supervised registration.
        let mut mailbox = [0; InputClass::ALL.len()];
        mailbox[InputClass::Lifecycle.index()] = lifecycle;
        mailbox[InputClass::Control.index()] = control;
        mailbox[InputClass::Ordinary.index()] = ordinary;
        mailbox[InputClass::Timer.index()] = 1;

        Ok(Self {
            sources: attempt_sources(scope, mailbox)?,
            send_results,
            transport_joins,
            node_execution_count,
            tasks,
            diagnostic_node_executions,
            pumps,
        })
    }

    pub(crate) fn actor_config(&self, start: &AttemptStart) -> Result<ActorConfig, &'static str> {
        let plan = &start.plan;
        if start.sources != self.sources
            || plan.headers.len() != self.node_execution_count.get()
            || plan.graph.tasks.len() != self.tasks
            || self.diagnostic_node_executions
                != plan
                    .headers
                    .values()
                    .filter(|header| {
                        header.has_runtime_filter
                            && (start.activation.policy.retain_diagnostics
                                || start.observe_lifecycle_diagnostics)
                    })
                    .count()
            || Pumps::from_plan(
                &plan.pumps,
                start.activation.policy.reads_final_task_info()
                    || start.observe_lifecycle_diagnostics,
            )? != self.pumps
        {
            return Err("attempt host geometry differs from its frozen start");
        }
        self.runtime_config()
    }

    fn runtime_config(&self) -> Result<ActorConfig, &'static str> {
        let max_batches = sum(self.sources.mailbox).ok_or(OVERFLOW)?;
        // The shared actor turn pays one input selection and one complete
        // batch reservation per live mailbox position. The host reuses the
        // same allowance for source retirement and subsequent dispatch.
        // A stalled result position must leave room for the very effect
        // needed to retire it, including with many read-progress authors.
        let max_step_work: usize = 1;
        let turn_budget = max_batches.checked_mul(1 + max_step_work).ok_or(OVERFLOW)?;
        ActorConfig {
            mailbox: self.sources.mailbox,
            // Each committed normal batch still owns its input position.
            // The complete inventory fits even when one purpose's handoff
            // is waiting and another position needs to run to unblock it.
            max_batches,
            max_effects_per_step: 1, // The runtime reserves the actual batch at each decision.
            max_dependencies_per_effect: 1, // First Send depends on its own dispatch record.
            turn_budget,
            max_step_work,
        }
        .validate()
    }
}

fn sum(values: impl IntoIterator<Item = usize>) -> Option<usize> {
    values.into_iter().try_fold(0, usize::checked_add)
}

fn attempt_sources(scope: ScopeId, mailbox: [usize; 4]) -> Result<AttemptSources, &'static str> {
    // Reserve a disjoint block of ten addresses in the process actor namespace
    // for each original ledger Scope. These are passive routing identities.
    const SOURCES: u64 = 10;
    let end = scope
        .get()
        .checked_mul(SOURCES)
        .ok_or("attempt source identities exhausted")?;
    let base = end - SOURCES;
    let source = |offset| {
        AttemptSourceId(NonZeroU64::new(base + offset).expect("nonzero source within scope block"))
    };
    Ok(AttemptSources {
        actor: source(1),
        owner: source(1),
        publication: source(2),
        process: source(4),
        backend_source: source(5),
        transport: source(6),
        subscription: source(7),
        observation: source(8),
        membership: source(10),
        mailbox,
    })
}

#[cfg(test)]
mod tests;
