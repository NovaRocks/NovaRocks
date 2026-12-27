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

//! Worker-local samples and attempts, visible only through their original grants.
use super::*;
use novarocks_worker::ProcessMemoryTarget;
use novarocks_worker_execution::test_observation_controls::WorkerObservationControls;
use serde_json::{Value, json};

fn readings(s: &PressureSample) -> Value {
    let allocator = &s.allocator;
    json!({
        "sample_ns":allocator.sampled_at.duration_since(std::time::UNIX_EPOCH).ok().map(|d|d.as_nanos()),
        "epoch":allocator.stats.as_ref().ok().map(|stats|stats.epoch),
        "allocated":allocator.allocated_bytes(),
        "a":allocator.active_bytes(), "j":allocator.resident_bytes(),
        "q":s.accounted_bytes,"residual":s.residual_bytes,
        "f":s.outstanding_growth_bytes,"k":s.cache_tagged_bytes,
        "source":format!("{:?}",allocator.stats),
    })
}

fn task(target: ProcessMemoryTarget) -> Value {
    let execution = target.task.query_execution_id();
    let query = execution.query_id();
    json!({"query":[query.high(),query.low()],"attempt":execution.attempt_id().get(),
        "task":target.task.task_id().get(),"stage":target.task.stage_id().get(),
        "payload":target.payload.0,"process":target.task.worker_process_id().to_string()})
}

pub(super) struct Cycle {
    pub origin: Instant,
    pub started: Instant,
    pub samples: [Option<(Instant, Instant)>; 2],
    pub cycle: u64,
}

pub(super) fn publish(
    controls: &WorkerObservationControls,
    Cycle {
        origin,
        started,
        samples,
        cycle,
    }: Cycle,
    process: WorkerProcessId,
    decision: &pressure::PressureDecision,
    elapsed: Duration,
    report: Option<&ProcessMemoryProtection>,
) {
    let observers = controls.memory_observers();
    let Some((_, observer)) = observers.first() else {
        return;
    };
    let authorized = |execution| observers.iter().any(|(id, _)| *id == execution);
    let time = |at: Instant| at.saturating_duration_since(origin).as_nanos();
    let (purge, after) = match &decision.purge {
        PurgeOutcome::NotRequested => ("none".to_owned(), None),
        PurgeOutcome::Failed(error) => (format!("failed {error:?}"), None),
        PurgeOutcome::Succeeded(sample) => ("succeeded".to_owned(), Some(readings(sample))),
    };
    let layout = decision.layout;
    let selection = report.map(|result| {
        let mut covered = true;
        let candidates: Vec<_> = result.candidates.iter().filter_map(|candidate| {
            let q = candidate.query;
            if !observers.iter().any(|(id, _)| id.query_id() == q) {
                covered = false;
                return None;
            }
            let attempts:Vec<_> = candidate.attempts.iter().filter_map(|attempt| {
                let id = attempt.node_execution.query_execution_id();
                if !authorized(id) {
                    covered = false;
                    return None;
                }
                Some(json!({"attempt":id.attempt_id().get(),"target":attempt.target.map(task)}))
            }).collect();
            Some(json!({"query":[q.high(),q.low()],"q":candidate.accounted_bytes,
                "f":candidate.outstanding_growth_bytes,"estimated":candidate.estimated_bytes,
                "attempts":attempts}))
        }).collect();
        let selected = result.selected.filter(|target|authorized(target.task.query_execution_id())).map(task);
        let submission = result.submission.map(|s|json!({"at_ns":time(s.at),"transferred":s.transferred,"discarded":s.discarded,"error":s.error}));
        json!({"covered":covered,"candidates":candidates, "selected":selected, "submission":submission, "outcome":format!("{:?}",result.outcome)})
    });
    let evidence = json!({
        "process":process.to_string(),"at_ns":time(started),"end_ns":time(Instant::now()),
        "cycle":cycle, "sample_bounds_ns": samples.map(|s|s.map(|(start,end)|[time(start),time(end)])),
        "p":layout.process_bound_bytes(),"h":layout.headroom_bytes(),"b":layout.pool_capacity_bytes(),
        "c":layout.cache_budget_bytes(),"before":readings(&decision.before),"purge":purge,
        "purge_ns":elapsed.as_nanos(),"after":after,"deduction":decision.cache_deduction_bytes,
        "previous":decision.previous_target_bytes,"target":decision.target_bytes,
        "capacity":decision.effective_capacity_bytes,
        "spacing_ns":decision.since_last_submission.map(|duration|duration.as_nanos()),
        "protection":selection,
    });
    observer.observe(&format!(
        "{} evidence_hex={}",
        novarocks_observation_markers::WORKER_MEMORY_CYCLE,
        hex::encode(evidence.to_string())
    ));
}
