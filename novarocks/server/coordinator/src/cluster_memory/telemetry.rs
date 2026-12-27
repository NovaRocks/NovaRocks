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

//! Role-local counters use fixed reason labels. Per-query evidence is emitted
//! only for the original statements bound to an active observation grant.

use novarocks_cluster_types::WorkerProcessId;
#[cfg(novarocks_dev_controls)]
use novarocks_coordination::cluster_memory::{Scores, Stage};
use novarocks_coordination::{
    cluster_memory::{
        Balance, ClusterMemoryView, Decision, LowMemoryKillerPolicy, MemoryInfoError,
        RoundObserver, Wait,
    },
    execution::{
        LogicalExecutionRuntimeRegistryHandle as OriginalRegistry, MemoryCandidate, MemoryEnd,
        MemoryEndObservation, MemoryRequest,
    },
};
use novarocks_coordination_types::ClusterMemoryFailure;
use novarocks_execution_types::QueryId;
use prometheus::{IntCounter, IntCounterVec, IntGauge, Opts, Registry};
#[cfg(novarocks_dev_controls)]
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Instant};

#[derive(Clone)]
pub(crate) struct Metrics {
    registry: OriginalRegistry,
    members: IntGauge,
    covered: IntGauge,
    full: IntGauge,
    missing: IntGauge,
    waiting: IntGauge,
    leaks: IntCounter,
    requests: IntCounterVec,
    failures: IntCounterVec,
    reads: IntCounterVec,
}

impl Metrics {
    pub(crate) fn new(registry: OriginalRegistry) -> Result<Self, prometheus::Error> {
        let gauge =
            |name: &str, help| IntGauge::new(format!("novarocks_cluster_memory_{name}"), help);
        Ok(Self {
            registry,
            members: gauge("members", "Current active and draining processes.")?,
            covered: gauge(
                "covered_members",
                "Processes with usable complete readings.",
            )?,
            full: gauge("full_pools", "Usable pools at or above capacity.")?,
            missing: gauge("missing_members", "Processes with no usable reading.")?,
            waiting: gauge(
                "waiting",
                "Whether an original pressure decision is outstanding.",
            )?,
            leaks: IntCounter::new(
                "novarocks_cluster_memory_suspected_leaks_total",
                "Pressure failures retaining a positive balance after the grace period.",
            )?,
            requests: IntCounterVec::new(
                Opts::new(
                    "novarocks_cluster_memory_requests_total",
                    "Original cancellation request outcomes.",
                ),
                &["reason", "outcome"],
            )?,
            failures: IntCounterVec::new(
                Opts::new(
                    "novarocks_cluster_memory_failures_total",
                    "Actual logical failures.",
                ),
                &["reason"],
            )?,
            reads: IntCounterVec::new(
                Opts::new(
                    "novarocks_cluster_memory_reads_total",
                    "Completed worker memory reads.",
                ),
                &["outcome"],
            )?,
        })
    }
    pub(crate) fn register(&self, registry: &Registry) -> Result<(), String> {
        for collector in [
            Box::new(self.members.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(self.covered.clone()),
            Box::new(self.full.clone()),
            Box::new(self.missing.clone()),
            Box::new(self.waiting.clone()),
            Box::new(self.leaks.clone()),
            Box::new(self.requests.clone()),
            Box::new(self.failures.clone()),
            Box::new(self.reads.clone()),
        ] {
            registry
                .register(collector)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
    pub(crate) fn sample(&self) {
        let totals = self.registry.memory_failure_totals();
        for (reason, value) in [
            ("user", totals.user),
            ("total", totals.total),
            ("pressure", totals.pressure),
        ] {
            let counter = self.failures.with_label_values(&[reason]);
            counter.inc_by(value.saturating_sub(counter.get()));
        }
    }
}

pub(crate) struct Telemetry {
    metrics: Metrics,
    #[cfg(novarocks_dev_controls)]
    observer: Option<std::sync::Arc<crate::preparation_diagnostics::StatementObservationOwner>>,
    #[cfg(novarocks_dev_controls)]
    origin: Instant,
    #[cfg(novarocks_dev_controls)]
    round: u64,
    #[cfg(novarocks_dev_controls)]
    version: u64,
    #[cfg(novarocks_dev_controls)]
    evidence: Option<Evidence>,
    #[cfg(novarocks_dev_controls)]
    probes: Option<ProbeObservations>,
}

// Limit requests return an end observation even though the policy does not
// wait for them. A controlled drain must account for these original requests
// as well as the policy's outstanding pressure target. No Work is retained.
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct ProbeObservations {
    candidates: Vec<MemoryCandidate>,
    ends: Vec<MemoryEndObservation>,
}

#[cfg(novarocks_dev_controls)]
struct Evidence {
    queries: BTreeSet<QueryId>,
    body: Value,
}

#[cfg(novarocks_dev_controls)]
fn stage_name(stage: Stage) -> &'static str {
    match stage {
        Stage::Limit => "limit",
        Stage::Pressure => "pressure",
    }
}

#[cfg(novarocks_dev_controls)]
impl Evidence {
    fn traversal(&mut self, stage: Stage, scores: &Scores, candidates: &[MemoryCandidate]) {
        // A partial list could look like the complete ranking. Do not
        // disclose any missing identity, score, or count.
        if candidates.iter().any(|c| !self.queries.contains(&c.query)) {
            self.body[stage_name(stage)] = json!({"coverage": "incomplete"});
            return;
        }
        let rows: Vec<_> = candidates
            .iter()
            .map(|c| {
                let b = scores.queries.get(&c.query).copied().unwrap_or_default();
                json!({
                    "id": [c.query.high(), c.query.low()], "generation": c.generation,
                    "user_limit": c.limits.user_bytes, "total_limit": c.limits.total_bytes,
                    "total": b.total.to_string(), "blocked": b.blocked.to_string(),
                    "trigger": b.fresh_pressure,
                })
            })
            .collect();
        self.body[stage_name(stage)] = json!({"coverage": "complete", "candidates": rows});
    }

    fn decision<T>(&mut self, decision: &Decision<T>) {
        let skipped = match decision {
            Decision::Limit => Some("limit_requested"),
            Decision::Waiting => Some("waiting"),
            _ => None,
        };
        if let Some(reason) = skipped {
            self.body["pressure"] = json!({"coverage":"skipped", "skip_reason":reason});
        }
        self.body["decision"] = json!(match decision {
            Decision::Limit => "limit",
            Decision::Waiting => "waiting",
            Decision::NoTrigger => "no_trigger",
            Decision::Refused => "refused",
            Decision::Pressure(..) => "pressure",
        });
    }
}

fn label(reason: ClusterMemoryFailure) -> &'static str {
    match reason {
        ClusterMemoryFailure::UserLimit(_) => "user",
        ClusterMemoryFailure::TotalLimit(_) => "total",
        ClusterMemoryFailure::Pressure => "pressure",
    }
}

/// Observe the original Core choice once, after withdrawal. A Root request
/// and a missing cluster reason cannot identify the chosen failure.
#[cfg(novarocks_dev_controls)]
pub(crate) fn observe_conclusion(facts: &novarocks_logical_execution::facts::LogicalFacts<'_>) {
    let query = facts.identity();
    let (conclusion, failure) = match facts.conclusion() {
        Some(choice) => (format!("{choice:?}"), facts.failure()),
        None => ("Supervised".to_owned(), facts.supervision_failure()),
    };
    let body = json!({
        "id": [query.high(), query.low()], "generation": facts.actor().get(),
        "conclusion": conclusion,
        "error_kind": failure.map(|error| format!("{:?}", error.kind())),
        "failure": failure.and_then(|error| error.execution_failure()).map(failure_evidence),
    });
    tracing::info!(evidence_hex=%hex::encode(body.to_string()),"{}",novarocks_observation_markers::CLUSTER_MEMORY_CONCLUSION);
}

#[cfg(novarocks_dev_controls)]
fn failure_evidence(input: &novarocks_coordination_types::ExecutionFailureInput) -> Value {
    use novarocks_coordination_types::ExecutionFailureSite;
    use novarocks_execution_types::local_memory::{LocalMemoryLimitFacts, ProcessMemoryLimitFacts};

    let fact = input.fact();
    let reason = if let Some(cluster) = input.cluster_memory_failure() {
        label(cluster)
    } else if ProcessMemoryLimitFacts::from_failure(fact, input.detail().as_str()).is_some() {
        "process"
    } else if LocalMemoryLimitFacts::from_failure(fact, input.detail().as_str()).is_some() {
        "query"
    } else {
        "other"
    };
    let mut value = json!({
        "reason": reason, "class": format!("{:?}", fact.class()),
        "domain": fact.reason().domain(), "code": fact.reason().code(),
        "scope": fact.resource().and_then(|r| r.constraint_scope).map(|s| format!("{s:?}")),
        "limit": fact.resource().and_then(|r| r.limit),
        "live": fact.resource().and_then(|r| r.live),
    });
    if let ExecutionFailureSite::Task { identity, phase } = input.site() {
        value["task"] = json!({
            "process": identity.worker_process_id().to_string(),
            "attempt": identity.query_execution_id().attempt_id().get(),
            "stage": identity.stage_id().get(), "task": identity.task_id().get(),
            "phase": format!("{phase:?}"),
        });
    }
    value
}

impl Telemetry {
    pub(crate) fn new(
        metrics: Metrics,
        #[cfg(novarocks_dev_controls)] observer: Option<
            std::sync::Arc<crate::preparation_diagnostics::StatementObservationOwner>,
        >,
    ) -> Self {
        Self {
            metrics,
            #[cfg(novarocks_dev_controls)]
            observer,
            #[cfg(novarocks_dev_controls)]
            origin: Instant::now(),
            #[cfg(novarocks_dev_controls)]
            round: 0,
            #[cfg(novarocks_dev_controls)]
            version: 0,
            #[cfg(novarocks_dev_controls)]
            evidence: None,
            #[cfg(novarocks_dev_controls)]
            probes: None,
        }
    }
}

impl RoundObserver for Telemetry {
    fn begin(
        &mut self,
        view: &ClusterMemoryView,
        fresh: &BTreeSet<WorkerProcessId>,
        now: Instant,
        policy: LowMemoryKillerPolicy,
    ) {
        let mut covered = 0;
        let mut full = 0;
        for node in view.nodes.values() {
            if let Some(reading) = node.usable() {
                covered += 1;
                full += i64::from(
                    i128::from(reading.accounted_bytes) >= i128::from(reading.capacity_bytes),
                );
            }
            if fresh.contains(&node.member.process_id) {
                let outcome = match node.last_result.as_ref() {
                    Some(Ok(_)) => "success",
                    Some(Err((_, MemoryInfoError::Timeout))) => "timeout",
                    Some(Err((_, MemoryInfoError::Rejected(_)))) => "rejected",
                    Some(Err((_, MemoryInfoError::Invalid(_)))) => "invalid",
                    Some(Err((_, MemoryInfoError::Transport(_)))) => "transport",
                    None => continue,
                };
                self.metrics.reads.with_label_values(&[outcome]).inc();
                if let Some(Err((_, error))) = &node.last_result {
                    tracing::warn!(process=%node.member.process_id,%error,"Cluster memory read failed");
                }
            }
        }
        self.metrics.members.set(view.nodes.len() as i64);
        self.metrics.covered.set(covered);
        self.metrics.missing.set(view.nodes.len() as i64 - covered);
        self.metrics.full.set(full);
        #[cfg(not(novarocks_dev_controls))]
        let _ = (now, policy);
        #[cfg(novarocks_dev_controls)]
        {
            self.round += 1;
            let published = view.version != self.version;
            self.version = view.version;
            if let Some(probes) = &mut self.probes {
                probes.candidates.clear();
                probes.ends.retain(|end| end.get().is_none());
            }
            let Some(owner) = &self.observer else { return };
            let queries = owner.observed_memory_queries();
            if queries.is_empty() && self.probes.is_none() {
                return;
            }
            let time = |t: Instant| t.saturating_duration_since(self.origin).as_micros() as u64;
            let nodes:Vec<_>=view.nodes.values().map(|n| {
                let sample=n.last_success.as_ref();
                let reading=sample.map(|s|&s.reading);
                let balances:Vec<_>=reading.into_iter().flat_map(|r| &r.balances)
                    .filter(|(q,_)|queries.contains(*q))
                    .map(|(q,b)|json!([q.high(),q.low(),b])).collect();
                json!({"process":n.member.process_id.to_string(),"membership":n.member.membership,
                    "state":format!("{:?}",n.member.state),"usable":n.usable().is_some(),
                    "completed":fresh.contains(&n.member.process_id),"fresh":fresh.contains(&n.member.process_id)&&n.usable().is_some(),"last_success_us":sample.map(|s|time(s.at)),
                    "error":n.last_result.as_ref().and_then(|r|r.as_ref().err()).map(|(at,e)|(time(*at),e.to_string())),
                    "capacity":reading.map(|r|r.capacity_bytes),"accounted":reading.map(|r|r.accounted_bytes),
                    "residual":reading.map(|r|r.residual_bytes),"balances":balances})
            }).collect();
            self.evidence = Some(Evidence {
                queries,
                body: json!({"round":self.round,"version":view.version,"published":published,
                "now_us":time(now),"policy":format!("{policy:?}"),"nodes":nodes,"requests":[]}),
            });
        }
    }

    #[cfg(novarocks_dev_controls)]
    fn candidates(&mut self, stage: Stage, scores: &Scores, candidates: &[MemoryCandidate]) {
        if let Some(probes) = &mut self.probes {
            probes.candidates.extend_from_slice(candidates);
        }
        if let Some(e) = &mut self.evidence {
            e.traversal(stage, scores, candidates);
        }
    }

    fn submission(
        &mut self,
        candidate: MemoryCandidate,
        reason: ClusterMemoryFailure,
        balance: Balance,
        outcome: &MemoryRequest,
    ) {
        let result = match outcome {
            MemoryRequest::Requested(_) => "requested",
            MemoryRequest::Sealed => "sealed",
            MemoryRequest::Withdrawn => "withdrawn",
            MemoryRequest::AlreadyRequested => "already_requested",
            MemoryRequest::Failed { .. } => "failed",
        };
        self.metrics
            .requests
            .with_label_values(&[label(reason), result])
            .inc();
        if matches!(outcome, MemoryRequest::Requested(_)) {
            tracing::info!(query=%candidate.query, ?reason, total=%balance.total, blocked=%balance.blocked,"Cluster memory cancellation accepted");
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(probes) = &mut self.probes
            && let MemoryRequest::Requested(end) = outcome
        {
            probes.ends.push(end.clone());
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(e) = &mut self.evidence
            && e.queries.contains(&candidate.query)
        {
            let stage = match reason {
                ClusterMemoryFailure::Pressure => Stage::Pressure,
                _ => Stage::Limit,
            };
            e.body["requests"]
                .as_array_mut()
                .unwrap()
                .push(json!({"id":[candidate.query.high(),candidate.query.low()],
                "stage":stage_name(stage), "generation":candidate.generation,"reason":label(reason),"result":result}));
        }
    }

    fn wait(&mut self, query: QueryId, end: Option<MemoryEnd>, state: Wait) {
        if state == Wait::SuspectedLeak {
            self.metrics.leaks.inc();
            tracing::warn!(%query,?end,"Suspected memory leak after cluster pressure failure");
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(e) = &mut self.evidence
            && e.queries.contains(&query)
        {
            let at = match end {
                Some(MemoryEnd::Business { at, .. }) => {
                    Some(at.saturating_duration_since(self.origin).as_micros() as u64)
                }
                _ => None,
            };
            e.body["previous"] =
                json!({"id":[query.high(),query.low()],"state":format!("{state:?}"),"end_us":at});
        }
    }

    fn finish(&mut self, decision: &Decision<MemoryEndObservation>, waiting: bool) {
        self.metrics.waiting.set(i64::from(
            waiting || matches!(decision, Decision::Pressure(..)),
        ));
        #[cfg(novarocks_dev_controls)]
        if let Some(e) = &mut self.evidence {
            e.decision(decision);
            if self.probes.is_none() {
                self.emit();
            }
        }
    }
    #[cfg(novarocks_dev_controls)]
    fn observing(&self) -> bool {
        self.observer
            .as_ref()
            .is_some_and(|owner| owner.is_active())
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_probes(&mut self) {
        self.probes = Some(ProbeObservations::default());
    }

    #[cfg(novarocks_dev_controls)]
    fn end_probes(&mut self) {
        self.probes = None;
        self.evidence = None;
    }

    #[cfg(novarocks_dev_controls)]
    fn probe_participants(&self, tokens: &[String]) -> bool {
        let (Some(owner), Some(probes)) = (&self.observer, &self.probes) else {
            return false;
        };
        owner
            .memory_probe_statements(tokens)
            .is_some_and(|statements| {
                self.metrics.registry.memory_candidates_belong_to(
                    &probes.candidates,
                    &statements
                        .iter()
                        .map(|token| (token.session().key().get(), token.generation()))
                        .collect::<Vec<_>>(),
                )
            })
    }

    #[cfg(novarocks_dev_controls)]
    fn unresolved(&mut self) -> bool {
        self.probes.as_mut().is_some_and(|probes| {
            probes.ends.retain(|end| end.get().is_none());
            !probes.ends.is_empty()
        })
    }

    #[cfg(novarocks_dev_controls)]
    fn time_us(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.origin).as_micros() as u64
    }

    #[cfg(novarocks_dev_controls)]
    fn finish_probes(&mut self, facts: Value) {
        if let Some(e) = &mut self.evidence {
            e.body["probe"] = facts;
            self.emit();
        }
    }
}

#[cfg(novarocks_dev_controls)]
impl Telemetry {
    fn emit(&mut self) {
        if let Some(e) = self.evidence.take()
            && self.observer.as_ref().is_some_and(|owner| {
                owner.is_active() && e.queries.is_subset(&owner.observed_memory_queries())
            })
        {
            tracing::info!(evidence_hex=%hex::encode(e.body.to_string()),"{}",novarocks_observation_markers::CLUSTER_MEMORY_ROUND);
        }
    }
}

#[cfg(all(test, novarocks_dev_controls))]
mod tests {
    use super::*;
    use novarocks_coordination::memory::ClusterMemoryLimits;
    use novarocks_coordination_types::{ExecutionFailureInput, ExecutionFailureSite};

    #[test]
    fn cluster_memory_actual_traversals_distinguish_empty_partial_and_skipped_coverage() {
        let first = MemoryCandidate {
            query: QueryId::new(3, 5),
            generation: 71,
            limits: ClusterMemoryLimits {
                user_bytes: 30,
                total_bytes: 40,
            },
        };
        let second = MemoryCandidate {
            query: QueryId::new(4, 5),
            generation: 72,
            ..first
        };
        let mut scores = Scores::default();
        scores.queries.insert(
            second.query,
            Balance {
                total: 15,
                blocked: 12,
                fresh_pressure: true,
            },
        );
        let mut e = Evidence {
            queries: BTreeSet::from([second.query]),
            body: json!({"round": 50, "version": 8}),
        };
        e.traversal(Stage::Limit, &scores, &[first, second]);
        e.traversal(Stage::Pressure, &scores, &[second]);
        assert_eq!(e.body["limit"], json!({"coverage":"incomplete"}));
        assert_eq!(
            e.body["pressure"],
            json!({"coverage":"complete", "candidates":[{
                "id":[4,5], "generation":72, "user_limit":30, "total_limit":40,
                "total":"15", "blocked":"12", "trigger":true
            }]})
        );
        assert_eq!(e.body["version"], 8);
        e.traversal(Stage::Pressure, &scores, &[]);
        assert_eq!(
            e.body["pressure"],
            json!({"coverage":"complete", "candidates":[]})
        );
        e.decision(&Decision::<()>::Limit);
        assert_eq!(
            e.body["pressure"],
            json!({"coverage":"skipped", "skip_reason":"limit_requested"})
        );
        e.decision(&Decision::<()>::Waiting);
        assert_eq!(
            e.body["pressure"],
            json!({"coverage":"skipped", "skip_reason":"waiting"})
        );
    }

    #[test]
    fn cluster_memory_observed_process_failure_requires_original_typed_facts() {
        use novarocks_cluster_types::testkit::worker_process_id;
        use novarocks_execution_types::{
            AttemptId, QueryExecutionId, SafeDetail, StageId, TaskFailurePhase, TaskId,
            TaskIdentity,
            failure::{
                FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
                memory_reason,
            },
        };
        let worker = worker_process_id();
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(3, 5), AttemptId::new(2).unwrap()).unwrap(),
            StageId::new(4).unwrap(),
            TaskId::new(7).unwrap(),
            worker,
        );
        for live in [Some(16), None] {
            let fact = FailureFact::new(
                FailureClass::Resource,
                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
            )
            .with_resource(ResourceFacts {
                request_scope: None,
                constraint_scope: Some(ResourceScope::Process),
                dimension: ResourceDimension::Bytes,
                requested: None,
                required_growth: None,
                limit: Some(16),
                live,
                committed: None,
            });
            let input = ExecutionFailureInput::new(
                fact,
                SafeDetail::truncating("diagnostic only"),
                ExecutionFailureSite::Task {
                    identity,
                    phase: TaskFailurePhase::Execution,
                },
            );
            assert_eq!(input.cluster_memory_failure(), None);
            let projected = failure_evidence(&input);
            assert_eq!(
                projected["reason"],
                if live.is_some() { "process" } else { "other" }
            );
            assert_eq!(
                projected["task"],
                json!({"process": worker.to_string(), "attempt":2,
                "stage":4, "task":7, "phase":"Execution"})
            );
            assert_eq!(projected["live"], json!(live));
        }
        let pressure = ExecutionFailureInput::cluster_memory(ClusterMemoryFailure::Pressure);
        assert_eq!(failure_evidence(&pressure)["reason"], "pressure");
    }
}
