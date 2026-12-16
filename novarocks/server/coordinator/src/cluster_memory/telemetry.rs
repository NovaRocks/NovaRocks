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

use super::{
    Balance, ClusterMemoryFailure, ClusterMemoryView, Decision, LowMemoryKillerPolicy,
    MemoryCandidate, MemoryEnd, MemoryRequest, OriginalRegistry, QueryId, Wait, WorkerProcessId,
};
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
}

#[cfg(novarocks_dev_controls)]
struct Evidence {
    queries: BTreeSet<QueryId>,
    body: Value,
}

fn label(reason: ClusterMemoryFailure) -> &'static str {
    match reason {
        ClusterMemoryFailure::UserLimit(_) => "user",
        ClusterMemoryFailure::TotalLimit(_) => "total",
        ClusterMemoryFailure::Pressure => "pressure",
    }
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
        }
    }

    pub(super) fn begin(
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
                    Some(Err((_, super::MemoryInfoError::Timeout))) => "timeout",
                    Some(Err((_, super::MemoryInfoError::Rejected(_)))) => "rejected",
                    Some(Err((_, super::MemoryInfoError::Invalid(_)))) => "invalid",
                    Some(Err((_, super::MemoryInfoError::Transport(_)))) => "transport",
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
            let Some(owner) = &self.observer else { return };
            let queries = owner.observed_memory_queries();
            if queries.is_empty() {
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
    pub(super) fn candidates(
        &mut self,
        scores: &super::view::Scores,
        open: impl FnOnce() -> Vec<MemoryCandidate>,
    ) {
        if let Some(e) = &mut self.evidence {
            e.body["candidates"]=Value::Array(open().into_iter().filter(|c|e.queries.contains(&c.query)).map(|c|{
                let b=scores.queries.get(&c.query).copied().unwrap_or_default();
                json!({"id":[c.query.high(),c.query.low()],"generation":c.generation,
                    "user_limit":c.limits.user_bytes,"total_limit":c.limits.total_bytes,"total":b.total.to_string(),
                    "blocked":b.blocked.to_string(),"trigger":b.fresh_pressure})
            }).collect());
        }
    }

    pub(super) fn submission(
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
        if let Some(e) = &mut self.evidence
            && e.queries.contains(&candidate.query)
        {
            e.body["requests"]
                .as_array_mut()
                .unwrap()
                .push(json!({"id":[candidate.query.high(),candidate.query.low()],
                "generation":candidate.generation,"reason":label(reason),"result":result}));
        }
    }

    pub(super) fn wait(&mut self, query: QueryId, end: Option<MemoryEnd>, state: Wait) {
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

    pub(super) fn finish(
        &mut self,
        decision: &Decision<super::MemoryEndObservation>,
        waiting: bool,
    ) {
        self.metrics.waiting.set(i64::from(
            waiting || matches!(decision, Decision::Pressure(..)),
        ));
        #[cfg(novarocks_dev_controls)]
        if let Some(mut e) = self.evidence.take()
            && self.observer.as_ref().is_some_and(|o| o.is_active())
        {
            e.body["decision"] = json!(match decision {
                Decision::Limit => "limit",
                Decision::Waiting => "waiting",
                Decision::NoTrigger => "no_trigger",
                Decision::Refused => "refused",
                Decision::Pressure(..) => "pressure",
            });
            tracing::info!(evidence_hex=%hex::encode(e.body.to_string()),"{}",novarocks_observation_markers::CLUSTER_MEMORY_ROUND);
        }
    }
}
