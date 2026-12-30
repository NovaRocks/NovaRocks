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

//! Completed query observations retained by count and completion age.

use super::execution_info::{ReleasedStatementDetails, StatementExecutionInfo};
use super::{
    ClientQueryColumns, ClientQueryDescription, ClientQueryDetail, ClientQueryFacts,
    ClientQueryFailure, ClientQueryHistoryConfig, ClientQueryHistoryStatus, ClientQueryObservation,
    ClientQueryState, ClientQueryText, ClientQueryTime, LiveQuery, ObservationTimes,
    StatementDetailAttempt, StatementDetailStage, StatementExecutionSnapshot,
};
use crate::optimizer_rules::OptimizerRuleSummary;
use novarocks_query_results::ResultPayloadBytes;
use novarocks_statement_context::statement_usage::{StatementSample, StatementUsageReader};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

// The native Query Application ID has a fixed validated wire shape.
type HistoryId = [u8; 27];
type Finished = (Instant, HistoryId);
const PENDING_PRUNE_INTERVAL: Duration = Duration::from_secs(1);

/// The protocol chooses the final public rendering after the original
/// conclusion wins. Pruning can detach this slot before that happens.
pub(super) struct FailureMessage {
    tracker: super::ClientQueryTextTracker,
    text: std::sync::OnceLock<Option<ClientQueryText>>,
}

impl FailureMessage {
    pub(super) fn retain(&self, message: &str) {
        self.text.get_or_init(|| {
            let mut copy = String::new();
            copy.try_reserve_exact(message.len()).ok()?;
            copy.push_str(message);
            let text = ClientQueryText::new(copy);
            text.observe_original_backing(&self.tracker);
            Some(text)
        });
    }
}

pub(super) struct HistoricalQuery {
    message: Option<Arc<FailureMessage>>,
    pub(super) id: ClientQueryText,
    pub(super) user: ClientQueryText,
    source: Option<ClientQueryText>,
    facts: Arc<ClientQueryFacts>,
    facts_bytes: usize,
    text: Option<ClientQueryText>,
    error: Option<ClientQueryFailure>,
    principal: Arc<str>,
    original_user: Arc<str>,
    times: ObservationTimes,
    /// Late reports reach the query pages through it. It holds no permit and no
    /// execution, and is absent for a statement that never ran.
    usage: Option<StatementUsageReader>,
    ended: SystemTime,
    pub(super) created_at: Instant,
    pub(super) ended_at: Instant,
    storage_unavailable: bool,
    pruned: bool,
    core: StatementExecutionSnapshot,
    compact_stage: Option<StatementDetailStage>,
    execution: Option<Arc<StatementExecutionInfo>>,
    rules: Vec<OptimizerRuleSummary>,
}

impl HistoricalQuery {
    pub(super) fn observe(
        &self,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
    ) -> ClientQueryObservation {
        let state = if self.error.is_some() {
            ClientQueryState::Failed
        } else {
            ClientQueryState::Finished
        };
        self.times.observation(
            self.id.clone(),
            now,
            state,
            columns.user.then(|| self.user.clone()),
            self.source.as_ref().filter(|_| columns.source).cloned(),
            self.text.as_ref().filter(|_| columns.query).cloned(),
            Some(self.ended),
            self.error,
        )
    }

    pub(super) fn detail(
        &self,
        process: novarocks_cluster_types::CoordinatorProcessId,
        columns: ClientQueryColumns,
        now: ClientQueryTime,
        pruned: bool,
        rule_limit: usize,
    ) -> ClientQueryDetail {
        let (execution, attempts, storage_unavailable) = match &self.execution {
            Some(execution) => execution.detail_observation(pruned),
            None => (self.core.clone(), Box::default(), false),
        };
        let message = self.message.as_ref().and_then(|slot| slot.text.get());
        ClientQueryDetail {
            process,
            facts: Arc::clone(&self.facts),
            current_group: None,
            failure_message: message.filter(|_| !pruned).cloned().flatten(),
            observation: self.observe(columns, now),
            elapsed: self.ended_at.saturating_duration_since(self.created_at),
            execution,
            attempts,
            pruned_output_stage: self
                .execution
                .is_none()
                .then(|| self.compact_stage.clone())
                .flatten(),
            optimizer_rules: if pruned {
                Vec::new()
            } else {
                self.rules.iter().take(rule_limit).cloned().collect()
            },
            pruned: self.pruned || pruned,
            storage_unavailable: self.storage_unavailable
                || storage_unavailable
                || matches!(message, Some(None)),
        }
    }

    /// The usage, the failure text and the output graph belong to one reading.
    pub(super) fn describe_output(
        &self,
        now: ClientQueryTime,
    ) -> (ClientQueryDescription, Option<StatementDetailAttempt>) {
        let mut description = self.describe(now);
        let execution = self.execution.as_ref();
        let (output, pending) = execution.map_or((None, false), |execution| {
            execution.output_observation(now.monotonic)
        });
        description.finalized &= !pending;
        (description, output)
    }

    pub(super) fn describe(&self, now: ClientQueryTime) -> ClientQueryDescription {
        let mut observation = self.observe(ClientQueryColumns::ALL, now);
        let mut fixed = true;
        if let Some(usage) = &self.usage {
            (observation.usage, fixed) = usage.page_sample();
        }
        // One reading decides both the text and whether it is still awaited.
        let message = self.message.as_ref().map(|slot| slot.text.get());
        ClientQueryDescription {
            observation,
            facts: Arc::clone(&self.facts),
            principal: Arc::clone(&self.principal),
            original_user: Arc::clone(&self.original_user),
            elapsed: self.ended_at.saturating_duration_since(self.created_at),
            current_group: None,
            failure_message: message.flatten().cloned().flatten(),
            finalized: fixed && !matches!(message, Some(None)),
            pruned: self.pruned,
        }
    }

    fn release_execution(&mut self) -> Option<ReleasedStatementDetails> {
        self.execution
            .take()
            .map(|execution| execution.release_history_details())
    }

    fn compact_execution(&mut self) -> Option<ReleasedStatementDetails> {
        if let Some(execution) = &self.execution {
            let (summary, stage, unobserved_attempt) = execution.pruned_execution_summary();
            self.storage_unavailable |= unobserved_attempt;
            self.compact_stage = stage;
            self.core = summary;
        }
        self.release_execution()
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "move a detached row out of the lock without allocating a box"
)]
pub(super) enum HistoryRelease {
    Row {
        _row: HistoricalQuery,
        _execution: Option<ReleasedStatementDetails>,
    },
    Details {
        _execution: Option<ReleasedStatementDetails>,
    },
    Activity {
        _backing: Vec<ResultPayloadBytes>,
    },
}

pub(super) struct RecentClientQueries {
    messages: super::ClientQueryTextTracker,
    facts_bytes: usize,
    config: Option<ClientQueryHistoryConfig>,
    rows: BTreeMap<HistoryId, HistoricalQuery>,
    finished: BTreeSet<Finished>,
    prune_check: Option<Instant>,
    maintenance_wake: tokio::sync::watch::Sender<Option<Instant>>,
}

impl RecentClientQueries {
    pub(super) fn new(config: Option<ClientQueryHistoryConfig>) -> Self {
        Self {
            messages: Default::default(),
            facts_bytes: 0,
            config,
            rows: BTreeMap::new(),
            finished: BTreeSet::new(),
            prune_check: None,
            maintenance_wake: tokio::sync::watch::channel(None).0,
        }
    }

    pub(super) fn reported_rule_stats_limit(&self) -> usize {
        self.config.unwrap_or_default().reported_rule_stats_limit
    }

    pub(super) fn subscribe(&self) -> tokio::sync::watch::Receiver<Option<Instant>> {
        self.maintenance_wake.subscribe()
    }

    pub(super) fn get(&self, id: &str) -> Option<&HistoricalQuery> {
        self.rows.get(id.as_bytes())
    }

    pub(super) fn get_live(&self, id: &str, now: Instant) -> Option<&HistoricalQuery> {
        self.get(id).filter(|row| row.created_at <= now)
    }

    pub(super) fn next(&self, after: Option<&str>, now: Instant) -> Option<&HistoricalQuery> {
        let start = after.map_or(Bound::Unbounded, |id| Bound::Excluded(id.as_bytes()));
        self.rows
            .range::<[u8], _>((start, Bound::Unbounded))
            .map(|(_, row)| row)
            .find(|row| row.created_at <= now)
    }

    fn next_expiry(&self) -> Option<Instant> {
        let config = self.config?;
        if self.rows.len() <= config.max_history {
            return None;
        }
        self.finished.first()?.0.checked_add(config.min_expire_age)
    }

    fn publish_next_expiry(&self) {
        let prune = self
            .config
            .filter(|config| self.rows.len() > config.max_history)
            .and(self.prune_check);
        let next = self.next_expiry().into_iter().chain(prune).min();
        self.maintenance_wake.send_if_modified(|current| {
            if *current == next {
                return false;
            }
            *current = next;
            true
        });
    }

    pub(super) fn status(&self) -> ClientQueryHistoryStatus {
        ClientQueryHistoryStatus {
            failure_messages: self.messages.status(),
            facts_bytes: self.facts_bytes,
            rows: self.rows.len(),
            oldest_finished: self.finished.first().map(|(ended_at, _)| *ended_at),
            next_expiry: self.next_expiry(),
        }
    }

    fn remove(&mut self, key: Finished) -> HistoricalQuery {
        assert!(
            self.finished.remove(&key),
            "exact original history finish key"
        );
        let original = self.rows.remove(&key.1).expect("exact original history ID");
        self.facts_bytes -= original.facts_bytes;
        if self.rows.is_empty() {
            self.rows = BTreeMap::new();
            self.finished = BTreeSet::new();
        }
        original
    }

    pub(super) fn evict_expired(&mut self, now: Instant) -> Vec<HistoryRelease> {
        let mut release = Vec::new();
        if let Some(config) = self.config {
            while self.rows.len() > config.max_history {
                let end = *self.finished.first().expect("indexed completed history");
                if now.saturating_duration_since(end.0) < config.min_expire_age || now < end.0 {
                    break;
                }
                let mut row = self.remove(end);
                let execution = row.release_execution();
                release.push(HistoryRelease::Row {
                    _row: row,
                    _execution: execution,
                });
            }
            self.prune_check = None;
            let excess = self.rows.len().saturating_sub(config.max_history);
            for key in self.finished.iter().take(excess) {
                let row = self
                    .rows
                    .get_mut(&key.1)
                    .expect("indexed original history row");
                let Some(execution) = &row.execution else {
                    continue;
                };
                if execution.history_detail_finalized_with_stage(now) {
                    let execution = row.compact_execution();
                    row.message = None;
                    row.rules = Vec::new();
                    row.pruned = true;
                    release.push(HistoryRelease::Details {
                        _execution: execution,
                    });
                } else if execution.history_detail_pending(now) {
                    self.prune_check = now.checked_add(PENDING_PRUNE_INTERVAL);
                }
            }
        }
        self.publish_next_expiry();
        release
    }

    pub(super) fn retain(
        &mut self,
        live: LiveQuery,
        usage: StatementSample,
        error: Option<ClientQueryFailure>,
        time: ClientQueryTime,
        execution: Arc<StatementExecutionInfo>,
        rules: Vec<OptimizerRuleSummary>,
    ) -> Vec<HistoryRelease> {
        let mut release = Vec::new();
        if self.config.is_some() {
            self.retain_observation(live, usage, error, time, &execution, rules, &mut release);
        }
        release.extend(self.evict_expired(time.monotonic));
        release
    }

    fn retain_observation(
        &mut self,
        live: LiveQuery,
        usage: StatementSample,
        error: Option<ClientQueryFailure>,
        time: ClientQueryTime,
        execution: &Arc<StatementExecutionInfo>,
        rules: Vec<OptimizerRuleSummary>,
        release: &mut Vec<HistoryRelease>,
    ) {
        let (history_execution, activity_backing) = execution.retain_history();
        let history_execution = history_execution.then(|| Arc::clone(execution));
        if !activity_backing.is_empty() {
            release.push(HistoryRelease::Activity {
                _backing: activity_backing,
            });
        }
        let (core, compact_stage, unobserved_attempt) = execution.pruned_execution_summary();
        let text = live
            .text
            .as_ref()
            .and_then(Weak::upgrade)
            .map(ClientQueryText);
        let id =
            HistoryId::try_from(live.id.as_str().as_bytes()).expect("validated original query ID");
        let times = ObservationTimes::snapshot(&live, usage, time);
        let message = error.map(|_| {
            let slot = Arc::new(FailureMessage {
                tracker: self.messages.clone(),
                text: Default::default(),
            });
            live.registration
                .0
                .history_message
                .set(Arc::downgrade(&slot))
                .expect("single history handoff");
            slot
        });
        let page_usage = live
            .decision
            .as_ref()
            .map(|decision| decision.usage_reader());
        let facts_bytes = live.facts.retained_bytes()
            + page_usage
                .as_ref()
                .map_or(0, StatementUsageReader::retained_bytes);
        self.facts_bytes += facts_bytes;
        let row = HistoricalQuery {
            message,
            facts: live.facts,
            facts_bytes,
            id: live.id,
            user: live.user,
            source: live.source,
            text,
            error,
            principal: Arc::clone(&live.registration.statement().principal),
            original_user: Arc::clone(&live.registration.statement().original_user),
            times,
            usage: page_usage,
            ended: time.wall_clock,
            created_at: live.created.monotonic,
            ended_at: time.monotonic,
            storage_unavailable: unobserved_attempt,
            pruned: false,
            core,
            compact_stage,
            execution: history_execution,
            rules,
        };
        assert!(
            self.rows.insert(id, row).is_none(),
            "one original history row"
        );
        assert!(
            self.finished.insert((time.monotonic, id)),
            "one original history finish key"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_public_copy_is_final_even_when_a_same_code_replay_arrives() {
        // Model the private OnceLock state after try_reserve_exact failed.
        let slot = FailureMessage {
            tracker: Default::default(),
            text: std::sync::OnceLock::from(None),
        };
        slot.retain("Query exceeded per-node memory limit");
        assert!(matches!(slot.text.get(), Some(None)));
        assert_eq!(slot.tracker.status().requested_bytes, 0);
    }
}
