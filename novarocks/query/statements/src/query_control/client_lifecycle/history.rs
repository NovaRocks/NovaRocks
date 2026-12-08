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

//! Completed query observations and their FE service-account ownership.

use super::execution_info::{ReleasedStatementDetails, StatementExecutionInfo};
use super::{
    ClientQueryColumns, ClientQueryDetail, ClientQueryFailure, ClientQueryHistoryConfig,
    ClientQueryHistoryStatus, ClientQueryObservation, ClientQueryState, ClientQueryText,
    ClientQueryTime, LiveQuery, ObservationTimes, StatementDetailStage, StatementExecutionSnapshot,
    StatementStageSnapshot,
};
use novarocks_memory::{Account, ExternalBound, FundingDomain};
use novarocks_type_contract::owned_resources::{btree, layout::arc_layout};
use novarocks_workload_control::ResultPayloadBytes;
use std::alloc::Layout;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

// The native Query Application ID has a fixed validated wire shape.
type HistoryId = [u8; 27];
type Finished = (Instant, HistoryId);
const PENDING_PRUNE_INTERVAL: Duration = Duration::from_secs(1);

struct HistoryFunding {
    domain: FundingDomain,
    bound: ExternalBound,
}

pub(super) struct HistoryBudget {
    account: Option<Account>,
    funding: Mutex<Option<HistoryFunding>>,
    retained: AtomicUsize,
    version: AtomicU64,
}

impl HistoryBudget {
    fn new(account: Option<Account>) -> Arc<Self> {
        Arc::new(Self {
            account,
            funding: Mutex::new(None),
            retained: AtomicUsize::new(0),
            version: AtomicU64::new(0),
        })
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: usize) -> Option<HistoryCharge> {
        self.grow(bytes)?;
        Some(HistoryCharge {
            budget: Arc::clone(self),
            bytes,
            refund_tally: Mutex::new(None),
        })
    }

    fn grow(&self, bytes: usize) -> Option<()> {
        if bytes == 0 {
            return Some(());
        }
        let mut funding = self.funding.lock().unwrap();
        if funding.is_none() {
            let domain = self.account.as_ref()?.create_domain(0).ok()?;
            let bound = domain.external_bound(0).ok()?;
            *funding = Some(HistoryFunding { domain, bound });
        }
        funding
            .as_mut()?
            .bound
            .grow_by(u64::try_from(bytes).ok()?)
            .ok()?;
        self.retained.fetch_add(bytes, Ordering::AcqRel);
        self.changed();
        Some(())
    }

    fn refund(&self, bytes: usize) -> u64 {
        if bytes == 0 {
            return 0;
        }
        let mut funding = self.funding.lock().unwrap();
        let funding = funding.as_mut().expect("funded history charge");
        let bytes_u64 = u64::try_from(bytes).expect("admitted history memory");
        funding.bound.shrink_to(
            funding
                .bound
                .remaining_bytes()
                .checked_sub(bytes_u64)
                .expect("exact bound refund"),
        );
        let actual = funding.domain.trim_idle_to(0);
        let previous = self.retained.fetch_sub(bytes, Ordering::AcqRel);
        assert!(previous >= bytes, "history byte charge underflow");
        self.changed();
        actual
    }

    fn changed(&self) {
        self.version.fetch_add(1, Ordering::AcqRel);
    }
}

#[must_use = "the original backing keeps its history charge through the last alias"]
pub(super) struct HistoryCharge {
    budget: Arc<HistoryBudget>,
    bytes: usize,
    refund_tally: Mutex<Option<Weak<AtomicU64>>>,
}

impl HistoryCharge {
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn try_grow(&mut self, additional: usize) -> bool {
        let Some(bytes) = self.bytes.checked_add(additional) else {
            return false;
        };
        if self.budget.grow(additional).is_none() {
            return false;
        }
        self.bytes = bytes;
        true
    }

    fn split(&mut self, bytes: usize) -> Self {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .expect("reserved history backing");
        Self {
            budget: Arc::clone(&self.budget),
            bytes,
            refund_tally: Mutex::new(None),
        }
    }

    pub(super) fn backing_changed(&self) {
        self.budget.changed();
    }

    pub(super) fn measure_refund(&self, tally: &Arc<AtomicU64>) {
        *self.refund_tally.lock().unwrap() = Some(Arc::downgrade(tally));
    }
}

impl Drop for HistoryCharge {
    fn drop(&mut self) {
        let actual = self.budget.refund(self.bytes);
        if let Some(tally) = self
            .refund_tally
            .get_mut()
            .unwrap()
            .take()
            .and_then(|weak| weak.upgrade())
        {
            tally.fetch_add(actual, Ordering::AcqRel);
        }
    }
}

pub(super) struct HistoricalQuery {
    pub(super) id: ClientQueryText,
    pub(super) user: ClientQueryText,
    source: Option<ClientQueryText>,
    text: Option<ClientQueryText>,
    error: Option<ClientQueryFailure>,
    times: ObservationTimes,
    ended: SystemTime,
    pub(super) created_at: Instant,
    pub(super) ended_at: Instant,
    execution_started: Option<SystemTime>,
    storage_unavailable: bool,
    pruned: bool,
    core: StatementExecutionSnapshot,
    compact: Option<HistorySummaryPin>,
    compact_stage: Option<StatementDetailStage>,
    execution: Option<Arc<StatementExecutionInfo>>,
    index_charge: HistoryCharge,
}

struct HistorySummary {
    snapshot: StatementExecutionSnapshot,
    charge: HistoryCharge,
}

pub(super) struct HistorySummaryPin(Arc<HistorySummary>);

impl Clone for HistorySummaryPin {
    fn clone(&self) -> Self {
        let pin = Self(Arc::clone(&self.0));
        self.0.charge.backing_changed();
        pin
    }
}

impl Drop for HistorySummaryPin {
    fn drop(&mut self) {
        self.0.charge.backing_changed();
    }
}

impl std::fmt::Debug for HistorySummaryPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistorySummaryPin").finish_non_exhaustive()
    }
}

impl HistorySummaryPin {
    fn bytes(snapshot: &StatementExecutionSnapshot) -> Option<usize> {
        let stage = snapshot.output_stage.as_ref()?.stages.first()?;
        arc_layout(Layout::new::<HistorySummary>())
            .ok()?
            .size()
            .checked_add(
                arc_layout(Layout::new::<StatementStageSnapshot>())
                    .ok()?
                    .size(),
            )?
            .checked_add(stage.stage_id.capacity())?
            .checked_add(
                arc_layout(Layout::array::<usize>(stage.upstream.len()).ok()?)
                    .ok()?
                    .size(),
            )
    }

    fn new(budget: &Arc<HistoryBudget>, snapshot: StatementExecutionSnapshot) -> Option<Self> {
        let charge = budget.reserve(Self::bytes(&snapshot)?)?;
        Some(Self(Arc::new(HistorySummary { snapshot, charge })))
    }

    fn exclusive_charge(&self) -> Option<&HistoryCharge> {
        (Arc::strong_count(&self.0) == 1).then_some(&self.0.charge)
    }

    fn refresh(&mut self, snapshot: StatementExecutionSnapshot) {
        let summary =
            Arc::get_mut(&mut self.0).expect("compact summary has no readers before publication");
        if snapshot.output_stage.is_none()
            || Self::bytes(&snapshot).is_some_and(|bytes| bytes <= summary.charge.bytes())
        {
            summary.snapshot = snapshot;
        }
    }
}

fn exclusively_held_charge(text: &ClientQueryText) -> Option<&HistoryCharge> {
    if Arc::strong_count(&text.0) == 1 {
        text.0.history_charge.get()
    } else {
        None
    }
}

impl HistoricalQuery {
    pub(super) fn observe(&self, columns: ClientQueryColumns) -> ClientQueryObservation {
        let state = if self.error.is_some() {
            ClientQueryState::Failed
        } else {
            ClientQueryState::Finished
        };
        self.times.observation(
            self.id.clone(),
            state,
            columns.user.then(|| self.user.clone()),
            self.source.as_ref().filter(|_| columns.source).cloned(),
            self.text.as_ref().filter(|_| columns.query).cloned(),
            Some(self.ended),
            self.error,
        )
    }

    pub(super) fn detail(&self, columns: ClientQueryColumns, pruned: bool) -> ClientQueryDetail {
        let mut pin = None;
        let (execution, attempts, storage_unavailable) = match &self.execution {
            Some(execution) => execution.detail_observation(pruned),
            None => {
                let mut snapshot = self.core.clone();
                if let Some(compact) = &self.compact {
                    snapshot.output_stage = compact.0.snapshot.output_stage.clone();
                    pin = Some(compact.clone());
                }
                (snapshot, Box::default(), false)
            }
        };
        ClientQueryDetail {
            observation: self.observe(columns),
            execution_started: self.execution_started,
            elapsed: self.ended_at.saturating_duration_since(self.created_at),
            execution,
            attempts,
            pruned_output_stage: self
                .execution
                .is_none()
                .then(|| self.compact_stage.clone())
                .flatten(),
            pruned: self.pruned || pruned,
            storage_unavailable: self.storage_unavailable || storage_unavailable,
            _history_summary: pin,
        }
    }

    fn optional_backing(&self) -> impl Iterator<Item = &ClientQueryText> {
        self.source.iter().chain(self.text.iter())
    }

    fn backing(&self) -> impl Iterator<Item = &ClientQueryText> {
        [&self.id, &self.user]
            .into_iter()
            .chain(self.optional_backing())
    }

    fn measure_refund(&self, tally: &Arc<AtomicU64>) {
        self.index_charge.measure_refund(tally);
        for charge in self.backing().filter_map(exclusively_held_charge) {
            charge.measure_refund(tally);
        }
        if let Some(charge) = self
            .compact
            .as_ref()
            .and_then(HistorySummaryPin::exclusive_charge)
        {
            charge.measure_refund(tally);
        }
    }

    fn evictable_bytes(&self) -> usize {
        let diagnostic = self
            .execution
            .as_ref()
            .map_or(0, |execution| execution.history_evictable_bytes());
        let compact = self
            .compact
            .as_ref()
            .and_then(HistorySummaryPin::exclusive_charge)
            .map_or(0, HistoryCharge::bytes);
        self.backing().filter_map(exclusively_held_charge).fold(
            self.index_charge
                .bytes()
                .saturating_add(compact)
                .saturating_add(diagnostic),
            |sum, charge| sum.saturating_add(charge.bytes()),
        )
    }

    fn release_execution(&mut self) -> Option<ReleasedStatementDetails> {
        self.execution
            .take()
            .map(|execution| execution.release_history_details())
    }

    fn compact_execution(&mut self) -> Option<ReleasedStatementDetails> {
        if let Some(execution) = &self.execution {
            let (mut summary, stage, unobserved_attempt) = execution.pruned_execution_summary();
            self.storage_unavailable |= unobserved_attempt;
            self.compact_stage = stage;
            if let Some(compact) = &mut self.compact {
                compact.refresh(summary.clone());
            } else if summary.output_stage.is_some() {
                self.storage_unavailable = true;
            }
            summary.output_stage = None;
            self.core = summary;
        }
        self.release_execution()
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "move a detached row out of the lock without allocating a box during reclaim"
)]
pub(super) enum HistoryRelease {
    Row {
        _row: HistoricalQuery,
        _execution: Option<ReleasedStatementDetails>,
    },
    Optional {
        _source: Option<ClientQueryText>,
        _text: Option<ClientQueryText>,
        _execution: Option<ReleasedStatementDetails>,
    },
    Activity {
        _charges: Vec<ResultPayloadBytes>,
    },
}

pub(super) struct RecentClientQueries {
    config: Option<ClientQueryHistoryConfig>,
    budget: Arc<HistoryBudget>,
    response_budget: Arc<HistoryBudget>,
    rows: BTreeMap<HistoryId, HistoricalQuery>,
    finished: BTreeSet<Finished>,
    optional: BTreeSet<Finished>,
    prune_check: Option<Instant>,
    maintenance_wake: tokio::sync::watch::Sender<Option<Instant>>,
    not_retained: u64,
    pressure_evictions: u64,
}

impl RecentClientQueries {
    pub(super) fn new(config: Option<(ClientQueryHistoryConfig, Option<Account>)>) -> Self {
        let (config, account) =
            config.map_or((None, None), |(config, account)| (Some(config), account));
        Self {
            config,
            budget: HistoryBudget::new(account.clone()),
            response_budget: HistoryBudget::new(account),
            rows: BTreeMap::new(),
            finished: BTreeSet::new(),
            optional: BTreeSet::new(),
            prune_check: None,
            maintenance_wake: tokio::sync::watch::channel(None).0,
            not_retained: 0,
            pressure_evictions: 0,
        }
    }

    pub(super) fn subscribe(&self) -> tokio::sync::watch::Receiver<Option<Instant>> {
        self.maintenance_wake.subscribe()
    }

    pub(super) fn response_budget(&self) -> Arc<HistoryBudget> {
        Arc::clone(&self.response_budget)
    }

    pub(super) fn get(&self, id: &str) -> Option<&HistoricalQuery> {
        self.rows.get(id.as_bytes())
    }

    pub(super) fn get_live(&self, id: &str, now: Instant) -> Option<&HistoricalQuery> {
        self.get(id).filter(|row| row.created_at <= now)
    }

    pub(super) fn next(
        &self,
        principal: &str,
        after: Option<&str>,
        now: Instant,
    ) -> Option<&HistoricalQuery> {
        let start = after.map_or(Bound::Unbounded, |id| Bound::Excluded(id.as_bytes()));
        self.rows
            .range::<[u8], _>((start, Bound::Unbounded))
            .map(|(_, row)| row)
            .find(|row| row.created_at <= now && row.user.as_str() == principal)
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
        let before = self.budget.version.load(Ordering::Acquire);
        let evictable_bytes = self.rows.values().fold(0usize, |bytes, row| {
            bytes.saturating_add(row.evictable_bytes())
        });
        let retained_bytes = self.budget.retained.load(Ordering::Acquire);
        let after = self.budget.version.load(Ordering::Acquire);
        ClientQueryHistoryStatus {
            retained_bytes,
            evictable_bytes: if before == after {
                evictable_bytes.min(retained_bytes)
            } else {
                0
            },
            classification_version: after,
            not_retained: self.not_retained,
            pressure_evictions: self.pressure_evictions,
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
        self.optional.remove(&key);
        let original = self.rows.remove(&key.1).expect("exact original history ID");
        if self.rows.is_empty() {
            self.rows = BTreeMap::new();
            self.finished = BTreeSet::new();
            self.optional = BTreeSet::new();
        }
        self.budget.changed();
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
                    row.pruned = true;
                    if row.optional_backing().next().is_none() {
                        self.optional.remove(key);
                    }
                    self.budget.changed();
                    release.push(HistoryRelease::Optional {
                        _source: None,
                        _text: None,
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

    pub(super) fn reclaim_oldest_optional(
        &mut self,
        tally: &Arc<AtomicU64>,
    ) -> Option<HistoryRelease> {
        let key = self.optional.pop_first()?;
        let row = self
            .rows
            .get_mut(&key.1)
            .expect("indexed original history row");
        assert!(row.execution.is_some() || row.optional_backing().next().is_some());
        for charge in row.optional_backing().filter_map(exclusively_held_charge) {
            charge.measure_refund(tally);
        }
        let execution = row.compact_execution();
        if let Some(execution) = &execution {
            execution.measure_refund(tally);
        }
        let release = HistoryRelease::Optional {
            _source: row.source.take(),
            _text: row.text.take(),
            _execution: execution,
        };
        row.storage_unavailable = true;
        self.budget.changed();
        Some(release)
    }

    pub(super) fn reclaim_oldest(&mut self, tally: &Arc<AtomicU64>) -> Option<HistoryRelease> {
        let key = *self.finished.first()?;
        let mut row = self.remove(key);
        let execution = row.release_execution();
        if let Some(execution) = &execution {
            execution.measure_refund(tally);
        }
        row.measure_refund(tally);
        self.pressure_evictions = self.pressure_evictions.saturating_add(1);
        self.publish_next_expiry();
        Some(HistoryRelease::Row {
            _row: row,
            _execution: execution,
        })
    }

    fn backing_bytes(&self, text: &ClientQueryText) -> Option<usize> {
        match text.0.history_charge.get() {
            Some(charge) if Arc::ptr_eq(&self.budget, &charge.budget) => Some(0),
            Some(_) => None,
            None => text.retained_bytes(),
        }
    }

    fn attach_backing(text: &ClientQueryText, budget: &mut HistoryCharge, bytes: usize) {
        if bytes == 0 {
            return;
        }
        assert!(
            text.0.history_charge.set(budget.split(bytes)).is_ok(),
            "an original backing gets one pre-admitted history charge"
        );
    }

    pub(super) fn retain(
        &mut self,
        live: LiveQuery,
        error: Option<ClientQueryFailure>,
        time: ClientQueryTime,
        execution: Arc<StatementExecutionInfo>,
    ) -> Vec<HistoryRelease> {
        let mut release = Vec::new();
        if self.config.is_some() {
            match self.retain_observation(live, error, time, &execution, &mut release) {
                Some(()) => {}
                None => {
                    execution.decline_history_details();
                    self.not_retained = self.not_retained.saturating_add(1);
                }
            }
        }
        release.extend(self.evict_expired(time.monotonic));
        release
    }

    fn retain_observation(
        &mut self,
        live: LiveQuery,
        error: Option<ClientQueryFailure>,
        time: ClientQueryTime,
        execution: &Arc<StatementExecutionInfo>,
        release: &mut Vec<HistoryRelease>,
    ) -> Option<()> {
        // One fully allocated node per entry in each index is a conservative
        // bound on both BTree geometries, including any transient split.
        let index_bytes = btree::node_layout::<HistoryId, HistoricalQuery>()
            .ok()?
            .size()
            .checked_add(
                btree::node_layout::<Finished, ()>()
                    .ok()?
                    .size()
                    .checked_mul(2)?,
            )?;
        let core_id = self.backing_bytes(&live.id)?;
        let core_user = self.backing_bytes(&live.user)?;
        let core_bytes = index_bytes.checked_add(core_id)?.checked_add(core_user)?;
        let mut charge = self.budget.reserve(core_bytes)?;
        let (mut core, compact_stage, unobserved_attempt) = execution.pruned_execution_summary();
        let needs_compact = core.output_stage.is_some();
        let compact = HistorySummaryPin::new(&self.budget, core.clone());
        core.output_stage = None;
        let text = live
            .text
            .as_ref()
            .and_then(Weak::upgrade)
            .map(ClientQueryText);
        let text_bytes = text
            .as_ref()
            .map_or(Some(0), |backing| self.backing_bytes(backing));
        let source_bytes = live
            .source
            .as_ref()
            .map_or(Some(0), |backing| self.backing_bytes(backing));
        let mut diagnostics_charge = text_bytes
            .and_then(|text| text.checked_add(source_bytes?))
            .and_then(|bytes| self.budget.reserve(bytes));
        let adopted = if diagnostics_charge.is_some() && (!needs_compact || compact.is_some()) {
            execution.retain_history(&self.budget)
        } else {
            None
        };
        let keep_diagnostics = adopted.is_some();
        if !keep_diagnostics {
            execution.decline_history_details();
        }
        let history_execution = adopted
            .filter(|charges| !charges.is_empty())
            .map(|charges| {
                release.push(HistoryRelease::Activity { _charges: charges });
                Arc::clone(execution)
            });

        Self::attach_backing(&live.id, &mut charge, core_id);
        Self::attach_backing(&live.user, &mut charge, core_user);
        if let Some(mut diagnostics) = diagnostics_charge.take().filter(|_| keep_diagnostics) {
            if let Some(text) = &text {
                Self::attach_backing(
                    text,
                    &mut diagnostics,
                    text_bytes.expect("admitted text bytes"),
                );
            }
            if let Some(source) = &live.source {
                Self::attach_backing(
                    source,
                    &mut diagnostics,
                    source_bytes.expect("admitted source bytes"),
                );
            }
            debug_assert_eq!(diagnostics.bytes(), 0);
        }
        debug_assert_eq!(charge.bytes, index_bytes);
        let id =
            HistoryId::try_from(live.id.as_str().as_bytes()).expect("validated original query ID");
        let times = ObservationTimes::snapshot(&live, time);
        let row = HistoricalQuery {
            id: live.id,
            user: live.user,
            source: live.source.filter(|_| keep_diagnostics),
            text: text.filter(|_| keep_diagnostics),
            error,
            times,
            ended: time.wall_clock,
            created_at: live.created.monotonic,
            ended_at: time.monotonic,
            execution_started: live
                .events
                .planning_started
                .map(|started| started.wall_clock),
            storage_unavailable: !keep_diagnostics || unobserved_attempt,
            pruned: false,
            core,
            compact,
            compact_stage,
            execution: history_execution,
            index_charge: charge,
        };
        if row.execution.is_some() || row.optional_backing().next().is_some() {
            assert!(self.optional.insert((time.monotonic, id)));
        }
        assert!(
            self.rows.insert(id, row).is_none(),
            "one original history row"
        );
        assert!(
            self.finished.insert((time.monotonic, id)),
            "one original history finish key"
        );
        self.budget.changed();
        Some(())
    }
}
