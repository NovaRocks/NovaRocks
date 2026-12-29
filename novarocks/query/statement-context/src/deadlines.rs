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

//! One deadline index per coordinator. An entry is never reused. The index
//! owns no statement, and advancement never calls a waiter or a connector.

use crate::statement_error::StatementError;
use novarocks_query_admission::UsageSource;
use novarocks_query_admission::{
    AdmissionConfig, AdmissionError, CancellationReason, DecisionOutcome, PlanningTimeLimit,
    QueryAdmission, StatementPlace, StatementScheduling,
};
use novarocks_query_results::{
    QueryResults, ResultWindowClass, ResultWindowGrant, StatementResults,
};
use novarocks_resource_api::stop::{StopSource, StopToken};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock, Weak},
    task::Waker,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

type Key = (Instant, u64, u64);
type Dispatch = Arc<dyn Fn(Waker) + Send + Sync>;

struct Entry {
    statement: Weak<Original>,
    key: Option<Key>,
    revision: u64,
}

#[derive(Default)]
struct Index {
    sequence: u64,
    active: BTreeMap<u64, Entry>,
    due: BTreeSet<Key>,
}

struct Deadlines {
    index: Mutex<Index>,
    changed: watch::Sender<()>,
    dispatch: Dispatch,
}

#[derive(Clone)]
pub struct StatementService {
    pub admission: QueryAdmission,
    pub results: QueryResults,
    deadlines: Arc<Deadlines>,
}

impl StatementService {
    pub fn new(
        config: AdmissionConfig,
        dispatch: impl Fn(Waker) + Send + Sync + 'static,
    ) -> Result<Self, AdmissionError> {
        let dispatch: Dispatch = Arc::new(dispatch);
        let notify = dispatch.clone();
        let admission = QueryAdmission::new(config, move |w| notify(w))?;
        Ok(Self::from_admission(admission, dispatch))
    }

    pub fn with_manager(
        manager: Arc<dyn novarocks_query_admission::ConfigurationManager>,
        dispatch: impl Fn(Waker) + Send + Sync + 'static,
    ) -> Self {
        let dispatch: Dispatch = Arc::new(dispatch);
        let notify = dispatch.clone();
        let admission = QueryAdmission::with_manager(manager, move |w| notify(w));
        Self::from_admission(admission, dispatch)
    }

    fn from_admission(admission: QueryAdmission, dispatch: Dispatch) -> Self {
        Self {
            admission,
            results: QueryResults::default(),
            deadlines: Arc::new(Deadlines {
                index: Mutex::default(),
                changed: watch::Sender::new(()),
                dispatch,
            }),
        }
    }

    pub fn prepare(&self) -> StatementContext {
        let mut index = self.deadlines.index.lock().unwrap();
        index.sequence = index
            .sequence
            .checked_add(1)
            .expect("statement identity exhausted");
        let id = index.sequence;
        let statement = Arc::new(Original {
            id,
            deadlines: self.deadlines.clone(),
            place: self.admission.statement(),
            results: self.results.statement(),
            stop: StopSource::new(),
            bound: OnceLock::new(),
        });
        index.active.insert(
            id,
            Entry {
                statement: Arc::downgrade(&statement),
                key: None,
                revision: 0,
            },
        );
        drop(index);
        self.deadlines.changed.send_replace(());
        StatementContext(statement)
    }

    pub fn statement(&self, deadline: Option<Instant>) -> StatementContext {
        let statement = self.prepare();
        statement.bind(deadline, None);
        statement
    }

    pub fn cancel_at(&self, reason: CancellationReason, at: Instant) -> usize {
        let active: Vec<_> = self
            .deadlines
            .index
            .lock()
            .unwrap()
            .active
            .values()
            .filter_map(|entry| entry.statement.upgrade())
            .collect();
        active
            .into_iter()
            .map(StatementContext)
            .filter(|statement| {
                let (won, _) = statement.place().record_cancel(reason.clone(), Some(at));
                statement.propagate();
                won
            })
            .count()
    }

    #[cfg(novarocks_dev_controls)]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.next()
    }

    #[cfg(novarocks_dev_controls)]
    pub fn expire_deadlines(&self) {
        self.advance()
    }

    fn next(&self) -> Option<Instant> {
        self.deadlines
            .index
            .lock()
            .unwrap()
            .due
            .first()
            .map(|key| key.0)
    }

    fn advance(&self) {
        loop {
            let statement = {
                let mut index = self.deadlines.index.lock().unwrap();
                let Some(&key) = index.due.first() else {
                    return;
                };
                if key.0 > Instant::now() {
                    return;
                }
                index.due.pop_first();
                let entry = index.active.get_mut(&key.1).expect("deadline registration");
                entry.key = None;
                entry.statement.upgrade()
            };
            if let Some(original) = statement {
                // A later segment can replace the one just removed. Only
                // the current decision, never this stale key, can cancel it.
                let statement = StatementContext(original);
                statement.place().check_at(Instant::now());
                statement.propagate();
            }
        }
    }

    pub async fn run_deadlines(&self, stop: StopToken) {
        let mut changed = self.deadlines.changed.subscribe();
        loop {
            changed.borrow_and_update();
            let next = self.next();
            tokio::select! {
                biased;
                _ = stop.stopped() => return,
                _ = async {
                    if let Some(at) = next {
                        tokio::time::sleep_until(at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => self.advance(),
                _ = changed.changed() => (),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct StatementId(u64);
impl StatementId {
    pub fn get(self) -> u64 {
        self.0
    }
}

/// Historical views hold observations alone, never an admission or a window.
#[derive(Clone, Debug)]
pub struct StatementObservation {
    pub admission: novarocks_query_admission::StatementAdmission,
    pub results: novarocks_query_results::ResultObservation,
}

struct Original {
    id: u64,
    deadlines: Arc<Deadlines>,
    place: Arc<StatementPlace>,
    results: StatementResults,
    stop: StopSource,
    bound: OnceLock<(Option<Instant>, Option<Duration>)>,
}

impl Drop for Original {
    fn drop(&mut self) {
        self.unregister();
    }
}

impl Original {
    fn unregister(&self) {
        let mut index = self.deadlines.index.lock().unwrap();
        let Some(entry) = index.active.remove(&self.id) else {
            return;
        };
        if let Some(key) = entry.key {
            index.due.remove(&key);
        }
        drop(index);
        self.deadlines.changed.send_replace(());
    }
}

/// A single SQL statement, shared by preparation, execution and publication.
/// Cloning creates neither another admission nor another clock.
#[derive(Clone)]
pub struct StatementContext(Arc<Original>);

impl StatementContext {
    pub fn id(&self) -> StatementId {
        StatementId(self.0.id)
    }
    pub fn same_statement(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub fn observation(&self) -> StatementObservation {
        StatementObservation {
            admission: self.place().observation(),
            results: self.results().observation(),
        }
    }
    pub fn check(&self) -> Result<(), StatementError> {
        if let DecisionOutcome::Failed(error, _) = self.place().check_at(Instant::now()) {
            self.propagate();
            return Err(error.into());
        }
        Ok(())
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.cancellation().deadline()
    }

    pub fn place(&self) -> &Arc<StatementPlace> {
        &self.0.place
    }
    pub fn results(&self) -> &StatementResults {
        &self.0.results
    }
    pub fn cancellation(&self) -> CancellationView {
        CancellationView(self.clone())
    }

    fn reindex(&self) {
        let deadlines = &self.0.deadlines;
        let mut index = deadlines.index.lock().unwrap();
        let Some(entry) = index.active.get_mut(&self.0.id) else {
            return;
        };
        entry.revision = entry
            .revision
            .checked_add(1)
            .expect("planning segment identity exhausted");
        let new = self
            .place()
            .next_deadline()
            .map(|at| (at, self.0.id, entry.revision));
        let old = std::mem::replace(&mut entry.key, new);
        if let Some(old) = old {
            index.due.remove(&old);
        }
        if let Some(new) = new {
            index.due.insert(new);
        }
        drop(index);
        deadlines.changed.send_replace(());
    }

    fn bind(&self, deadline: Option<Instant>, duration: Option<Duration>) {
        self.0
            .bound
            .set((deadline, duration))
            .expect("statement timeout already bound");
        self.place().bind_deadline(deadline);
        self.reindex();
        self.propagate();
    }

    pub fn bind_timeout(&self, duration: Option<Duration>) -> Result<(), AdmissionError> {
        if let DecisionOutcome::Failed(error, _) = self.place().outcome() {
            self.propagate();
            return Err(error);
        }
        let at = duration
            .map(|d| {
                Instant::now()
                    .checked_add(d)
                    .ok_or(AdmissionError::DeadlineOverflow)
            })
            .transpose()?;
        self.bind(at, duration);
        Ok(())
    }

    pub fn set_planning(&self, limit: Option<PlanningTimeLimit>) -> Result<(), AdmissionError> {
        let segment = limit
            .map(|limit| {
                Instant::now()
                    .checked_add(limit.duration())
                    .map(|at| (at, limit))
                    .ok_or(AdmissionError::DeadlineOverflow)
            })
            .transpose()?;
        let outcome = self.place().set_planning(segment);
        self.reindex();
        self.propagate();
        if let DecisionOutcome::Failed(error, _) = outcome {
            Err(error)
        } else {
            Ok(())
        }
    }

    pub fn propagate(&self) {
        if let DecisionOutcome::Failed(error, _) = self.place().outcome() {
            if !matches!(error, AdmissionError::Cancelled(_)) {
                self.0.unregister();
                return;
            }
            self.0.unregister();
            self.place().withdraw_failed();
            for waker in self.0.stop.take_stop_waiters() {
                (self.0.deadlines.dispatch)(waker);
            }
        }
    }

    pub fn settle(&self) -> bool {
        self.0.unregister();
        self.place().settle()
    }
}

/// The receipt is returned before propagation so the session registry can
/// install the matching management or protocol decision atomically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancellationReceipt {
    Requested,
    AlreadyRequested(CancellationReason),
    SuccessSealed,
    Rejected(AdmissionError),
}

impl StatementContext {
    pub fn record_cancel(&self, reason: CancellationReason) -> CancellationReceipt {
        let (won, outcome) = self.place().record_cancel(reason, None);
        if won {
            return CancellationReceipt::Requested;
        }
        match outcome {
            DecisionOutcome::Failed(AdmissionError::Cancelled(reason), _) => {
                CancellationReceipt::AlreadyRequested(reason)
            }
            DecisionOutcome::Failed(error, _) => CancellationReceipt::Rejected(error),
            DecisionOutcome::Sealed => CancellationReceipt::SuccessSealed,
            DecisionOutcome::Open => unreachable!("cancellation always decides an open statement"),
        }
    }

    pub fn cancel(&self, reason: CancellationReason) -> CancellationReceipt {
        let receipt = self.record_cancel(reason);
        self.propagate();
        receipt
    }

    /// Submission and synchronous refusal happen in the caller's turn.
    /// At claim the running position stays here, while the counted window
    /// moves into the result path without a second accounting transition.
    pub fn submit<Source: UsageSource + 'static>(
        &self,
        scheduling: StatementScheduling,
        class: Option<ResultWindowClass>,
        usage: Source,
    ) -> Result<
        impl Future<Output = Result<Option<ResultWindowGrant>, AdmissionError>> + Send + use<Source>,
        AdmissionError,
    > {
        self.place().begin_submission();
        let class = class.filter(|c| *c != ResultWindowClass::Internal);
        let count = class
            .map(|c| self.results().admission_count(c))
            .transpose()
            .map_err(|_| {
                self.place()
                    .fail_submission(AdmissionError::InvalidConfig("query result window"))
            })
            .inspect_err(|_| self.propagate())?;
        let pending = self
            .place()
            .submit(scheduling, count, Arc::new(usage))
            .inspect_err(|_| self.propagate())?;
        let original = self.clone();
        Ok(async move {
            let position = pending.await.inspect_err(|_| original.propagate())?;
            match (class, position) {
                (None, None) => Ok(None),
                (Some(class), Some(position)) => Ok(Some(
                    original
                        .results()
                        .adopt(class, position)
                        .expect("claimed the original counted result window"),
                )),
                _ => unreachable!("admission preserves the submitted position"),
            }
        })
    }
}

/// Read access for the original statement's executors.
#[derive(Clone)]
pub struct CancellationView(StatementContext);

impl CancellationView {
    pub fn belongs_to(&self, statement: &StatementContext) -> bool {
        self.0.same_statement(statement)
    }
    pub fn check_reason(&self) -> Option<CancellationReason> {
        self.0.place().check_at(Instant::now());
        self.recorded_reason()
    }
    pub fn recorded_reason(&self) -> Option<CancellationReason> {
        self.decision().map(|p| p.0)
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.0.0.bound.get().and_then(|b| b.0)
    }
    pub fn configured_timeout(&self) -> Option<Duration> {
        self.0.0.bound.get().and_then(|b| b.1)
    }
    pub fn is_open(&self) -> bool {
        self.0.place().check_at(Instant::now()) == DecisionOutcome::Open
    }
    pub fn decision(&self) -> Option<(CancellationReason, Instant)> {
        match self.0.place().outcome() {
            DecisionOutcome::Failed(AdmissionError::Cancelled(reason), at) => Some((reason, at)),
            _ => None,
        }
    }
    pub fn reason(&self) -> Option<CancellationReason> {
        self.0.place().check_at(Instant::now());
        self.0.propagate();
        self.decision().map(|pair| pair.0)
    }
    pub fn stop_token(&self) -> StopToken {
        self.0.0.stop.view()
    }
    pub async fn cancelled(&self) -> CancellationReason {
        if let Some(reason) = self.reason() {
            return reason;
        }
        self.stop_token().stopped().await;
        self.decision()
            .expect("only cancellation signals the statement stop")
            .0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query_results::{ResultClosingCut, ResultWindowClass};

    fn service() -> StatementService {
        let service = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit: 1,
                waiting_limit: 1,
            },
            Waker::wake,
        )
        .unwrap();
        service.admission.open();
        service
    }

    #[tokio::test(start_paused = true)]
    async fn preparation_is_not_timed_and_replacing_a_segment_erases_its_clock() {
        let service = service();
        let statement = service.prepare();
        let stop = StopSource::new();
        let clock = service.run_deadlines(stop.view());
        let scenario = async {
            let millis = Duration::from_millis;
            tokio::time::advance(millis(800)).await;
            assert_eq!(service.next(), None);
            statement.bind_timeout(Some(millis(500))).unwrap();
            let start = Instant::now();
            statement
                .set_planning(Some(PlanningTimeLimit::new(millis(10), "10ms")))
                .unwrap();
            assert_eq!(service.next(), Some(start + millis(10)));
            statement.set_planning(None).unwrap();
            statement
                .set_planning(Some(PlanningTimeLimit::new(millis(500), "500ms")))
                .unwrap();
            assert_eq!(service.deadlines.index.lock().unwrap().due.len(), 1);
            tokio::time::advance(millis(499)).await;
            assert_eq!(statement.cancellation().reason(), None);
            tokio::time::advance(millis(2)).await;
            statement.cancellation().stop_token().stopped().await;
            assert_eq!(
                statement.cancellation().decision(),
                Some((CancellationReason::DeadlineExceeded, start + millis(500)))
            );
            assert_eq!(service.next(), None);
            stop.request_stop();
        };
        tokio::join!(clock, scenario);
    }

    #[tokio::test(start_paused = true)]
    async fn drain_uses_the_original_cut_and_preserves_earlier_causes_and_seals() {
        let service = service();
        let start = Instant::now();
        let cut = start + Duration::from_secs(1);
        let first = service.statement(Some(cut + Duration::from_millis(1)));
        let second = service.statement(Some(cut));
        let third = service.statement(None);
        let sealed = service.statement(None);
        assert_eq!(sealed.place().seal_success(), DecisionOutcome::Sealed);
        let limit = PlanningTimeLimit::new(Duration::from_millis(700), "700ms");
        third.set_planning(Some(limit.clone())).unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        let drain = CancellationReason::CoordinatorDrainDeadlineExceeded;
        assert_eq!(service.cancel_at(drain.clone(), cut), 1);
        assert_eq!(service.cancel_at(drain.clone(), cut), 0);
        assert_eq!(first.cancellation().decision(), Some((drain, cut)));
        assert_eq!(
            second.cancellation().decision(),
            Some((CancellationReason::DeadlineExceeded, cut))
        );
        assert_eq!(
            third.cancellation().decision(),
            Some((
                CancellationReason::PlanningTimeExceeded { limit },
                start + Duration::from_millis(700)
            ))
        );
        assert_eq!(sealed.place().outcome(), DecisionOutcome::Sealed);
    }

    #[tokio::test]
    async fn internal_submission_claims_only_the_running_position() {
        let service = service();
        let statement = service.statement(None);
        let history = statement.results().observation();
        let claim = statement
            .submit(
                StatementScheduling::for_default_group(),
                Some(ResultWindowClass::Internal),
                crate::statement_usage::StatementUsageWriter::new().reader(),
            )
            .unwrap();
        assert_eq!(history.snapshot().held_positions, [0; 4]);
        assert!(claim.await.unwrap().is_none());
        assert_eq!(service.admission.snapshot().admitted_queries, 1);
        assert_eq!(history.snapshot().held_positions, [0; 4]);
        assert!(statement.settle());
        assert_eq!(service.admission.snapshot().admitted_queries, 0);
        assert_eq!(history.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn claimed_position_ends_at_cut_but_bytes_and_aliases_exit_independently() {
        for class in [ResultWindowClass::Local, ResultWindowClass::Client] {
            let service = service();
            let statement = service.prepare();
            let results = statement.results();
            let history = results.observation();
            let prep = results.preparation();
            let bytes = prep.track_payload_bytes(8).unwrap();
            assert_eq!(history.snapshot().held_positions, [0; 4]);
            assert_eq!(history.snapshot().retained_bytes, 8);
            statement.bind_timeout(None).unwrap();
            let position = statement
                .place()
                .submit(
                    StatementScheduling::for_default_group(),
                    Some(results.admission_count(class).unwrap()),
                    Arc::new(crate::statement_usage::StatementUsageWriter::new().reader()),
                )
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let grant = results.adopt(class, position).unwrap();
            let internal = results.internal();
            assert!(prep.shares_capacity_with(&internal.retain_alias()));
            assert!(!prep.belongs_to(service.prepare().results()));
            let (won, _) = statement
                .place()
                .record_cancel(CancellationReason::ClientCancelRequested, None);
            assert!(won);
            statement.propagate();
            assert_eq!(service.admission.snapshot().admitted_queries, 1);
            assert!(statement.settle());
            assert!(!statement.settle());
            let closing = results.closing(ResultClosingCut::AcceptedCancellation);
            assert_eq!(history.snapshot().held_positions.iter().sum::<usize>(), 3);
            drop((grant, internal, closing, prep, statement));
            assert_eq!(history.snapshot().held_positions, [0; 4]);
            assert_eq!(service.results.snapshot().retained_bytes, 8);
            drop(bytes);
            assert_eq!(history.snapshot().retained_bytes, 0);
        }
    }

    #[tokio::test]
    async fn queue_full_close_and_grant_keep_the_original_winner() {
        let service = service();
        let first = service.statement(None);
        let second = service.statement(None);
        let third = service.statement(None);
        let grant = first
            .submit(
                StatementScheduling::for_default_group(),
                Some(ResultWindowClass::Client),
                crate::statement_usage::StatementUsageWriter::new().reader(),
            )
            .unwrap();
        let queued = second
            .submit(
                StatementScheduling::for_default_group(),
                None,
                crate::statement_usage::StatementUsageWriter::new().reader(),
            )
            .unwrap();
        assert!(matches!(
            third.submit(
                StatementScheduling::for_default_group(),
                None,
                crate::statement_usage::StatementUsageWriter::new().reader()
            ),
            Err(AdmissionError::QueryQueueFull(_))
        ));
        assert!(matches!(
            third.cancel(CancellationReason::Requested),
            CancellationReceipt::Rejected(AdmissionError::QueryQueueFull(_))
        ));
        service.admission.close();
        assert!(matches!(queued.await, Err(AdmissionError::Closed)));
        let window = grant.await.unwrap().unwrap();
        assert!(window.belongs_to(first.results()));
        assert_eq!(
            first.cancel(CancellationReason::Requested),
            CancellationReceipt::Requested
        );
        assert_eq!(service.admission.snapshot().admitted_queries, 1);
        assert!(first.settle());
        assert_eq!(service.admission.snapshot().admitted_queries, 0);
    }
}

#[cfg(novarocks_dev_controls)]
pub use fixtures::AdmittedQuery;
#[cfg(novarocks_dev_controls)]
mod fixtures {
    use super::*;
    /// Development fixtures take the same queue and original window as SQL.
    /// An unexpected wait is a fixture setup failure.
    pub struct AdmittedQuery {
        pub statement: StatementContext,
    }

    impl StatementService {
        pub fn test_ready(config: AdmissionConfig) -> Self {
            let service = Self::new(config, std::task::Waker::wake).unwrap();
            service.admission.open();
            service
        }

        /// Check the independently owned positions after the fixture has joined its work.
        pub fn assert_idle(&self) {
            let admission = self.admission.snapshot();
            assert_eq!(
                (admission.admitted_queries, admission.queued_queries),
                (0, 0)
            );
            assert_eq!(self.results.snapshot().held_positions, [0; 4]);
        }

        pub async fn wait_until_idle(&self) {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while self.admission.snapshot().admitted_queries != 0
                    || self.admission.snapshot().queued_queries != 0
                    || self.results.snapshot().held_positions != [0; 4]
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("statement and result positions must be returned");
        }

        pub fn test_query(&self) -> AdmittedQuery {
            self.test_admit(None, None).0
        }

        pub fn test_window(&self, class: ResultWindowClass) -> (AdmittedQuery, ResultWindowGrant) {
            let (query, window) = self.test_admit(Some(class), None);
            let window = window.unwrap_or_else(|| query.statement.results().internal());
            (query, window)
        }

        pub fn test_admit(
            &self,
            class: Option<ResultWindowClass>,
            deadline: Option<tokio::time::Instant>,
        ) -> (AdmittedQuery, Option<ResultWindowGrant>) {
            use futures::FutureExt;
            let statement = self.statement(deadline);
            let window = statement
                .submit(
                    StatementScheduling::for_default_group(),
                    class,
                    crate::statement_usage::StatementUsageWriter::new().reader(),
                )
                .unwrap()
                .now_or_never()
                .expect("fixture needs a free running position")
                .unwrap();
            (AdmittedQuery { statement }, window)
        }
    }
}
