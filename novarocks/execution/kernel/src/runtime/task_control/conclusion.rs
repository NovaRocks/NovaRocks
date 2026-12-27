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

//! Local proposals and receipts retain the originating failure in the execution host.
use novarocks_execution_types::{
    AbortCause, AcceptedConclusion, CancelReason, TaskConclusion, TaskFailurePhase, TaskIdentity,
    TerminationDetail,
};
use novarocks_failure_types::{FailureEvidence, FailureProjection};
use std::sync::Arc;

/// One owned proposal. A failure always carries its actual local originating
/// cause; a projected status summary cannot stand in for that cause.
#[derive(Debug)]
pub enum TaskConclusionProposal<C> {
    Succeeded,
    Canceled(CancelReason),
    Aborted(AbortCause),
    Failed { cause: C, phase: TaskFailurePhase },
}

/// Immutable local receipt. Only `neutral` crosses a role boundary. Sharing
/// this value never clones a rich source or the bounded wire diagnostic.
#[derive(Debug)]
pub struct AcceptedTaskConclusion<C> {
    neutral: AcceptedConclusion,
    originating_failure: Option<C>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConclusionSourceError {
    MissingOriginatingFailure,
    UnexpectedOriginatingFailure,
    StopObservationIsNotOriginating,
}
impl std::fmt::Display for ConclusionSourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MissingOriginatingFailure => {
                "accepted Task failure requires its originating local cause"
            }
            Self::UnexpectedOriginatingFailure => {
                "Task success or control conclusion cannot carry an originating failure"
            }
            Self::StopObservationIsNotOriginating => {
                "a stop observation cannot be the originating accepted Task failure"
            }
        })
    }
}
impl std::error::Error for ConclusionSourceError {}
impl<C> AcceptedTaskConclusion<C> {
    pub fn new(
        neutral: AcceptedConclusion,
        originating_failure: Option<C>,
    ) -> Result<Self, ConclusionSourceError>
    where
        C: std::error::Error + FailureProjection + Send + Sync + 'static,
    {
        Self::validate_source(&neutral, originating_failure.as_ref())?;
        Ok(Self {
            neutral,
            originating_failure,
        })
    }
    /// Preserve the exact caller-owned failure on validation errors.
    pub fn with_original_failure(
        neutral: AcceptedConclusion,
        source: C,
    ) -> Result<Self, (ConclusionSourceError, C)>
    where
        C: std::error::Error + FailureProjection + Send + Sync + 'static,
    {
        if let Err(error) = Self::validate_source(&neutral, Some(&source)) {
            return Err((error, source));
        }
        Ok(Self {
            neutral,
            originating_failure: Some(source),
        })
    }
    fn validate_source(
        neutral: &AcceptedConclusion,
        originating_failure: Option<&C>,
    ) -> Result<(), ConclusionSourceError>
    where
        C: std::error::Error + FailureProjection + Send + Sync + 'static,
    {
        let failed = matches!(
            neutral.conclusion(),
            TaskConclusion::Terminated(TerminationDetail::Failed(_))
        );
        match (failed, originating_failure.is_some()) {
            (true, false) => return Err(ConclusionSourceError::MissingOriginatingFailure),
            (false, true) => return Err(ConclusionSourceError::UnexpectedOriginatingFailure),
            _ => {}
        }
        if originating_failure.is_some_and(|source| {
            source.failure_fact().evidence() == FailureEvidence::StopObservation
        }) {
            return Err(ConclusionSourceError::StopObservationIsNotOriginating);
        }
        Ok(())
    }
    pub const fn neutral(&self) -> &AcceptedConclusion {
        &self.neutral
    }
    pub const fn originating_failure(&self) -> Option<&C> {
        self.originating_failure.as_ref()
    }
}
/// One owner adjudicates proposals and publishes the current Task conclusion.
/// `C` is a local domain-projected cause, never a generated DTO or a String.
// Design: ADR-0193 (docs/adr/ADR-0193-task-conclusion-proposals-and-settled-points.md)
pub trait TaskConclusionPort<C>: Send + Sync
where
    C: std::error::Error + FailureProjection + Send + Sync + 'static,
{
    fn identity(&self) -> TaskIdentity;
    /// Transfers one proposal; its published effect may become visible later.
    fn submit(&self, proposed: TaskConclusionProposal<C>);
    fn accepted(&self) -> Option<Arc<AcceptedTaskConclusion<C>>>;
}

#[cfg(test)]
mod source_ownership_tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{SafeDetail, TaskFailure};
    use std::num::NonZeroU64;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[derive(Debug)]
    struct Origin(Arc<AtomicUsize>);
    impl std::fmt::Display for Origin {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("originating local failure")
        }
    }
    impl std::error::Error for Origin {}
    impl novarocks_failure_types::FailureProjection for Origin {
        fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
            novarocks_failure_types::FailureFact::new(
                novarocks_failure_types::FailureClass::Data,
                novarocks_failure_types::FailureReason::new(
                    novarocks_failure_types::domain::EXECUTION,
                    std::num::NonZeroU16::new(65002).unwrap(),
                ),
            )
        }
    }
    impl Drop for Origin {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }
    fn receipt(conclusion: TaskConclusion) -> AcceptedConclusion {
        AcceptedConclusion::new(
            TaskIdentity::new(
                QueryExecutionId::new(QueryId::new(3701, 3702), AttemptId::new(1).unwrap())
                    .unwrap(),
                StageId::new(1).unwrap(),
                TaskId::new(1).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            NonZeroU64::new(1).unwrap(),
            conclusion,
        )
    }
    fn failed() -> TaskConclusion {
        TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            novarocks_failure_types::FailureFact::new(
                novarocks_failure_types::FailureClass::Data,
                novarocks_failure_types::FailureReason::new(
                    novarocks_failure_types::domain::EXECUTION,
                    std::num::NonZeroU16::new(65002).unwrap(),
                ),
            ),
            SafeDetail::truncating("originating local failure"),
        )))
    }
    type DropEvents = Arc<std::sync::Mutex<Vec<(&'static str, bool)>>>;
    #[derive(Debug)]
    struct RetainedOrigin {
        identity: Arc<()>,
        events: DropEvents,
        observed_stop: bool,
        panic_on_drop: bool,
    }
    impl std::fmt::Display for RetainedOrigin {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original retained source")
        }
    }
    impl std::error::Error for RetainedOrigin {}
    impl novarocks_failure_types::FailureProjection for RetainedOrigin {
        fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
            let reason = novarocks_failure_types::FailureReason::new(
                novarocks_failure_types::domain::EXECUTION,
                std::num::NonZeroU16::new(65002).unwrap(),
            );
            if self.observed_stop {
                novarocks_failure_types::FailureFact::stop_observation(reason)
            } else {
                novarocks_failure_types::FailureFact::new(
                    novarocks_failure_types::FailureClass::Data,
                    reason,
                )
            }
        }
    }
    impl Drop for RetainedOrigin {
        fn drop(&mut self) {
            self.events
                .lock()
                .unwrap()
                .push(("cause", std::thread::panicking()));
            assert!(!self.panic_on_drop, "controlled original source Drop panic");
        }
    }
    fn retained_source(
        events: &DropEvents,
        observed_stop: bool,
        panic_on_drop: bool,
    ) -> RetainedOrigin {
        RetainedOrigin {
            identity: Arc::new(()),
            events: events.clone(),
            observed_stop,
            panic_on_drop,
        }
    }
    #[test]
    fn refusal_returns_the_same_cause_without_disposal() {
        for observed_stop in [false, true] {
            let events = DropEvents::default();
            let source = retained_source(&events, observed_stop, false);
            let cause_identity = Arc::as_ptr(&source.identity);
            let neutral = receipt(if observed_stop {
                failed()
            } else {
                TaskConclusion::Succeeded
            });
            let (error, returned) =
                AcceptedTaskConclusion::with_original_failure(neutral, source).unwrap_err();
            assert_eq!(
                error,
                if observed_stop {
                    ConclusionSourceError::StopObservationIsNotOriginating
                } else {
                    ConclusionSourceError::UnexpectedOriginatingFailure
                }
            );
            assert_eq!(Arc::as_ptr(&returned.identity), cause_identity);
            assert!(
                events.lock().unwrap().is_empty(),
                "refusal transfers original custody back"
            );
            drop(returned);
            assert_eq!(*events.lock().unwrap(), [("cause", false)]);
        }
    }
    #[test]
    fn accepted_receipt_aliases_keep_the_original_retained_source_until_the_last_drop() {
        let events = DropEvents::default();
        let source = retained_source(&events, false, false);
        let cause_identity = Arc::as_ptr(&source.identity);
        let neutral = receipt(failed());
        let accepted = Arc::new(
            AcceptedTaskConclusion::with_original_failure(neutral.clone(), source).unwrap(),
        );
        assert_eq!(accepted.neutral(), &neutral);
        assert_eq!(
            Arc::as_ptr(&accepted.originating_failure().unwrap().identity),
            cause_identity
        );
        let alias = accepted.clone();
        assert!(std::ptr::eq(
            accepted.originating_failure().unwrap(),
            alias.originating_failure().unwrap()
        ));
        drop(accepted);
        assert!(events.lock().unwrap().is_empty());
        drop(alias);
        assert_eq!(*events.lock().unwrap(), [("cause", false)]);
    }
    #[test]
    fn accepted_and_unaccepted_causes_each_drop_once_even_on_unwind() {
        for accepted in [false, true] {
            let events = DropEvents::default();
            let source = retained_source(&events, false, true);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if accepted {
                    drop(
                        AcceptedTaskConclusion::with_original_failure(receipt(failed()), source)
                            .unwrap(),
                    );
                } else {
                    drop(source);
                }
            }));
            assert!(result.is_err());
            assert_eq!(*events.lock().unwrap(), [("cause", false)]);
        }
    }
    #[test]
    fn receipt_aliases_retain_one_nonclone_origin_until_the_last_reader_drops() {
        let drops = Arc::new(AtomicUsize::new(0));
        let original =
            AcceptedTaskConclusion::new(receipt(failed()), Some(Origin(Arc::clone(&drops))))
                .unwrap();
        let accepted = Arc::new(original);
        let alias = accepted.clone();
        assert!(std::ptr::eq(
            accepted.originating_failure().unwrap(),
            alias.originating_failure().unwrap()
        ));
        assert!(std::ptr::eq(accepted.neutral(), alias.neutral()));
        drop(accepted);
        assert_eq!(drops.load(Ordering::Acquire), 0);
        drop(alias);
        assert_eq!(drops.load(Ordering::Acquire), 1);
    }
    #[derive(Debug)]
    struct ObservedStop;
    impl std::fmt::Display for ObservedStop {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("observed stop")
        }
    }
    impl std::error::Error for ObservedStop {}
    impl novarocks_failure_types::FailureProjection for ObservedStop {
        fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
            novarocks_failure_types::FailureFact::stop_observation(
                novarocks_failure_types::FailureReason::new(
                    novarocks_failure_types::domain::EXECUTION,
                    std::num::NonZeroU16::new(65003).unwrap(),
                ),
            )
        }
    }
    #[test]
    fn an_immutable_failure_receipt_rejects_observations_as_primary_sources() {
        assert_eq!(
            AcceptedTaskConclusion::new(receipt(failed()), Some(ObservedStop)).unwrap_err(),
            ConclusionSourceError::StopObservationIsNotOriginating
        );
    }

    #[test]
    fn a_projected_failure_summary_cannot_replace_the_original_local_cause() {
        assert_eq!(
            AcceptedTaskConclusion::<Origin>::new(receipt(failed()), None).unwrap_err(),
            ConclusionSourceError::MissingOriginatingFailure
        );
        for control in [
            TaskConclusion::Succeeded,
            TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            TaskConclusion::Terminated(TerminationDetail::Aborted(AbortCause::PeerTaskFailed)),
        ] {
            let drops = Arc::new(AtomicUsize::new(0));
            let error = AcceptedTaskConclusion::new(
                receipt(control.clone()),
                Some(Origin(Arc::clone(&drops))),
            )
            .unwrap_err();
            assert_eq!(error, ConclusionSourceError::UnexpectedOriginatingFailure);
            assert_eq!(drops.load(Ordering::Acquire), 1);
            assert!(AcceptedTaskConclusion::<Origin>::new(receipt(control), None).is_ok());
        }
    }
}
