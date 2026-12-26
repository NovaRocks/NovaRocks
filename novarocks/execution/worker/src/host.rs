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

//! Task-scoped access to execution and original local failures.
use novarocks_execution_types::{SafeDetail, TaskFailureCategory, failure::FailureProjection};
use std::{fmt, sync::Arc};
/// Immutable metadata observes one exact accepted Task without retaining its
/// owner, reporter, runtime, input, or publication capability. A short loan
/// upgrades the owner only while an operation is actually using it.
#[derive(Clone)]
pub struct TaskPreparationView {
    owner: std::sync::Weak<dyn novarocks_execution::runtime::task_control::TaskExecutionPort>,
    identity: novarocks_execution_types::TaskIdentity,
}

impl TaskPreparationView {
    pub(crate) fn from_task(
        owner: &Arc<dyn novarocks_execution::runtime::task_control::TaskExecutionPort>,
    ) -> Self {
        Self {
            owner: Arc::downgrade(owner),
            identity: owner.identity(),
        }
    }
    pub const fn identity(&self) -> novarocks_execution_types::TaskIdentity {
        self.identity
    }
    pub fn borrow_control(&self) -> crate::PreparationControlLoan<'_> {
        crate::PreparationControlLoan::from_view(self)
    }

    pub(crate) fn control(
        &self,
    ) -> Option<Arc<dyn novarocks_execution::runtime::task_control::TaskExecutionPort>> {
        self.owner.upgrade()
    }
}

/// One operation's short lease on the exact accepted Task. Immutable metadata
/// keeps only a weak observer; this loan alone pins the owner while work is in progress. It grants no account, capacity or retry right.
pub struct PreparationControlLoan<'a> {
    control: Option<novarocks_execution::runtime::task_control::TaskExecutionControl>,
    _borrow: std::marker::PhantomData<&'a crate::TaskPreparationView>,
}

#[derive(Debug)]
pub(crate) struct PreparationOwnerUnavailable;
impl std::fmt::Display for PreparationOwnerUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("preparation requires a live, unfinished Task owner")
    }
}
impl std::error::Error for PreparationOwnerUnavailable {}
impl novarocks_execution_types::failure::FailureProjection for PreparationOwnerUnavailable {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Invariant,
            crate::failure_reason::WorkerFailureReason::PreparationOwnerUnavailable.reason(),
        )
    }
}
impl<'a> PreparationControlLoan<'a> {
    pub(crate) fn from_view(view: &'a crate::TaskPreparationView) -> Self {
        let control = view.control().and_then(|owner| {
            novarocks_execution::runtime::task_control::TaskExecutionControl::from_owner(
                view.identity,
                owner,
                novarocks_execution_types::TaskFailurePhase::Preparation,
            )
            .ok()
        });
        Self {
            control,
            _borrow: std::marker::PhantomData,
        }
    }
    pub fn checkpoint(&self) -> novarocks_execution::runtime::task::ExecutionResult<()> {
        let Some(control) = &self.control else {
            return Err(
                novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                    PreparationOwnerUnavailable,
                ),
            );
        };
        if control.is_stopped() {
            // A successful conclusion is not permission to start new work.
            return Err(control.error().unwrap_or_else(|| {
                novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                    PreparationOwnerUnavailable,
                )
            }));
        }
        Ok(())
    }
}

/// A port refusal retaining its actual local domain source. The legacy
/// category/detail are this operation's response projection, never a Task
/// conclusion and never an authority that can reclassify the domain facts.
/// The pure NodeExecution core accepts Task proposals with explicit scope and phase.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostRejection {
    response_category: TaskFailureCategory,
    detail: SafeDetail,
    fact: novarocks_execution_types::failure::FailureFact,
    source: novarocks_execution::runtime::task::ExecutionFailure,
    closed_queue: bool,
}
impl HostRejection {
    pub fn from_domain<E>(category: TaskFailureCategory, source: E) -> Self
    where
        E: std::error::Error
            + novarocks_execution_types::failure::FailureProjection
            + Send
            + Sync
            + 'static,
    {
        Self::from_failure(
            category,
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(source),
        )
    }
    pub fn from_failure(
        category: TaskFailureCategory,
        source: novarocks_execution::runtime::task::ExecutionFailure,
    ) -> Self {
        let fact = source.failure_fact();
        let detail = source.safe_detail_for_fact(fact);
        Self {
            response_category: category,
            detail,
            fact,
            source,
            closed_queue: false,
        }
    }
    /// The boundary supplies context made only from known-safe typed facts.
    /// The source's class/reason and local error chain remain unchanged.
    pub fn from_domain_with_detail<E>(
        category: TaskFailureCategory,
        source: E,
        detail: SafeDetail,
    ) -> Self
    where
        E: std::error::Error
            + novarocks_execution_types::failure::FailureProjection
            + Send
            + Sync
            + 'static,
    {
        let source = novarocks_execution::runtime::task::ExecutionFailure::from_domain(source);
        let fact = source.failure_fact();
        Self {
            response_category: category,
            detail,
            fact,
            source,
            closed_queue: false,
        }
    }
    pub fn from_closed_queue<E>(category: TaskFailureCategory, source: E) -> Self
    where
        E: std::error::Error
            + novarocks_execution_types::failure::FailureProjection
            + Send
            + Sync
            + 'static,
    {
        Self {
            closed_queue: true,
            ..Self::from_domain(category, source)
        }
    }
    pub const fn is_closed_queue(&self) -> bool {
        self.closed_queue
    }
    pub const fn category(&self) -> TaskFailureCategory {
        self.response_category
    }
    pub const fn detail(&self) -> &SafeDetail {
        &self.detail
    }
    /// Freeze this port's neutral facts before source transfer or foreign cleanup.
    pub fn operation_failure(
        &self,
    ) -> novarocks_execution_types::operation::OperationDomainFailure {
        novarocks_execution_types::operation::OperationDomainFailure::new(
            self.fact,
            self.detail.clone(),
        )
    }
    /// Transfer the original execution carrier without rebuilding it from the
    /// response projection or retaining it in a neutral tombstone.
    pub fn into_failure(self) -> novarocks_execution::runtime::task::ExecutionFailure {
        self.source
    }
}
impl fmt::Display for HostRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.response_category, self.detail)
    }
}
impl std::error::Error for HostRejection {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_execution_types::failure::FailureProjection for HostRejection {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        self.fact
    }
}

impl From<novarocks_worker::PreparedInstallationFailure> for HostRejection {
    fn from(source: novarocks_worker::PreparedInstallationFailure) -> Self {
        let detail = SafeDetail::truncating_display(&source);
        Self::from_domain_with_detail(TaskFailureCategory::Protocol, source, detail)
    }
}
impl From<HostRejection> for novarocks_worker::NodeRejection {
    fn from(error: HostRejection) -> Self {
        Self::new(error.category(), error.operation_failure())
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct ClosedQueueFixture(String);
    impl fmt::Display for ClosedQueueFixture {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.0)
        }
    }
    impl std::error::Error for ClosedQueueFixture {}
    impl novarocks_execution_types::failure::FailureProjection for ClosedQueueFixture {
        fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
            use novarocks_execution_types::failure::*;
            FailureFact::stop_observation(FailureReason::new(
                domain::WORKER,
                std::num::NonZeroU16::new(65000).unwrap(),
            ))
        }
    }

    #[test]
    fn a_port_rejection_stays_bounded_and_preserves_the_closed_queue_fact() {
        let rejection = HostRejection::from_closed_queue(
            TaskFailureCategory::Protocol,
            ClosedQueueFixture("x".repeat(8 * 1024)),
        );

        assert_eq!(rejection.category(), TaskFailureCategory::Protocol);
        assert!(rejection.is_closed_queue());
        assert!(rejection.detail().as_str().len() < 8 * 1024);
    }
}

#[cfg(test)]
mod operation_failure_snapshot_tests {
    use super::*;
    use novarocks_execution_types::failure::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    #[derive(Debug)]
    struct ActualDomain {
        fact: FailureFact,
        drops: Arc<AtomicUsize>,
    }
    impl std::fmt::Display for ActualDomain {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("private connector material")
        }
    }
    impl std::error::Error for ActualDomain {}
    impl FailureProjection for ActualDomain {
        fn failure_fact(&self) -> FailureFact {
            self.fact
        }
    }
    impl Drop for ActualDomain {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
        }
    }
    #[derive(Debug)]
    struct CountedProjectionDomain {
        first: FailureFact,
        later: FailureFact,
        projections: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }
    impl std::fmt::Display for CountedProjectionDomain {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("private counted connector material")
        }
    }
    impl std::error::Error for CountedProjectionDomain {}
    impl FailureProjection for CountedProjectionDomain {
        fn failure_fact(&self) -> FailureFact {
            if self.projections.fetch_add(1, Ordering::AcqRel) == 0 {
                self.first
            } else {
                // Deliberately reveal a forbidden second call instead of
                // allowing a stable mock to hide re-projection in replay.
                self.later
            }
        }
    }
    impl Drop for CountedProjectionDomain {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
        }
    }
    #[test]
    fn frozen_operation_snapshot_never_reprojects_the_original_source() {
        use novarocks_execution::runtime::task::{ExecutionFailure, PipelineOperation};
        let nz = |n| std::num::NonZeroU16::new(n).unwrap();
        let first = FailureFact::new(
            FailureClass::Representation,
            FailureReason::new(nz(65534), nz(65001)),
        )
        .with_row_position(FailureRowPosition {
            selected_ordinal: 0,
            batch_row: 19,
        });
        let later = FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(nz(65534), nz(65002)),
        );
        for explicit_detail in [false, true] {
            let projections = Arc::new(AtomicUsize::new(0));
            let drops = Arc::new(AtomicUsize::new(0));
            let cause = CountedProjectionDomain {
                first,
                later,
                projections: Arc::clone(&projections),
                drops: Arc::clone(&drops),
            };
            let rejection = if explicit_detail {
                HostRejection::from_domain_with_detail(
                    TaskFailureCategory::Protocol,
                    cause,
                    SafeDetail::new("producer checked node execution").unwrap(),
                )
            } else {
                HostRejection::from_failure(
                    TaskFailureCategory::Protocol,
                    ExecutionFailure::from_domain(cause).at_operator(7, PipelineOperation::Push),
                )
            };
            assert_eq!(
                projections.load(Ordering::Acquire),
                1,
                "both actual constructors freeze exactly one fact"
            );
            let expected_detail = if explicit_detail {
                "producer checked node execution"
            } else {
                "Representation failure (reason 65534:65001) at operator 7 during Push at batch row 19 (selected ordinal 0)"
            };
            assert_eq!(rejection.detail().as_str(), expected_detail);
            let original = rejection.source.clone();
            let alias = rejection.clone();
            let snapshot = rejection.operation_failure();
            assert_eq!(snapshot.fact(), first);
            assert_eq!(snapshot.detail().as_str(), expected_detail);
            assert_eq!(alias.operation_failure(), snapshot);
            assert_eq!(rejection.operation_failure(), snapshot);
            assert_eq!(rejection.failure_fact(), first);
            assert_eq!(
                projections.load(Ordering::Acquire),
                1,
                "all snapshots use the already frozen fact"
            );
            drop(alias);
            let carried = rejection.into_failure();
            assert!(std::ptr::eq(carried.cause(), original.cause()));
            drop(carried);
            drop(original);
            assert_eq!(
                drops.load(Ordering::Acquire),
                1,
                "the actual domain source exits once"
            );
            assert_eq!(projections.load(Ordering::Acquire), 1);
            assert_eq!(snapshot.fact(), first);
        }
    }

    #[test]
    fn frozen_port_failure_keeps_original_facts_without_retaining_domain_state() {
        let drops = Arc::new(AtomicUsize::new(0));
        let nz = |n| std::num::NonZeroU16::new(n).unwrap();
        let fact = FailureFact::new(
            FailureClass::Representation,
            FailureReason::new(nz(65534), nz(65535)),
        )
        .with_row_position(FailureRowPosition {
            selected_ordinal: 0,
            batch_row: 19,
        })
        .with_resource(ResourceFacts {
            request_scope: Some(ResourceScope::Request),
            constraint_scope: Some(ResourceScope::Task),
            dimension: ResourceDimension::Bytes,
            requested: Some(0),
            required_growth: None,
            limit: Some(u64::MAX),
            live: None,
            committed: Some(0),
        })
        .with_representation(RepresentationFacts {
            boundary: RepresentationBoundary::SingleOutput,
            layout: RepresentationLayout {
                domain: nz(65535),
                code: nz(1),
            },
            required: Some(0),
            extent_limit: None,
            representable_prefix: Some(0),
        });
        let source =
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(ActualDomain {
                fact,
                drops: drops.clone(),
            });
        let original = source.clone();
        let rejection = HostRejection::from_failure(TaskFailureCategory::Protocol, source);
        let frozen = rejection.operation_failure();
        assert_eq!(frozen.fact(), fact);
        assert!(
            !frozen
                .detail()
                .as_str()
                .contains("private connector material")
        );
        let carried = rejection.into_failure();
        assert!(std::ptr::eq(carried.cause(), original.cause()));
        drop(carried);
        drop(original);
        assert_eq!(drops.load(Ordering::Acquire), 1);
        assert_eq!(
            frozen.fact(),
            fact,
            "neutral operation failure owns no source or Task control"
        );
    }
}

#[test]
fn catalog_failure_retains_the_original_materialization() {
    use novarocks_connector_api::connector::ConnectorMaterializationError;
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_execution_types::failure::FailureClass;
    use novarocks_worker::CatalogManagerError;
    use std::error::Error;
    let connector = ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "a connector-owned rejection",
    );
    let fact = connector.failure_fact();
    let error =
        CatalogManagerError::from_materialization(ConnectorMaterializationError::from(connector));
    let host = crate::HostRejection::from_domain(
        novarocks_execution_types::task_execution::status::TaskFailureCategory::ResourceExhausted,
        error,
    );
    assert_eq!(host.failure_fact(), fact);
    assert_eq!(host.failure_fact().class(), FailureClass::Resource);
    assert!(!host.detail().as_str().contains("connector-owned"));
    let failure = host.into_failure();
    let catalog = failure
        .source()
        .unwrap()
        .source()
        .unwrap()
        .downcast_ref::<CatalogManagerError>()
        .unwrap();
    assert_eq!(catalog.failure_fact(), fact);
}
