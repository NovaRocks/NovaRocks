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

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use super::{MvKeyedProductService, MvRefreshTransition};
use crate::activity::MvActivityAdmissionError;
use crate::persistence::definition::CreateMvDefinitionRequest;
use crate::ports::{
    MvConnectorFailure, MvConnectorFailureKind, MvCreateCatalogRegistrationPort,
    MvCreateConnectorPort, MvRefreshProgressPort,
};
use crate::product::{
    MvCommand, MvCreateCommand, MvCreatedTarget, MvOperationContext, MvProductErrorKind,
    MvProductResult, MvStagedTarget, MvTarget,
};
use crate::publication::{
    MvRefreshPublicationBase, MvRefreshPublicationFinalizationFacts, MvRefreshPublicationIntent,
    MvRefreshPublicationTechnique,
};
use bytes::Bytes;
use novarocks_connector_types::ConnectorCommittedVersion;
use novarocks_connector_types::ConnectorTableObjectId;
use novarocks_query::persisted_query_definition::{
    PersistedQueryDefinition, PersistedQueryDialect,
};
use uuid::Uuid;

#[derive(Default)]
struct CreateEffects {
    events: Mutex<Vec<&'static str>>,
    fail_stage: bool,
    fail_abort: bool,
    fail_publish: Option<MvConnectorFailureKind>,
    fail_registration: bool,
}

impl CreateEffects {
    fn record(&self, event: &'static str) {
        self.events.lock().expect("event lock").push(event);
    }

    fn events(&self) -> Vec<&'static str> {
        self.events.lock().expect("event lock").clone()
    }
}

impl MvCreateConnectorPort for CreateEffects {
    fn stage_target(
        &self,
        operation: MvOperationContext,
        command: &MvCommand,
    ) -> Result<MvStagedTarget, MvConnectorFailure> {
        self.record("stage");
        let MvCommand::Create(create) = command else {
            return Err(MvConnectorFailure::new(
                MvConnectorFailureKind::InvalidRequest,
                "CREATE adapter received a non-CREATE command",
            ));
        };
        if self.fail_stage {
            return Err(MvConnectorFailure::new(
                MvConnectorFailureKind::Unavailable,
                "stage failed",
            ));
        }
        Ok(MvStagedTarget {
            target: create.target.clone(),
            staged_operation_id: operation.operation_id,
        })
    }

    fn publish_staged_target(
        &self,
        _operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> Result<MvCreatedTarget, MvConnectorFailure> {
        self.record("publish");
        if let Some(kind) = self.fail_publish {
            return Err(MvConnectorFailure::new(kind, "publish failed"));
        }
        Ok(MvCreatedTarget {
            target: staged.target.clone(),
            object_id: ConnectorTableObjectId::try_new(Bytes::from_static(b"created-object"))
                .expect("test object ID"),
        })
    }

    fn abort_staged_target(
        &self,
        _operation: MvOperationContext,
        _staged: &MvStagedTarget,
    ) -> Result<(), MvConnectorFailure> {
        self.record("abort");
        if self.fail_abort {
            return Err(MvConnectorFailure::new(
                MvConnectorFailureKind::Unavailable,
                "abort failed",
            ));
        }
        Ok(())
    }
}

impl MvCreateCatalogRegistrationPort for CreateEffects {
    fn register_target(
        &self,
        _operation: MvOperationContext,
        _target: &MvCreatedTarget,
    ) -> Result<(), MvConnectorFailure> {
        self.record("register");
        if self.fail_registration {
            return Err(MvConnectorFailure::new(
                MvConnectorFailureKind::Unavailable,
                "registration failed",
            ));
        }
        Ok(())
    }
}

struct RefreshExecutionEffects {
    published: MvRefreshPublicationFinalizationFacts,
    execution: Option<Result<(), MvConnectorFailure>>,
    execute_released: bool,
    execution_started: bool,
    execution_starts: usize,
    execution_polls: usize,
    drops: Arc<AtomicUsize>,
    observed: Option<(MvTarget, crate::product::MvRefreshAttemptIdentity)>,
    execution_panic: Option<Arc<str>>,
}

impl RefreshExecutionEffects {
    fn new(published: MvRefreshPublicationFinalizationFacts) -> Self {
        Self {
            published,
            execution: None,
            execute_released: true,
            execution_started: false,
            execution_starts: 0,
            execution_polls: 0,
            drops: Arc::new(AtomicUsize::new(0)),
            observed: None,
            execution_panic: None,
        }
    }
}

impl Drop for RefreshExecutionEffects {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

impl MvRefreshProgressPort for RefreshExecutionEffects {
    fn poll_execute_refresh(
        &mut self,
        _cx: &mut Context<'_>,
        target: &MvTarget,
        attempt: &crate::product::MvRefreshAttemptIdentity,
    ) -> Poll<()> {
        self.execution_polls += 1;
        if !self.execution_started {
            self.execution_started = true;
            self.execution_starts += 1;
            self.observed = Some((target.clone(), attempt.clone()));
        }
        assert_eq!(
            self.observed.as_ref(),
            Some(&(target.clone(), attempt.clone()))
        );
        if !self.execute_released {
            return Poll::Pending;
        }
        if self.execution.is_none() {
            self.execution = Some(Ok(()));
        }
        if let Some(cause) = &self.execution_panic {
            std::panic::panic_any(Arc::clone(cause));
        }
        Poll::Ready(())
    }

    fn execution_outcome(
        &self,
    ) -> Option<Result<&MvRefreshPublicationFinalizationFacts, &MvConnectorFailure>> {
        self.execution.as_ref().map(|result| match result {
            Ok(()) => Ok(&self.published),
            Err(error) => Err(error),
        })
    }
}

fn finish_refresh(
    service: &MvKeyedProductService,
    target: MvTarget,
    attempt: crate::product::MvRefreshAttemptIdentity,
    execution: &mut dyn MvRefreshProgressPort,
) -> Result<MvProductResult, crate::product::MvProductError> {
    let mut transition = MvRefreshTransition::new(target, attempt);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(
        service
            .poll_refresh(&mut cx, &mut transition, execution)
            .is_ready()
    );
    transition.result().expect("stable refresh result").clone()
}

fn finalization_facts(
    target: &MvTarget,
    attempt: &crate::product::MvRefreshAttemptIdentity,
) -> MvRefreshPublicationFinalizationFacts {
    let target_object_id = ConnectorTableObjectId::try_new(Bytes::from_static(b"mv-target-object"))
        .expect("target object ID");
    let intent = MvRefreshPublicationIntent::try_new(
        attempt.publication_id,
        target_object_id.clone(),
        Some(7),
        crate::test_admission::publication_admission(
            target.catalog().unwrap_or("ice"),
            target.namespace(),
            target.name(),
            attempt.publication_id,
            &target_object_id,
        ),
        MvRefreshPublicationTechnique::Full,
        vec![
            MvRefreshPublicationBase::try_new(
                0,
                "ice.db.base".to_string(),
                ConnectorTableObjectId::try_new(Bytes::from_static(b"base-object"))
                    .expect("base object ID"),
                None,
                Some(7),
            )
            .expect("base fact"),
        ],
        "definition-fingerprint".to_string(),
        target.catalog().expect("test target catalog").to_string(),
        target.namespace().to_string(),
        target.name().to_string(),
    )
    .expect("publication intent");
    MvRefreshPublicationFinalizationFacts::try_new(
        intent,
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"mv-publication-version"), Some(42))
            .expect("publication version"),
    )
    .expect("published facts")
}

fn create_command() -> MvCreateCommand {
    MvCreateCommand {
        target: MvTarget::from_parts(Some("iceberg"), "db", "mv"),
        if_not_exists: false,
        definition: CreateMvDefinitionRequest {
            query_definition: PersistedQueryDefinition::new(
                "SELECT 1",
                PersistedQueryDialect::Trino,
                "iceberg",
                "db",
            )
            .expect("valid persisted query"),
            base_table_refs: Vec::new(),
            storage_engine: "iceberg".to_string(),
            target_catalog: Some("iceberg".to_string()),
            target_namespace: Some("db".to_string()),
            target_table: Some("mv".to_string()),
            created_at_ms: 1,
        },
        dependencies: Vec::new(),
    }
}

fn operation() -> MvOperationContext {
    MvOperationContext {
        operation_id: Uuid::nil(),
    }
}

#[test]
fn create_runs_product_effects_in_required_order() {
    let service = MvKeyedProductService::default();
    let effects = CreateEffects::default();

    let result = service
        .create(operation(), create_command(), &effects, &effects)
        .expect("create succeeds");

    assert!(matches!(result, MvProductResult::Created(_)));
    // One atomic point: the target and its documents become visible
    // together. No visible empty table, no post-create descriptor sync.
    assert_eq!(effects.events(), ["stage", "publish", "register"]);
}

#[tokio::test]
async fn known_committed_refresh_accepts_the_reserved_publication() {
    let service = MvKeyedProductService::default();
    let target = MvTarget::from_parts(Some("iceberg"), "db", "mv");
    let attempt = service.reserve_refresh_attempt();
    let published = finalization_facts(&target, &attempt);

    let mut execution = RefreshExecutionEffects::new(published);
    let result =
        finish_refresh(&service, target, attempt, &mut execution).expect("publication validated");

    assert!(matches!(result, MvProductResult::Acknowledged));
    assert_eq!(execution.execution_starts, 1);
}

#[tokio::test]
async fn known_committed_refresh_rejects_a_different_publication_before_acknowledgment() {
    let service = MvKeyedProductService::default();
    let target = MvTarget::from_parts(Some("iceberg"), "db", "mv");
    let attempt = service.reserve_refresh_attempt();
    let other_attempt = service.reserve_refresh_attempt();
    let published = finalization_facts(&target, &other_attempt);

    let mut execution = RefreshExecutionEffects::new(published);
    let error = finish_refresh(&service, target, attempt, &mut execution)
        .expect_err("different publication identity must be rejected");

    assert_eq!(error.kind(), MvProductErrorKind::Corruption);
    assert_eq!(execution.execution_starts, 1);
    use novarocks_failure_types::{
        FailureClass, FailureProjection, FailureReason, SharedFailureCause, domain,
    };
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Data);
    assert_eq!(
        fact.reason(),
        FailureReason::new(domain::METADATA, crate::product::failure_reason::CORRUPTION)
    );
    let cause = SharedFailureCause::new(error);
    assert_eq!(cause.failure_fact(), fact);
    assert_eq!(
        cause
            .downcast_ref::<crate::product::MvProductError>()
            .unwrap()
            .kind(),
        MvProductErrorKind::Corruption
    );
    assert_eq!(execution.execution_starts, 1);
}

#[test]
fn a_failed_stage_leaves_nothing_to_compensate() {
    let service = MvKeyedProductService::default();
    let effects = CreateEffects {
        fail_stage: true,
        ..Default::default()
    };

    let error = service
        .create(operation(), create_command(), &effects, &effects)
        .expect_err("stage failure ends the statement");

    assert_eq!(error.kind(), MvProductErrorKind::Unavailable);
    assert_eq!(effects.events(), ["stage"], "nothing to abort or drop");
}

#[test]
fn a_proven_unpublished_stage_is_discarded() {
    let service = MvKeyedProductService::default();
    let effects = CreateEffects {
        fail_publish: Some(MvConnectorFailureKind::KnownUncommitted),
        ..Default::default()
    };

    let error = service
        .create(operation(), create_command(), &effects, &effects)
        .expect_err("publish failed");

    assert_eq!(error.kind(), MvProductErrorKind::ConnectorKnownUncommitted);
    assert_eq!(effects.events(), ["stage", "publish", "abort"]);
}

#[test]
fn an_unknown_publication_keeps_its_stage() {
    let service = MvKeyedProductService::default();
    let effects = CreateEffects {
        fail_publish: Some(MvConnectorFailureKind::CommitUnknown),
        ..Default::default()
    };

    let error = service
        .create(operation(), create_command(), &effects, &effects)
        .expect_err("publish outcome is unknown");

    assert_eq!(error.kind(), MvProductErrorKind::CommitUnknown);
    assert_eq!(
        effects.events(),
        ["stage", "publish"],
        "aborting could delete a create that actually succeeded"
    );
}

#[test]
fn a_proven_committed_publication_finalization_failure_keeps_its_stage() {
    let service = MvKeyedProductService::default();
    let effects = CreateEffects {
        fail_publish: Some(MvConnectorFailureKind::KnownCommittedFinalizeFailed),
        ..Default::default()
    };
    let error = service
        .create(operation(), create_command(), &effects, &effects)
        .unwrap_err();
    assert_eq!(
        error.kind(),
        MvProductErrorKind::KnownCommittedFinalizeFailed
    );
    assert_eq!(effects.events(), ["stage", "publish"]);
}

#[test]
fn create_marks_registration_failure_after_target_commit() {
    let service = MvKeyedProductService::default();
    let effects = CreateEffects {
        fail_registration: true,
        ..Default::default()
    };

    let error = service
        .create(operation(), create_command(), &effects, &effects)
        .expect_err("registration failed after target commit");

    assert_eq!(
        error.kind(),
        MvProductErrorKind::KnownCommittedFinalizeFailed
    );
    assert_eq!(
        effects.events(),
        ["stage", "publish", "register"],
        "a finalization failure must not undo the published create"
    );
}

#[test]
fn a_typed_admission_refusal_does_not_skip_staged_target_abort() {
    use novarocks_functions::{FunctionBindingError, FunctionOverloadId};
    use novarocks_sql::compiler::SqlCompileError;
    let SqlCompileError::Analyze(analyze) =
        SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
            FunctionOverloadId::try_new("fixture/mv/stage/missing-pure-v1").unwrap(),
        ))
    else {
        panic!("missing implementation must retain analysis identity");
    };
    let message = analyze.to_string();
    for fail_abort in [false, true] {
        let effects = CreateEffects {
            fail_abort,
            ..Default::default()
        };
        let primary = MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, &message)
            .with_analyze_error(Some(analyze.clone()));
        let staged = MvStagedTarget {
            target: create_command().target,
            staged_operation_id: operation().operation_id,
        };
        let aborted = effects.abort_staged_target(operation(), &staged);
        let failure = super::settle_stage_abort(primary.into_product_error(), aborted);
        assert_eq!(effects.events(), ["abort"]);
        assert_eq!(failure.kind(), MvProductErrorKind::InvalidRequest);
        assert_eq!(failure.compile_control_error(), None);
        if fail_abort {
            assert_eq!(failure.analyze_error(), None);
            assert_eq!(
                failure.message(),
                format!("{message}; staged target abort failed: abort failed")
            );
        } else {
            assert_eq!(failure.analyze_error(), Some(&analyze));
            assert_eq!(failure.message(), message);
        }
    }
}

#[test]
fn a_committed_finalization_failure_cannot_become_a_pure_admission_refusal() {
    use novarocks_functions::{FunctionBindingError, FunctionOverloadId};
    use novarocks_sql::compiler::SqlCompileError;
    let SqlCompileError::Analyze(analyze) =
        SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
            FunctionOverloadId::try_new("fixture/mv/finalization/missing-pure-v1").unwrap(),
        ))
    else {
        panic!("missing implementation must retain analysis identity");
    };
    let message = analyze.to_string();
    let failure = super::known_committed_finalize_failure(
        MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, &message)
            .with_analyze_error(Some(analyze)),
    );
    assert_eq!(
        failure.kind(),
        MvProductErrorKind::KnownCommittedFinalizeFailed
    );
    assert_eq!(failure.analyze_error(), None);
    assert_eq!(failure.message(), message);
}

#[tokio::test]
async fn cancelling_a_borrowed_refresh_wait_retains_the_original_execution() {
    let service = MvKeyedProductService::default();
    let target = MvTarget::from_parts(Some("iceberg"), "db", "borrowed");
    let attempt = service.reserve_refresh_attempt();
    let published = finalization_facts(&target, &attempt);
    let mut execution = RefreshExecutionEffects::new(published);
    execution.execute_released = false;
    let drops = Arc::clone(&execution.drops);
    let mut transition = MvRefreshTransition::new(target.clone(), attempt.clone());
    let mut cx = Context::from_waker(std::task::Waker::noop());
    {
        let mut borrowed = Box::pin(std::future::poll_fn(|cx| {
            service.poll_refresh(cx, &mut transition, &mut execution)
        }));
        assert!(borrowed.as_mut().poll(&mut cx).is_pending());
        // Only the borrowing wait is cancelled; the original Action slots remain.
        drop(borrowed);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(transition.result().is_none());
    assert!(
        service
            .poll_refresh(&mut cx, &mut transition, &mut execution)
            .is_pending()
    );
    assert_eq!(execution.execution_starts, 1);
    assert_eq!(execution.observed.as_ref(), Some(&(target, attempt)));
    execution.execute_released = true;
    assert!(
        service
            .poll_refresh(&mut cx, &mut transition, &mut execution)
            .is_ready()
    );
    assert!(matches!(
        transition.result(),
        Some(Ok(MvProductResult::Acknowledged))
    ));
    let polls = execution.execution_polls;
    assert!(
        service
            .poll_refresh(&mut cx, &mut transition, &mut execution)
            .is_ready()
    );
    assert_eq!(execution.execution_polls, polls);
    assert_eq!(execution.execution_starts, 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(execution);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_foreign_refresh_unwind_retains_the_received_fact_and_never_repolls_or_finishes() {
    let service = MvKeyedProductService::default();
    let target = MvTarget::from_parts(Some("iceberg"), "db", "poisoned");
    let attempt = service.reserve_refresh_attempt();
    let published = finalization_facts(&target, &attempt);
    let mut execution = RefreshExecutionEffects::new(published);
    let cause: Arc<str> = Arc::from("original foreign refresh panic");
    execution.execution_panic = Some(Arc::clone(&cause));
    let drops = Arc::clone(&execution.drops);
    let mut transition = MvRefreshTransition::new(target, attempt);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let raw = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        service.poll_refresh(&mut cx, &mut transition, &mut execution)
    }))
    .expect_err("the original Source receives the foreign panic");
    let raw = raw.downcast::<Arc<str>>().expect("same raw cause type");
    assert!(Arc::ptr_eq(raw.as_ref(), &cause));
    assert!(execution.execution_outcome().unwrap().is_ok());
    assert!(transition.result().is_none());
    let polls = execution.execution_polls;
    assert!(
        service
            .poll_refresh(&mut cx, &mut transition, &mut execution)
            .is_pending()
    );
    assert_eq!(execution.execution_polls, polls);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    // This fixture owns no physical request. Explicit disposal ends the test;
    // production retains the same poisoned Action through the existing QA owner.
    drop(execution);
    drop(transition);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn active_original_operations_do_not_retain_the_service() {
    let service = Arc::new(MvKeyedProductService::default());
    let weak_service = Arc::downgrade(&service);
    let original = service.original_operations();
    let weak_operations = Arc::downgrade(&original);
    let activity = original.begin_activity().unwrap();
    service.begin_stopping();
    assert!(matches!(
        original.begin_activity(),
        Err(MvActivityAdmissionError::Stopping)
    ));
    drop(service);
    assert!(
        weak_service.upgrade().is_none(),
        "an original business source cannot retain the runtime wrapper"
    );
    assert!(weak_operations.upgrade().is_some());
    assert!(original.activity_gate().has_active_activity());
    drop(activity);
    drop(original);
    assert!(weak_operations.upgrade().is_none());
}

/// These are the original CREATE effects with a real borrowed suspension
/// before each phase. Expected events come from the existing product contract.
struct SuspendedCreate<'a> {
    effects: &'a CreateEffects,
    yielded: [bool; 4],
    panic_stage: bool,
    publish_noop: bool,
}
impl SuspendedCreate<'_> {
    fn yield_once(&mut self, index: usize, cx: &mut Context<'_>) -> bool {
        if self.yielded[index] {
            return false;
        }
        self.yielded[index] = true;
        cx.waker().wake_by_ref();
        true
    }
}
impl crate::ports::MvCreateProgressPort for SuspendedCreate<'_> {
    fn poll_stage_target(
        &mut self,
        cx: &mut Context<'_>,
        operation: MvOperationContext,
        command: &MvCommand,
    ) -> Poll<Result<MvStagedTarget, MvConnectorFailure>> {
        if self.yield_once(0, cx) {
            return Poll::Pending;
        }
        if self.panic_stage {
            self.effects.record("stage-unwind");
            panic!("original CREATE stage did not return");
        }
        Poll::Ready(self.effects.stage_target(operation, command))
    }
    fn poll_publish_staged_target(
        &mut self,
        cx: &mut Context<'_>,
        operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> Poll<Result<crate::product::MvCreatePublicationOutcome, MvConnectorFailure>> {
        if self.yield_once(1, cx) {
            return Poll::Pending;
        }
        if self.publish_noop {
            self.effects.record("publish-noop");
            Poll::Ready(Ok(crate::product::MvCreatePublicationOutcome::NoOp))
        } else {
            Poll::Ready(
                self.effects
                    .publish_staged_target(operation, staged)
                    .map(crate::product::MvCreatePublicationOutcome::Applied),
            )
        }
    }
    fn poll_abort_staged_target(
        &mut self,
        cx: &mut Context<'_>,
        operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> Poll<Result<(), MvConnectorFailure>> {
        if self.yield_once(2, cx) {
            return Poll::Pending;
        }
        Poll::Ready(self.effects.abort_staged_target(operation, staged))
    }
    fn poll_register_target(
        &mut self,
        cx: &mut Context<'_>,
        operation: MvOperationContext,
        target: &MvCreatedTarget,
    ) -> Poll<Result<(), MvConnectorFailure>> {
        if self.yield_once(3, cx) {
            return Poll::Pending;
        }
        Poll::Ready(self.effects.register_target(operation, target))
    }
}

#[test]
fn borrowed_create_wait_drop_keeps_original_product_order_and_single_execution() {
    let product = MvKeyedProductService::default();
    let effects = CreateEffects::default();
    let mut execution = SuspendedCreate {
        effects: &effects,
        yielded: [false; 4],
        panic_stage: false,
        publish_noop: false,
    };
    let mut transition = super::MvCreateTransition::new(operation(), create_command());
    let mut cx = Context::from_waker(std::task::Waker::noop());
    for expected in [vec![], vec!["stage"], vec!["stage", "publish"]] {
        let mut waiting = Box::pin(std::future::poll_fn(|cx| {
            product.poll_create(cx, &mut transition, &mut execution)
        }));
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        drop(waiting);
        assert_eq!(effects.events(), expected);
        assert!(transition.result().is_none());
    }
    assert!(
        product
            .poll_create(&mut cx, &mut transition, &mut execution)
            .is_ready()
    );
    assert!(matches!(
        transition.result(),
        Some(Ok(MvProductResult::Created(_)))
    ));
    let expected = vec!["stage", "publish", "register"];
    assert_eq!(effects.events(), expected);
    assert!(
        product
            .poll_create(&mut cx, &mut transition, &mut execution)
            .is_ready()
    );
    assert_eq!(effects.events(), expected);
}

#[test]
fn create_foreign_stage_unwind_cannot_replay_or_advance_publication() {
    let product = MvKeyedProductService::default();
    let effects = CreateEffects::default();
    let mut execution = SuspendedCreate {
        effects: &effects,
        yielded: [true; 4],
        panic_stage: true,
        publish_noop: false,
    };
    let mut transition = super::MvCreateTransition::new(operation(), create_command());
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let original = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        product.poll_create(&mut cx, &mut transition, &mut execution)
    }));
    assert!(original.is_err());
    assert!(transition.result().is_none());
    assert!(
        product
            .poll_create(&mut cx, &mut transition, &mut execution)
            .is_pending()
    );
    assert_eq!(effects.events(), vec!["stage-unwind"]);
}

#[test]
fn create_noop_preserves_the_verdict_without_registration_or_abort() {
    for if_not_exists in [false, true] {
        let product = MvKeyedProductService::default();
        let effects = CreateEffects::default();
        let mut execution = SuspendedCreate {
            effects: &effects,
            yielded: [false; 4],
            panic_stage: false,
            publish_noop: true,
        };
        let mut command = create_command();
        command.if_not_exists = if_not_exists;
        let mut transition = super::MvCreateTransition::new(operation(), command);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        while product
            .poll_create(&mut cx, &mut transition, &mut execution)
            .is_pending()
        {}
        if if_not_exists {
            assert!(matches!(
                transition.result(),
                Some(Ok(MvProductResult::Acknowledged))
            ));
        } else {
            assert!(
                matches!(transition.result(), Some(Err(error)) if error.kind() == MvProductErrorKind::Corruption)
            );
        }
        assert_eq!(effects.events(), vec!["stage", "publish-noop"]);
        assert!(
            product
                .poll_create(&mut cx, &mut transition, &mut execution)
                .is_ready()
        );
        assert_eq!(effects.events(), vec!["stage", "publish-noop"]);
    }
}

#[test]
fn original_operations_and_service_share_independent_activity() {
    let service = MvKeyedProductService::default();
    let original = service.original_operations();
    let a = service.begin_activity().unwrap();
    let b = original.begin_activity().unwrap();
    drop(a);
    assert!(service.has_active_activity());
    service.begin_stopping();
    assert!(matches!(
        original.begin_activity(),
        Err(MvActivityAdmissionError::Stopping)
    ));
    drop(b);
    assert!(!service.has_active_activity());
}
mod original_failure_tests {
    use super::super::*;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn committed_finalization_keeps_original_source_without_reclassifying_its_fact() {
        let source =
            SharedFailureCause::new(novarocks_scalar_types::CompileControlError::Cancelled);
        let fact = source.failure_fact();
        let error = known_committed_finalize_failure(
            MvConnectorFailure::new(
                crate::ports::MvConnectorFailureKind::Unavailable,
                "original refusal",
            )
            .with_original_failure(source.clone()),
        );
        assert_eq!(
            error.kind(),
            MvProductErrorKind::KnownCommittedFinalizeFailed
        );
        assert_eq!(error.original_failure(), Some(&source));
        assert_eq!(error.original_failure().unwrap().failure_fact(), fact);
        assert_eq!(error.compile_control_error(), None);
        assert_eq!(
            std::error::Error::source(&error)
                .and_then(|cause| cause.downcast_ref::<SharedFailureCause>()),
            Some(&source),
        );
    }
}
