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

//! Product-owned process-local admission for materialized-view statements.

use std::sync::Arc;
use std::task::{Context, Poll};

use crate::activity::{MvActivityAdmissionError, MvActivityGate, MvActivityPermit};
use crate::ports::{
    MvCreateCatalogRegistrationPort, MvCreateProviderPort, MvProviderFailure,
    MvRefreshExecutionPort,
};
use crate::process_runtime::ProcessRuntime;
use crate::product::{
    MvCommand, MvCreateCommand, MvOperationContext, MvProductError, MvProductErrorKind,
    MvProductResult, MvRefreshAttemptIdentity, MvStagedTarget, MvTarget,
};
use crate::publication::MvRefreshPublicationFinalizationFacts;
use crate::readiness::{MvDropReadiness, MvKeyedReadinessService};

mod create_progress;
mod drop_progress;
pub use create_progress::MvCreateTransition;
pub use drop_progress::MvDropTransition;

/// Process-local owner of foreground MV activity and publication state.
pub struct MvKeyedProductService {
    operations: Arc<MvProductOperations>,
}

/// The same business state is retained by the original statement Actions.
pub struct MvProductOperations {
    activity_gate: MvActivityGate,
    readiness: Option<MvKeyedReadinessService>,
}

/// One product refresh transition stored in the original Action's step slot.
/// Dropping a borrowed polling future does not drop this state or its port.
/// On a foreign unwind the original Source retains it;
/// the query application's existing health/loan kernel owns the raw panic.
pub struct MvRefreshTransition {
    target: MvTarget,
    attempt: MvRefreshAttemptIdentity,
    phase: RefreshPhase,
    result: Option<Result<MvProductResult, MvProductError>>,
}

#[derive(Clone, Copy)]
enum RefreshPhase {
    Executing,
    Projecting,
    Finished,
    Poisoned,
}

impl MvRefreshTransition {
    pub fn new(target: MvTarget, attempt: MvRefreshAttemptIdentity) -> Self {
        Self {
            target,
            attempt,
            phase: RefreshPhase::Executing,
            result: None,
        }
    }

    pub fn result(&self) -> Option<&Result<MvProductResult, MvProductError>> {
        self.result.as_ref()
    }

    fn finish(&mut self, result: Result<MvProductResult, MvProductError>) {
        self.result = Some(result);
        self.phase = RefreshPhase::Finished;
    }
}

impl Default for MvKeyedProductService {
    fn default() -> Self {
        Self::new()
    }
}

impl MvKeyedProductService {
    pub fn new() -> Self {
        Self {
            operations: Arc::new(MvProductOperations::new()),
        }
    }

    /// Retain the same original gate and publication state.
    pub fn original_operations(&self) -> Arc<MvProductOperations> {
        Arc::clone(&self.operations)
    }
}

impl std::ops::Deref for MvKeyedProductService {
    type Target = MvProductOperations;

    fn deref(&self) -> &Self::Target {
        self.operations.as_ref()
    }
}

impl MvProductOperations {
    fn new() -> Self {
        Self {
            activity_gate: MvActivityGate::default(),
            readiness: None,
        }
    }

    /// Reserve the one immutable identity for a product refresh publication.
    /// Query and provider adapters may derive their wire values from it but
    /// cannot mint a second identity for the same product transition.
    pub fn reserve_refresh_attempt(&self) -> MvRefreshAttemptIdentity {
        MvRefreshAttemptIdentity::reserve()
    }

    /// Execute and finalize one product-owned refresh transition. The outer
    /// port is consumed once, so it cannot retain a parallel lifecycle or
    /// replay a publication after the product has classified its outcome.
    pub fn execute_refresh<'a>(
        &self,
        target: &MvTarget,
        attempt: &MvRefreshAttemptIdentity,
        execution: Box<dyn MvRefreshExecutionPort + 'a>,
    ) -> Result<MvProductResult, MvProductError> {
        let known_committed = execution
            .execute_refresh(target, attempt)
            .map_err(MvProviderFailure::into_product_error)?;
        validate_published_refresh(target, attempt, known_committed.finalization_facts())?;
        known_committed
            .project_known_committed(target)
            .map_err(known_committed_finalize_failure)?;
        Ok(MvProductResult::Acknowledged)
    }

    /// Advance the original refresh capability without consuming its owner.
    /// Target and attempt are frozen in the stable transition before any poll.
    /// Foreign polls/getters run outside locks and are fenced against replay
    /// after unwind. Independent GC remains with the original residual.
    pub fn poll_refresh(
        &self,
        cx: &mut Context<'_>,
        transition: &mut MvRefreshTransition,
        execution: &mut dyn crate::ports::MvRefreshProgressPort,
    ) -> Poll<()> {
        loop {
            match transition.phase {
                RefreshPhase::Executing => {
                    transition.phase = RefreshPhase::Poisoned;
                    if execution
                        .poll_execute_refresh(cx, &transition.target, &transition.attempt)
                        .is_pending()
                    {
                        transition.phase = RefreshPhase::Executing;
                        return Poll::Pending;
                    }
                    let result = match execution.execution_outcome() {
                        Some(Ok(published)) => validate_published_refresh(
                            &transition.target,
                            &transition.attempt,
                            published,
                        ),
                        Some(Err(error)) => Err(error.clone().into_product_error()),
                        None => {
                            panic!("MV refresh execution is Ready without its original outcome")
                        }
                    };
                    if let Err(error) = result {
                        transition.finish(Err(error));
                        return Poll::Ready(());
                    }
                    transition.phase = RefreshPhase::Projecting;
                }
                RefreshPhase::Projecting => {
                    transition.phase = RefreshPhase::Poisoned;
                    if execution
                        .poll_project_known_committed(cx, &transition.target)
                        .is_pending()
                    {
                        transition.phase = RefreshPhase::Projecting;
                        return Poll::Pending;
                    }
                    let result = match execution.projection_outcome() {
                        Some(Ok(())) => Ok(MvProductResult::Acknowledged),
                        Some(Err(error)) => Err(known_committed_finalize_failure(error.clone())),
                        None => {
                            panic!("MV refresh projection is Ready without its original outcome")
                        }
                    };
                    transition.finish(result);
                    return Poll::Ready(());
                }
                RefreshPhase::Finished => return Poll::Ready(()),
                RefreshPhase::Poisoned => return Poll::Pending,
            }
        }
    }

    /// Execute the product-owned CREATE state machine. The outer adapter owns
    /// SQL lowering and provider capabilities, while this product owns the
    /// effect order and the distinction between pre-commit cleanup and a
    /// known-committed finalization failure.
    pub fn create(
        &self,
        operation: MvOperationContext,
        create: MvCreateCommand,
        provider: &dyn MvCreateProviderPort,
        catalog_registration: &dyn MvCreateCatalogRegistrationPort,
    ) -> Result<MvProductResult, MvProductError> {
        create_progress::create_immediate(self, operation, create, provider, catalog_registration)
    }

    pub fn activity_gate(&self) -> MvActivityGate {
        self.activity_gate.clone()
    }
    pub fn begin_activity(&self) -> Result<MvActivityPermit, MvActivityAdmissionError> {
        self.activity_gate.begin()
    }
}

impl MvKeyedProductService {
    pub fn begin_stopping(&self) {
        self.operations.activity_gate.begin_stopping();
    }

    #[doc(hidden)]
    pub fn has_active_activity(&self) -> bool {
        self.operations.activity_gate.has_active_activity()
    }
}

/// Settle a publish that did not report a committed target.
///
/// A staged target is discarded only when the publish proved it never became
/// visible. An unknown publication keeps its stage: aborting it could delete
/// the objects of a create that actually succeeded, and re-running it could
/// publish a second time. The original provider evidence stays with the statement.
fn settle_stage_abort(
    primary: MvProductError,
    abort: Result<(), MvProviderFailure>,
) -> MvProductError {
    match abort {
        Ok(()) => primary,
        Err(abort) => {
            let mut failure = MvProductError::new(
                primary.kind(),
                format!("{}; staged target abort failed: {abort}", primary.message()),
            )
            .with_compile_control(primary.compile_control_error());
            if let Some(cause) = primary.original_failure() {
                failure = failure.with_original_failure(cause.clone());
            }
            failure
        }
    }
}

fn known_committed_finalize_failure(failure: MvProviderFailure) -> MvProductError {
    // Publication is already committed: this remains a finalization failure,
    // even when its diagnostic originated in SQL preparation.
    let mut error = MvProductError::new(
        MvProductErrorKind::KnownCommittedFinalizeFailed,
        failure.message(),
    )
    .with_compile_control(failure.compile_control_error());
    if let Some(cause) = failure.original_failure() {
        error = error.with_original_failure(cause.clone());
    }
    error
}

fn validate_published_refresh(
    target: &MvTarget,
    attempt: &MvRefreshAttemptIdentity,
    published: &MvRefreshPublicationFinalizationFacts,
) -> Result<(), MvProductError> {
    let intent = published.intent();
    if intent.publication_id() != attempt.publication_id {
        return Err(MvProductError::new(
            MvProductErrorKind::Corruption,
            "MV known-committed refresh facts do not match the reserved publication identity",
        ));
    }
    if !intent.matches_product_target(target) {
        return Err(MvProductError::new(
            MvProductErrorKind::Corruption,
            "MV known-committed refresh facts do not match the product target",
        ));
    }
    Ok(())
}

impl MvKeyedProductService {
    pub fn with_readiness(
        repository: Arc<crate::state_store_repository::StateStoreMvRepository>,
        runtime: Arc<ProcessRuntime<MvTarget>>,
    ) -> Self {
        let mut operations = MvProductOperations::new();
        operations.readiness = Some(MvKeyedReadinessService::new(repository, runtime));
        Self {
            operations: Arc::new(operations),
        }
    }
}

impl MvProductOperations {
    pub fn keyed_readiness_service(&self) -> Option<crate::readiness::MvKeyedReadinessService> {
        self.readiness.clone()
    }
}

#[cfg(test)]
mod tests;
