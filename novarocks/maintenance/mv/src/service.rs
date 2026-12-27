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
use crate::ports::{MvConnectorFailure, MvCreateCatalogRegistrationPort, MvCreateConnectorPort};
use crate::product::{
    MvCommand, MvCreateCommand, MvOperationContext, MvProductError, MvProductErrorKind,
    MvProductResult, MvRefreshAttemptIdentity, MvStagedTarget, MvTarget,
};
use crate::publication::MvRefreshPublicationFinalizationFacts;

mod create_progress;
pub use create_progress::MvCreateTransition;

/// Process-local owner of foreground MV activity and publication state.
pub struct MvKeyedProductService {
    operations: Arc<MvProductOperations>,
}

/// The same business state is retained by the original statement Actions.
pub struct MvProductOperations {
    activity_gate: MvActivityGate,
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
        }
    }

    /// Reserve the one immutable identity for a product refresh publication.
    /// Query and connector adapters may derive their wire values from it but
    /// cannot mint a second identity for the same product transition.
    pub fn reserve_refresh_attempt(&self) -> MvRefreshAttemptIdentity {
        MvRefreshAttemptIdentity::reserve()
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
                transition.finish(result.map(|()| MvProductResult::Acknowledged));
                Poll::Ready(())
            }
            RefreshPhase::Finished => Poll::Ready(()),
            RefreshPhase::Poisoned => Poll::Pending,
        }
    }

    /// Execute the product-owned CREATE state machine. The outer adapter owns
    /// SQL lowering and connector capabilities, while this product owns the
    /// effect order and the distinction between pre-commit cleanup and a
    /// known-committed finalization failure.
    pub fn create(
        &self,
        operation: MvOperationContext,
        create: MvCreateCommand,
        connector: &dyn MvCreateConnectorPort,
        catalog_registration: &dyn MvCreateCatalogRegistrationPort,
    ) -> Result<MvProductResult, MvProductError> {
        create_progress::create_immediate(self, operation, create, connector, catalog_registration)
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
/// publish a second time. The original connector evidence stays with the statement.
fn settle_stage_abort(
    primary: MvProductError,
    abort: Result<(), MvConnectorFailure>,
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

fn known_committed_finalize_failure(failure: MvConnectorFailure) -> MvProductError {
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

#[cfg(test)]
mod tests;

mod adapter;
pub use adapter::{CoordinatorMvProductAdapter, MvRewritePorts};
