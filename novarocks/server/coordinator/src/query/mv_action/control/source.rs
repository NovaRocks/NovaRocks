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

//! Concrete control custody. Futures borrow the Body; receipts outlive every F.
pub(super) mod call;
#[cfg(novarocks_dev_controls)]
mod document_expiry;
mod prepare;
mod public_ddl;
mod public_drop;
use super::{CommandInput, MvControlRequest, MvWake, PublicMvDdl};
use crate::mv::domain::{application::MvAlterAction, staged_create::CurrentBindingMetadataCpu};
use crate::query_execution::internal_result_cpu::InternalResultCpu;
use call::CatalogCall;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
    ConnectorCatalogMutationSession, ConnectorControlPlanningPin, ConnectorMutationFailure,
    ConnectorRequestContext, ExternalMutationEffect, ExternalMutationFinalization,
    ExternalMutationOutcome,
};
use novarocks_connector_types::{ConnectorError, ConnectorMutationOperationId};
use novarocks_failure_types::SharedFailureCause;
use novarocks_mv::{
    ports::{MvConnectorFailure, MvConnectorFailureKind},
    product::MvTarget,
};
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::{
    api::{StatementBackendHealthFailure, StatementExternalEffectDisposition},
    cancellation::QueryCancellationView,
    session_error::QueryServiceError,
};
use novarocks_query_results::ResultWindowAlias;
pub(crate) use public_drop::{
    observed_drop_storage, public_drop_aggregate, public_name_no_longer_owns_storage,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Prepare,
    RetirePublicStorage,
    IndexRename,
    CarryCommentPublication,
}
type OriginalFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(super) struct ControlSource {
    body: Mutex<Option<Box<Body>>>,
    response: Mutex<Option<Result<(), MvConnectorFailure>>>,
    active: AtomicBool,
    physical_closed: AtomicBool,
    poisoned: AtomicBool,
    health: StatementBackendHealthFailure,
    request: MvControlRequest,
    target: MvTarget,
    operation: uuid::Uuid,
    root: StatementContext,
    window: ResultWindowAlias,
    cpu: InternalResultCpu,
    runtime: tokio::runtime::Handle,
    wake: Arc<MvWake>,
    call: CatalogCall,
    result_purge: CatalogCall,
    state_drop: CatalogCall,
    comment_carry: CatalogCall,
    business_refusal: OnceLock<novarocks_query::statement_error::StatementError>,
}
struct Body {
    input: Arc<CommandInput>,
    context: ConnectorRequestContext,
    cancel: QueryCancellationView,

    planning: Option<ConnectorControlPlanningPin>,
    public_noop: bool,
    public_drop: Option<public_drop::PublicDrop>,
    rename: Option<public_ddl::Rename>,
    comment_storage: Option<public_ddl::CommentStorageObservation>,
    public_view: Option<novarocks_connector_types::ConnectorCurrentView>,
    exact_management_target: Option<novarocks_mv::management::ManagedMvTarget>,
    operation: Option<ConnectorCatalogMutationOperation>,
    finalization_failure: Option<MvConnectorFailure>,
    #[cfg(novarocks_dev_controls)]
    document_expiry_claim: Option<crate::mv::test_controls::DocumentExpiryClaim>,
}
struct BodyLoan<'a> {
    source: &'a ControlSource,
    body: Option<Box<Body>>,
}
impl std::ops::Deref for BodyLoan<'_> {
    type Target = Body;
    fn deref(&self) -> &Body {
        self.body.as_ref().unwrap()
    }
}
impl std::ops::DerefMut for BodyLoan<'_> {
    fn deref_mut(&mut self) -> &mut Body {
        self.body.as_mut().unwrap()
    }
}
impl Drop for BodyLoan<'_> {
    fn drop(&mut self) {
        let body = self.body.take().unwrap();
        let mut slot = self.source.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(slot.is_none(), "same original control Body receiver");
        *slot = Some(body);
    }
}
struct Foreign<'a> {
    source: &'a ControlSource,
    normal: bool,
}
impl Drop for Foreign<'_> {
    fn drop(&mut self) {
        if !self.normal {
            self.source.poisoned.store(true, Ordering::Release)
        }
    }
}
#[derive(Debug)]
struct ExitUnproven;
impl std::fmt::Display for ExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MV control original did not exit normally")
    }
}
impl std::error::Error for ExitUnproven {}

/// Checked obligation to observe one original control phase through completion.
/// Polling to Ready clears the original active state. Dropping an unfinished
/// obligation poisons the same source and does not prove that phase exited.
pub(super) struct PhaseObligation {
    source: Arc<ControlSource>,
    future: Option<OriginalFuture>,
    ready: bool,
}
impl PhaseObligation {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.ready {
            return Poll::Ready(());
        }
        if self.source.poisoned.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        let mut foreign = Foreign {
            source: &self.source,
            normal: false,
        };
        match self.future.as_mut().unwrap().as_mut().poll(cx) {
            Poll::Pending => {
                foreign.normal = true;
                Poll::Pending
            }
            Poll::Ready(()) => {
                // run stored response and restored Body before its Future Drop.
                drop(self.future.take());
                self.ready = true;
                self.source.active.store(false, Ordering::Release);
                foreign.normal = true;
                Poll::Ready(())
            }
        }
    }
}
impl Drop for PhaseObligation {
    fn drop(&mut self) {
        if !self.ready {
            self.source.poisoned.store(true, Ordering::Release)
        }
    }
}
impl ControlSource {
    pub(super) fn new(
        input: Arc<CommandInput>,
        request: MvControlRequest,
        context: ConnectorRequestContext,
        root: StatementContext,
        window: ResultWindowAlias,
        cancel: QueryCancellationView,
        wake: Arc<MvWake>,
    ) -> Result<Arc<Self>, QueryServiceError> {
        let cpu = input
            .services
            .blocking
            .connector_creator_cpu()
            .map_err(super::super::original_error)?;
        let runtime = input.services.blocking.runtime().clone();
        let target = crate::mv::activity::canonical_mv_target(request.target());
        Ok(Arc::new(Self {
            body: Mutex::new(Some(Box::new(Body {
                input,
                context,
                cancel,

                planning: None,
                public_noop: false,
                public_drop: None,
                rename: None,
                comment_storage: None,
                public_view: None,
                exact_management_target: None,
                operation: None,
                finalization_failure: None,
                #[cfg(novarocks_dev_controls)]
                document_expiry_claim: None,
            }))),
            response: Mutex::new(None),
            active: AtomicBool::new(false),
            physical_closed: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            health: StatementBackendHealthFailure::actual_exit_unproven(
                "MV control original exit is unproven",
                Arc::new(ExitUnproven),
            ),
            request,
            target,
            operation: uuid::Uuid::now_v7(),
            root,
            window,
            cpu,
            runtime,
            wake,
            call: CatalogCall::new(),
            result_purge: CatalogCall::new(),
            state_drop: CatalogCall::new(),
            comment_carry: CatalogCall::new(),
            business_refusal: OnceLock::new(),
        }))
    }
    fn loan(&self) -> BodyLoan<'_> {
        let body = self
            .body
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("one control Body borrower");
        BodyLoan {
            source: self,
            body: Some(body),
        }
    }
    pub(super) fn receive_business_refusal(
        &self,
        error: novarocks_query::statement_error::StatementError,
    ) {
        let _ = self.business_refusal.set(error);
    }
    fn check_business_refusal(&self) -> Result<(), MvConnectorFailure> {
        match self.business_refusal.get() {
            Some(error) => Err(shared(SharedFailureCause::new(error.clone()))),
            None => self
                .root
                .check()
                .map_err(|error| shared(SharedFailureCause::new(error))),
        }
    }
    pub(super) fn phase(self: &Arc<Self>, phase: Phase) -> PhaseObligation {
        assert!(
            !self.active.swap(true, Ordering::AcqRel),
            "one control original phase"
        );
        assert!(
            self.response
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none(),
            "receive prior control response"
        );
        let source = self.clone();
        let future = Box::pin(async move {
            let mut operation = Box::pin(source.run(phase));
            let result = operation.as_mut().await;
            *source.response.lock().unwrap_or_else(|p| p.into_inner()) = Some(result);
            drop(operation);
        });
        PhaseObligation {
            source: self.clone(),
            future: Some(future),
            ready: false,
        }
    }
    pub(super) fn take_response(&self) -> Result<(), MvConnectorFailure> {
        self.response
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("original phase response")
    }
    async fn run(&self, phase: Phase) -> Result<(), MvConnectorFailure> {
        let mut body = self.loan();
        match phase {
            Phase::Prepare => self.prepare(&mut body).await,
            Phase::IndexRename => {
                self.index_rename(&body).await;
                Ok(())
            }
            Phase::RetirePublicStorage => {
                self.retire_public_drop_storage(&body).await;
                Ok(())
            }
            Phase::CarryCommentPublication => self.carry_comment_publication(&mut body).await,
        }
    }

    fn start_publication(&self) -> Result<(), MvConnectorFailure> {
        if self.call.started() {
            return Ok(());
        }
        self.check_business_refusal()?;
        let mut foreign = Foreign {
            source: self,
            normal: false,
        };
        let result = (|| {
            let mut body = self.loan();
            #[cfg(novarocks_dev_controls)]
            if let Some(claim) = &body.document_expiry_claim {
                use novarocks_connector_api::connector::ConnectorOperationControl;
                body.context
                    .original_operation_control()
                    .check_active()
                    .map_err(connector)?;
                claim.ensure_active(&body.context).map_err(invalid)?;
            }
            let lease = body
                .planning
                .as_ref()
                .unwrap()
                .derive_mutation_lease()
                .map_err(connector)?;
            let operation = body
                .operation
                .take()
                .ok_or_else(|| invalid("MV control mutation was not prepared"))?;
            self.call.start(
                lease,
                ConnectorMutationOperationId::from_bytes(*self.operation.as_bytes()),
                operation,
                body.context.clone(),
            );
            Ok(())
        })();
        foreign.normal = true;
        result
    }
    pub(super) fn poll_progress(&self, cx: &mut Context<'_>) {
        self.call.poll_progress(cx);
        self.result_purge.poll_progress(cx);
        self.state_drop.poll_progress(cx);
        self.comment_carry.poll_progress(cx);
    }
    pub(super) fn applied(&self) -> bool {
        effect(&self.call.receiving) == Some(StatementExternalEffectDisposition::KnownCommitted)
    }
    pub(super) fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        StatementExternalEffectDisposition::combine(
            effect(&self.call.receiving),
            StatementExternalEffectDisposition::combine(
                effect(&self.result_purge.receiving),
                effect(&self.state_drop.receiving),
            ),
        )
    }
    pub(super) fn poll_publication(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), MvConnectorFailure>> {
        if let Err(error) = self.start_publication() {
            return Poll::Ready(Err(error));
        }
        self.poll_progress(cx);
        let (needed, validation, raw, connector_call_started) = {
            let o = self.call.receiving.observation();
            (
                o.needed_committed().cloned(),
                o.needed_validation().cloned(),
                o.validated_outcome()
                    .map(|r| r.cloned().map_err(Clone::clone)),
                o.connector_call_started(),
            )
        };
        if let Some(Err(error)) = validation {
            return Poll::Ready(Err(connector(error)));
        }
        if let Some(needed) = needed {
            if let ExternalMutationFinalization::Failed(error) = needed.finalization() {
                let mut body = self.loan();
                if body.finalization_failure.is_none() {
                    body.finalization_failure =
                        Some(finalization_failure(needed.effect(), error.clone()))
                }
            }
            // DROP still retires its public name after actual Applied,
            // even when Connector necessary finalization reports failure.
            return Poll::Ready(Ok(()));
        }
        match raw {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect,
                finalization,
                ..
            })) => {
                if let ExternalMutationFinalization::Failed(error) = finalization {
                    self.loan().finalization_failure = Some(finalization_failure(effect, error));
                }
                Poll::Ready(Ok(()))
            }
            Some(Ok(ExternalMutationOutcome::KnownUncommitted {
                failure,
                cleanup: _cleanup,
            })) => {
                #[cfg(novarocks_dev_controls)]
                if matches!(self.request, MvControlRequest::DocumentExpiry { .. }) {
                    return Poll::Ready(Err(document_expiry::uncommitted(failure, &_cleanup)));
                }
                Poll::Ready(Err(rekind(
                    mutation(failure),
                    MvConnectorFailureKind::KnownUncommitted,
                )))
            }
            Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, .. })) => Poll::Ready(Err(
                rekind(mutation(failure), MvConnectorFailureKind::CommitUnknown),
            )),
            Some(Err(error)) => Poll::Ready(Err(rekind(
                connector(error),
                if connector_call_started {
                    MvConnectorFailureKind::CommitUnknown
                } else {
                    MvConnectorFailureKind::KnownUncommitted
                },
            ))),
            None => {
                let error = self
                    .call
                    .state
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .result
                    .as_ref()
                    .and_then(|r| r.as_ref().err())
                    .cloned();
                error.map_or(Poll::Pending, |error| {
                    Poll::Ready(Err(rekind(
                        connector(error),
                        if connector_call_started {
                            MvConnectorFailureKind::CommitUnknown
                        } else {
                            MvConnectorFailureKind::KnownUncommitted
                        },
                    )))
                })
            }
        }
    }
    pub(super) fn finalization_failure(&self) -> Option<MvConnectorFailure> {
        self.loan().finalization_failure.clone()
    }
    pub(super) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        if self.poisoned.load(Ordering::Acquire)
            || [
                &self.call,
                &self.result_purge,
                &self.state_drop,
                &self.comment_carry,
            ]
            .into_iter()
            .any(|call| {
                call.state.lock().unwrap_or_else(|p| p.into_inner()).busy
                    || call.receiving.foreign_exit_unproven()
            })
        {
            return Some(self.health.clone());
        }
        None
    }
    pub(super) fn physical_exit_observed(&self) -> bool {
        self.physical_closed.load(Ordering::Acquire)
    }
    pub(super) fn poll_closed(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.poll_progress(cx);
        if let Some(error) = self.local_health_failure() {
            return Poll::Ready(Err(error));
        }
        if self.active.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        let calls = [&self.call, &self.result_purge, &self.state_drop];
        for call in calls
            .into_iter()
            .chain(std::iter::once(&self.comment_carry))
            .filter(|call| call.started())
        {
            if !call.state.lock().unwrap_or_else(|p| p.into_inner()).exited {
                return Poll::Pending;
            }
            let observation = call.receiving.observation();
            if observation.connector_call_started() && !observation.connector_call_exited() {
                return Poll::Pending;
            }
        }
        // All physical children have exited. Logical inventory still needs
        // this Source/lease and is observed separately below.
        self.physical_closed.store(true, Ordering::Release);
        for call in calls.into_iter().filter(|call| call.started()) {
            let o = call.receiving.observation();
            if o.connector_call_started()
                && !matches!(
                    o.validated_outcome(),
                    Some(Ok(ExternalMutationOutcome::KnownCommitted {
                        cleanup: ExternalMutationFinalization::Complete,
                        ..
                    } | ExternalMutationOutcome::KnownUncommitted {
                        cleanup: ExternalMutationFinalization::Complete,
                        ..
                    }))
                )
            {
                return Poll::Pending;
            }
        }

        Poll::Ready(Ok(()))
    }
}
fn effect(
    receiving: &ConnectorCatalogMutationReceiving,
) -> Option<StatementExternalEffectDisposition> {
    let o = receiving.observation();
    observation_effect(&o)
}
fn observation_effect(
    o: &novarocks_connector_api::connector::ConnectorCatalogMutationObservation<'_>,
) -> Option<StatementExternalEffectDisposition> {
    use StatementExternalEffectDisposition as E;
    if o.applied_receipt().is_some() {
        return Some(E::KnownCommitted);
    }
    if let Some(needed) = o.needed_committed() {
        return match needed.effect() {
            ExternalMutationEffect::Applied => Some(E::KnownCommitted),
            ExternalMutationEffect::NoOp => None,
        };
    }
    match o.validated_outcome() {
        Some(Ok(ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::NoOp,
            ..
        })) => None,
        Some(Ok(ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            ..
        })) => Some(E::KnownCommitted),
        Some(Ok(ExternalMutationOutcome::KnownUncommitted { .. })) => Some(E::KnownUncommitted),
        Some(Ok(ExternalMutationOutcome::CommitUnknown { .. })) => Some(E::CommitUnknown),
        _ if o.connector_call_started() => Some(E::CommitUnknown),
        _ => None,
    }
}
fn invalid(message: impl ToString) -> MvConnectorFailure {
    MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, message.to_string())
}
fn shared(cause: SharedFailureCause) -> MvConnectorFailure {
    MvConnectorFailure::new(MvConnectorFailureKind::Unavailable, cause.detail())
        .with_original_failure(cause)
}
fn connector(error: ConnectorError) -> MvConnectorFailure {
    let original = crate::mv::domain::application::MvApplicationError::from_connector(
        crate::mv::domain::application::MvApplicationErrorKind::Engine,
        error,
    );
    MvConnectorFailure::new(MvConnectorFailureKind::Unavailable, original.to_string())
        .with_original_failure(original.original_failure().unwrap().clone())
}
fn ddl_failure(
    failure: novarocks_failure_types::connector_reason::CatalogDdlFailure,
) -> MvConnectorFailure {
    connector(
        ConnectorError::from_domain(
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
            failure,
        )
        .with_public_failure_detail(),
    )
}
fn mutation(error: ConnectorMutationFailure) -> MvConnectorFailure {
    match error.connector_source() {
        Some(source) => connector(source.clone()),
        None => shared(SharedFailureCause::new(error)),
    }
}
fn document_failure(
    error: novarocks_mv::persistence::documents::MvDocumentError,
) -> MvConnectorFailure {
    use novarocks_connector_api::connector::KeyedDocumentReadError;
    use novarocks_connector_types::ConnectorErrorKind as K;
    use novarocks_mv::persistence::documents::MvDocumentError;
    let message = error.to_string();
    match error {
        MvDocumentError::KeyedStorage(legacy @ KeyedDocumentReadError::LegacyFormat { .. }) => {
            invalid(message).with_original_failure(SharedFailureCause::new(legacy))
        }
        MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)) => {
            document_failure(MvDocumentError::Connector(error))
        }
        MvDocumentError::Connector(error) => {
            let kind = match error.kind() {
                K::Unsupported | K::NotFound | K::InvalidRequest => {
                    MvConnectorFailureKind::InvalidRequest
                }
                K::CorruptData => MvConnectorFailureKind::Corruption,
                _ => MvConnectorFailureKind::Unavailable,
            };
            MvConnectorFailure::new(kind, message).with_original_failure(
                crate::mv::domain::application::connector_failure_cause(error),
            )
        }
        _ => MvConnectorFailure::new(MvConnectorFailureKind::Corruption, message),
    }
}
fn finalization_failure(
    effect: ExternalMutationEffect,
    error: ConnectorMutationFailure,
) -> MvConnectorFailure {
    let error = mutation(error);
    if effect == ExternalMutationEffect::Applied {
        necessary(error)
    } else {
        error
    }
}
fn necessary(error: MvConnectorFailure) -> MvConnectorFailure {
    rekind(error, MvConnectorFailureKind::KnownCommittedFinalizeFailed)
}
fn rekind(error: MvConnectorFailure, kind: MvConnectorFailureKind) -> MvConnectorFailure {
    let mut result = MvConnectorFailure::new(kind, error.to_string())
        .with_compile_control(error.compile_control_error());
    if let Some(cause) = error.original_failure() {
        result = result.with_original_failure(cause.clone())
    }
    result
}
