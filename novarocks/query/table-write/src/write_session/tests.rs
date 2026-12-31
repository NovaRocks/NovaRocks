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

use novarocks_connector_api::connector::write_stack::ConnectorWriteFinishRequest;
use novarocks_connector_api::connector::{ConnectorWriteReceipt, ExternalMutationOutcome};
use std::sync::Arc;

use novarocks_connector_api::connector::ConnectorControlWriteBinding;
use novarocks_connector_api::connector::document_storage::{
    ConnectorDocumentPublicationDeclaration, KeyedPublicationIntent,
};
use novarocks_connector_api::connector::write_stack::{
    ConnectorCommitFragment, ConnectorWriteCommitSession, ConnectorWriteProductionProof,
    ConnectorWriterHandle, TypedConnectorWriteRuntime, WriteRuntimeAdapter,
    WriteStatisticsArtifact, validate_write_fragment_targets,
};
use novarocks_connector_api::connector::{
    ConnectorPayloadRetentionGuard, ConnectorWriteControl as LegacyWriteControl,
    ConnectorWriteFragmentWireDecoder, ConnectorWriteHandleWireEncoder, StorageAccessRequest,
};
use novarocks_connector_api::connector::{
    StatisticsArtifactIdentity, StatisticsRequiredAggregation,
};
use novarocks_connector_types::StatisticsScanColumn;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
    ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName, LocalConnectorBindingKey,
};

use super::*;
#[cfg(test)]
use novarocks_connector_api::connector::{
    CredentialLeaseId, ResolvedVendedS3Access,
    document_storage::{
        ConnectorDocumentManagementAdmissionRequest, ConnectorDocumentStorageManagement,
    },
};
#[cfg(test)]
use novarocks_connector_types::{StorageAccessDomainId, StorageCredentialScope};

// ---- a minimal connector whose only job is to be recoverable -----------

#[derive(Debug, Default)]
struct FakeCommit(Mutex<FakeReceiving>);

#[derive(Debug, Default)]
struct FakeReceiving {
    queries:
        std::collections::BTreeMap<ConnectorWriteQueryIdentity, (Vec<WriteTargetOrdinal>, bool)>,
    fragments: Vec<(WriteTargetOrdinal, ConnectorCommitFragment)>,
    closed: bool,
}

impl FakeReceiving {
    fn require_complete(&self) -> Result<(), ConnectorError> {
        if self.queries.values().any(|(_, received)| !received) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "unconfirmed fixture write query",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct FakeHandle(u32);
#[derive(Clone, Debug, Eq, PartialEq)]
struct FakeFragment(u32, Option<bytes::Bytes>);

struct FakeConnector {
    binding: novarocks_connector_types::ConnectorWriteBinding,
}

impl TypedConnectorWriteRuntime for FakeConnector {
    type CommitSession = FakeCommit;
    type WriterHandle = FakeHandle;
    type CommitFragment = FakeFragment;

    fn binding(&self) -> &novarocks_connector_types::ConnectorWriteBinding {
        &self.binding
    }
}

fn catalog_handle() -> CatalogHandle {
    CatalogHandle::new(
        CatalogName::parse("write_session_unit").expect("catalog name"),
        CatalogVersion::from_bytes([3; 32]),
    )
}

fn catalog_properties() -> novarocks_connector_types::CatalogProperties {
    novarocks_connector_types::CatalogProperties::new(
        catalog_handle(),
        novarocks_connector_types::ConnectorName::parse("iceberg").expect("static connector name"),
        1,
        Vec::new(),
        Vec::new(),
    )
    .expect("test catalog properties")
}

fn adapter() -> WriteRuntimeAdapter<FakeConnector> {
    let handle = catalog_handle();
    WriteRuntimeAdapter::new(Arc::new(FakeConnector {
        binding: novarocks_connector_types::ConnectorWriteBinding::new(
            handle,
            ConnectorName::parse("fake").expect("connector name"),
        ),
    }))
}

fn encoded_payload(
    category: ConnectorCodecCategory,
    payload: impl Into<bytes::Bytes>,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse("fake").expect("connector name"),
            catalog_handle(),
            category,
        ),
        payload.into(),
    )
}

// ---- the session control under test ----------------------------------

type RecordedQueryRegistration = (
    ConnectorWriteQueryIdentity,
    Vec<WriteTargetOrdinal>,
    Option<Arc<dyn ConnectorWriteProductionProof>>,
);

#[derive(Default)]
pub struct Recorded {
    pub decoded_fragments: usize,
    pub begin: usize,
    begin_async: usize,
    begin_declaration: Option<ConnectorDocumentPublicationDeclaration>,
    capture_begin_context: bool,
    begin_context: Option<ConnectorRequestContext>,
    begin_catalog_session: novarocks_connector_api::connector::read_stack::ConnectorCatalogSession,
    pub finish_future_drops: usize,
    pub finalization_context: Option<Result<Option<ConnectorRequestContext>, ConnectorError>>,
    pub finalization_context_reads: usize,
    begin_future_drops: usize,
    panic_begin_future_drop: bool,
    source_drops: usize,
    pub finish_rows: u64,
    panic_finish_future_drop: bool,
    pub defer_finish_cleanup: bool,
    pub allow_cleanup_exit: bool,
    pub cleanup_started: usize,
    pub fail_safe_cleanup: bool,
    reconcile_committed: bool,
    abort_future_drops: usize,
    panic_abort_future_drop: bool,
    pub finish: usize,
    pub abort: usize,
    pub abort_outcome: Option<ConnectorWriteAbortOutcome>,
    pub enforce_cleanup_responsibility: bool,
    terminal_committed: Option<(
        Arc<novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady>,
        novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState,
    )>,
    pub abort_production:
        Option<novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction>,
    pub abort_received_fragments: Option<usize>,
    pub received_query_registrations: Vec<RecordedQueryRegistration>,
    pub received_rewritten_targets: Vec<
        Option<
            novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact,
        >,
    >,
    pub query_registration_failure: Option<ConnectorError>,
    pub panic_query_registration: bool,
    pub fragment_arrivals: usize,
    pub write_confirmations: usize,
    pub arrival_refusal: Option<ConnectorError>,
    finish_fragments: usize,
    pub reconcile: usize,
    pub statistics: Vec<WriteStatisticsArtifact>,
    pub publication: Option<ConnectorWriteFinishPublication>,
    row_change:
        Option<Option<novarocks_connector_api::connector::write_stack::ConnectorWriteRowChange>>,
    row_change_queries: usize,
    row_change_session: Option<std::sync::Weak<ConnectorWriteSession>>,
    row_change_failure: Option<ConnectorError>,
    panic_row_change: bool,
    row_change_receiving_address: Option<usize>,
    finish_receiving_address: Option<usize>,
    retain_decoded_payload: bool,
    pub decoded_fragment_charge: Option<usize>,
    row_change_payload: Option<bytes::Bytes>,
    /// What the last terminal request could actually read object storage
    /// with. A real connector resolves this before it reloads table metadata
    /// or writes a manifest, so recording it here is recording whether the
    /// commit could have happened at all.
    pub terminal_storage: Option<Result<String, String>>,
    expected_finish_capacity: Option<novarocks_query_results::QueryResults>,
}

struct FakeSession {
    adapter: WriteRuntimeAdapter<FakeConnector>,
    binding_key: LocalConnectorBindingKey,
    targets: usize,
    statistics_fields: Vec<Option<i32>>,
    recorded: Arc<Mutex<Recorded>>,
    finish_outcome: Mutex<Option<ExternalMutationOutcome<ConnectorWriteReceipt>>>,
}

struct FakeFinishFuture<'a, T> {
    original: std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>,
    recorded: Arc<Mutex<Recorded>>,
}
impl<T> std::future::Future for FakeFinishFuture<'_, T> {
    type Output = T;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::future::Future::poll(self.original.as_mut(), cx)
    }
}
impl<T> Drop for FakeFinishFuture<'_, T> {
    fn drop(&mut self) {
        let panic_on_drop = {
            let mut recorded = self.recorded.lock().unwrap();
            recorded.finish_future_drops += 1;
            recorded.panic_finish_future_drop
        };
        assert!(!panic_on_drop, "scripted finish future Drop panic");
    }
}
struct FakeBeginFuture<'a, T> {
    original: std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>,
    recorded: Arc<Mutex<Recorded>>,
}
impl<T> std::future::Future for FakeBeginFuture<'_, T> {
    type Output = T;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::future::Future::poll(self.original.as_mut(), cx)
    }
}
impl<T> Drop for FakeBeginFuture<'_, T> {
    fn drop(&mut self) {
        let panic_on_drop = {
            let mut recorded = self.recorded.lock().unwrap();
            recorded.begin_future_drops += 1;
            recorded.panic_begin_future_drop
        };
        assert!(!panic_on_drop, "scripted begin future Drop panic");
    }
}
struct FakeAbortFuture<'a> {
    original: std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorWriteAbortOutcome, ConnectorError>>
                + Send
                + 'a,
        >,
    >,
    recorded: Arc<Mutex<Recorded>>,
}
impl std::future::Future for FakeAbortFuture<'_> {
    type Output = Result<ConnectorWriteAbortOutcome, ConnectorError>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::future::Future::poll(self.original.as_mut(), cx)
    }
}
impl Drop for FakeAbortFuture<'_> {
    fn drop(&mut self) {
        let panic_on_drop = {
            let mut recorded = self.recorded.lock().unwrap();
            recorded.abort_future_drops += 1;
            recorded.panic_abort_future_drop
        };
        assert!(!panic_on_drop, "scripted abort future Drop panic");
    }
}
impl FakeSession {
    async fn finish_actual_needed_fixture(
        &self,
        outcome: Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError>,
        receiving: &novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
    ) -> Result<
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
        ConnectorError,
    > {
        let mut outcome = outcome.map(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::from_outcome);
        if let Ok(committed) = &outcome
            && let novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { needed, .. } = committed {
                let deferred = self.recorded.lock().unwrap().defer_finish_cleanup;
                self.recorded.lock().unwrap().terminal_committed = Some((
                    Arc::clone(needed),
                    if deferred { novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Pending }
                    else { novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(novarocks_connector_api::connector::ExternalMutationFinalization::Complete) },
                ));
                receiving.publish(Arc::clone(needed))?;
                if deferred {
                    let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { cleanup, .. }) = &mut outcome else { unreachable!() };
                    *cleanup = novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Pending;
                    receiving.cleanup_permitted().await;
                    self.recorded.lock().unwrap().cleanup_started += 1;
                    std::future::poll_fn(|_| {
                        if self.recorded.lock().unwrap().allow_cleanup_exit {
                            std::task::Poll::Ready(())
                        } else { std::task::Poll::Pending }
                    }).await;
                    if self.recorded.lock().unwrap().fail_safe_cleanup {
                        let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { cleanup, .. }) = &mut outcome else { unreachable!() };
                        *cleanup = novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(novarocks_connector_api::connector::ExternalMutationFinalization::Failed(
                            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unavailable,
                                "scripted safe cleanup failed after needed finalization",
                            ),
                        ));
                    } else {
                        let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { cleanup, .. }) = &mut outcome else { unreachable!() };
                        *cleanup = novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(novarocks_connector_api::connector::ExternalMutationFinalization::Complete);
                    }
                }
            }
        if let Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { needed, cleanup }) = &outcome {
            self.recorded.lock().unwrap().terminal_committed = Some((Arc::clone(needed), cleanup.clone()));
        }
        outcome
    }
    fn record_finish(
        &self,
        commit: &ConnectorWriteCommitSession,
        row_count: u64,
        statistics: &[WriteStatisticsArtifact],
        publication: &ConnectorWriteFinishPublication,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        let state = &self.adapter.commit_session(commit)?.0;
        let fragment_count = {
            let mut receiving = state.lock().unwrap();
            receiving.require_complete()?;
            receiving.closed = true;
            receiving.fragments.len()
        };
        {
            let storage = probe_vended_storage(context);
            let mut recorded = self.recorded.lock().expect("recorded");
            recorded.finish += 1;
            recorded.finish_rows = row_count;
            for (_, _, proof) in &mut recorded.received_query_registrations {
                *proof = None;
            }
            recorded.finish_fragments = fragment_count;
            recorded.finish_receiving_address = Some(state as *const _ as usize);
            if let Some(capacity) = &recorded.expected_finish_capacity {
                assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
            }
            recorded.statistics = statistics.to_vec();
            recorded.publication = Some(publication.clone());
            recorded.terminal_storage = Some(storage);
        }
        self.finish_outcome
            .lock()
            .expect("outcome")
            .take()
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::Internal, "no scripted outcome"))
    }
}
impl novarocks_connector_api::connector::write_stack::ConnectorWriteControl for FakeSession {
    fn existing_finalization_context(
        &self,
        _: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
    ) -> Result<Option<ConnectorRequestContext>, ConnectorError> {
        let mut recorded = self.recorded.lock().unwrap();
        recorded.finalization_context_reads += 1;
        recorded.finalization_context.clone().unwrap_or(Ok(None))
    }
    fn begin_write_async<'a>(
        &'a self,
        request: novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::write_stack::ConnectorWriteSessionPlan,
                        novarocks_connector_types::ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        self.recorded.lock().unwrap().begin_async += 1;
        Box::pin(FakeBeginFuture {
            original: Box::pin(async move { self.begin_write(request) }),
            recorded: Arc::clone(&self.recorded),
        })
    }

    fn finish_write_async<'a>(
        &'a self,
        request: novarocks_connector_api::connector::write_stack::ConnectorWriteFinishRequestRef<
            'a,
        >,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::ExternalMutationOutcome<
                            novarocks_connector_api::connector::ConnectorWriteReceipt,
                        >,
                        novarocks_connector_types::ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(FakeFinishFuture {
            original: Box::pin(async move {
                self.record_finish(
                    request.commit,
                    request.row_count,
                    request.statistics,
                    request.publication,
                    request.context,
                )
            }),
            recorded: Arc::clone(&self.recorded),
        })
    }

    fn finish_write_with_needed_ready_async<'a>(
        &'a self,
        request: novarocks_connector_api::connector::write_stack::ConnectorWriteFinishRequestRef<'a>,

        receiving: &'a novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
                        novarocks_connector_types::ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    >{
        Box::pin(FakeFinishFuture {
            original: Box::pin(async move {
                let outcome = self.record_finish(
                    request.commit,
                    request.row_count,
                    request.statistics,
                    request.publication,
                    request.context,
                );
                self.finish_actual_needed_fixture(outcome, receiving).await
            }),
            recorded: Arc::clone(&self.recorded),
        })
    }

    fn abort_write_async<'a>(
        &'a self,
        request: novarocks_connector_api::connector::write_stack::ConnectorWriteSessionAbortRequest<
            'a,
        >,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::ConnectorWriteAbortOutcome,
                        novarocks_connector_types::ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(FakeAbortFuture {
            original: Box::pin(async move { self.abort_write(request) }),
            recorded: Arc::clone(&self.recorded),
        })
    }

    fn reconcile_write_async<'a>(
        &'a self,
        request: novarocks_connector_api::connector::write_stack::ConnectorWriteSessionReconcileRequest<'a>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::ExternalMutationOutcome<
                            novarocks_connector_api::connector::ConnectorWriteReceipt,
                        >,
                        novarocks_connector_types::ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move { self.reconcile_write(request) })
    }

    fn reconcile_write_with_needed_ready_async<'a>(
        &'a self,
        request: novarocks_connector_api::connector::write_stack::ConnectorWriteSessionReconcileRequest<'a>,

        receiving: &'a novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReadyReceiving,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
                        novarocks_connector_types::ConnectorError,
                    >,
                > + Send
                + 'a,
        >,
    >{
        Box::pin(async move {
            let outcome = self.reconcile_write(request);
            self.finish_actual_needed_fixture(outcome, receiving).await
        })
    }

    fn io_profile(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile,
        ConnectorError,
    > {
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile::try_new(
            std::num::NonZeroUsize::new(1).unwrap(),
            std::num::NonZeroU64::new(1024).unwrap(),
            std::num::NonZeroU64::new(1024).unwrap(),
            vec![novarocks_resource_api::SharedDependency::LocalHost],
        )
    }
    fn cleanup_responsibility(
        &self,
        commit: &novarocks_connector_api::connector::write_stack::ConnectorWriteCommitSession,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility,
        ConnectorError,
    > {
        self.adapter.commit_session(commit)?;
        let recorded = self.recorded.lock().unwrap();
        if recorded.enforce_cleanup_responsibility
            && !matches!(
                &recorded.terminal_committed,
                Some((
                    _,
                    novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
                        novarocks_connector_api::connector::ExternalMutationFinalization::Complete
                    )
                ))
            )
        {
            return Ok(novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Retained);
        }
        Ok(novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Disposed)
    }

    fn begin_write_query(
        &self,
        commit: &ConnectorWriteCommitSession,
        query: &ConnectorWriteQueryIdentity,
        targets: &[WriteTargetOrdinal],
        production: Option<Arc<dyn ConnectorWriteProductionProof>>,
        rewritten_target: Option<
            &novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact,
        >,
    ) -> Result<(), ConnectorError> {
        let panic = self.recorded.lock().unwrap().panic_query_registration;
        assert!(!panic, "scripted Connector query registration panic");
        let mut receiving = self.adapter.commit_session(commit)?.0.lock().unwrap();
        if receiving.closed || receiving.queries.contains_key(query) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "fixture query registration is closed or duplicated",
            ));
        }
        let mut recorded = self.recorded.lock().unwrap();
        if let Some(error) = &recorded.query_registration_failure {
            return Err(error.clone());
        }
        receiving.queries.insert(*query, (targets.to_vec(), false));
        recorded
            .received_query_registrations
            .push((*query, targets.to_vec(), production));
        recorded
            .received_rewritten_targets
            .push(rewritten_target.cloned());
        Ok(())
    }

    fn arrive_write_fragments(
        &self,
        commit: &ConnectorWriteCommitSession,
        query: &ConnectorWriteQueryIdentity,
        fragments: Vec<(WriteTargetOrdinal, ConnectorCommitFragment)>,
        _: &ConnectorPayloadRetentionGuard,
    ) -> Result<(), ConnectorError> {
        let mut receiving = self.adapter.commit_session(commit)?.0.lock().unwrap();
        let Some((targets, false)) = receiving.queries.get(query).filter(|_| !receiving.closed)
        else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "fixture query does not accept fragments",
            ));
        };
        let mut recorded = self.recorded.lock().unwrap();
        if let Some(refusal) = recorded.arrival_refusal.take() {
            return Err(refusal);
        }
        validate_write_fragment_targets(&fragments, targets)?;
        recorded.fragment_arrivals += fragments.len();
        receiving.fragments.extend(fragments);
        Ok(())
    }

    fn confirm_write_received(
        &self,
        commit: &ConnectorWriteCommitSession,
        query: &ConnectorWriteQueryIdentity,
    ) -> Result<(), ConnectorError> {
        let mut receiving = self.adapter.commit_session(commit)?.0.lock().unwrap();
        if receiving.closed {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "fixture receiving is closed",
            ));
        }
        let Some((_, received @ false)) = receiving.queries.get_mut(query) else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "fixture query could not be confirmed",
            ));
        };
        *received = true;
        self.recorded.lock().unwrap().write_confirmations += 1;
        Ok(())
    }

    fn received_logical_row_change(
        &self,
        commit: &ConnectorWriteCommitSession,
        _: &ConnectorRequestContext,
    ) -> Result<
        Option<novarocks_connector_api::connector::write_stack::ConnectorWriteRowChange>,
        ConnectorError,
    > {
        let state = &self.adapter.commit_session(commit)?.0;
        let original_payload = {
            let receiving = state.lock().unwrap();
            receiving.require_complete()?;
            let mut original_payload = None;
            for (_, fragment) in &receiving.fragments {
                let original = self.adapter.commit_fragment(fragment)?;
                original_payload = original.1.clone();
            }
            original_payload
        };
        let (session, panic, failure, change) = {
            let mut recorded = self.recorded.lock().unwrap();
            recorded.row_change_queries += 1;
            recorded.row_change_receiving_address = Some(state as *const _ as usize);
            recorded.row_change_payload = original_payload;
            (
                recorded.row_change_session.clone(),
                recorded.panic_row_change,
                recorded.row_change_failure.take(),
                recorded.row_change,
            )
        };
        if let Some(session) = session.and_then(|weak| weak.upgrade()) {
            assert!(session.terminal.try_lock().is_ok());
            assert!(session.productions.try_lock().is_ok());
            assert!(session.accumulated.try_lock().is_ok());
            assert!(session.publication_input.try_lock().is_ok());
            assert!(session.finish_publication.try_lock().is_ok());
        }
        assert!(!panic, "scripted logical row projection panic");
        if let Some(failure) = failure {
            return Err(failure);
        }
        change.ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "scripted row change is unavailable",
            )
        })
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.binding_key
    }

    fn begin_write(
        &self,
        request: ConnectorWriteBeginRequest,
    ) -> Result<ConnectorWriteSessionPlan, ConnectorError> {
        {
            let mut recorded = self.recorded.lock().expect("recorded");
            recorded.begin += 1;
            if let ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
                declaration, ..
            } = &request.flavor
            {
                recorded.begin_declaration = Some(declaration.as_ref().clone());
            }
            if recorded.capture_begin_context {
                recorded.begin_context = Some(request.context);
                recorded.begin_catalog_session = request.catalog_session;
            }
        }
        let commit = self.adapter.wrap_commit_session(FakeCommit::default());
        // Exercise the allowed out-of-order issuance before the session indexes its targets.
        let targets = (0..self.targets)
            .rev()
            .map(|index| {
                let ordinal =
                    WriteTargetOrdinal::try_new(u32::try_from(index).expect("bounded ordinal"))?;
                let handle = self.adapter.wrap_writer_handle(FakeHandle(ordinal.get()));
                let input = novarocks_connector_types::ConnectorWriteInputShape::Data {
                    fields: vec![
                        novarocks_connector_types::ConnectorWriteFieldBinding::try_new_typed(
                            novarocks_connector_types::ConnectorWriteFieldToken::from_bytes([1; 32]),
                            arrow::datatypes::Field::new(
                                "v",
                                arrow::datatypes::DataType::Int64,
                                true,
                            ),
                            novarocks_scalar_types::FunctionValueType::new(
                                arrow::datatypes::DataType::Int64,
                                true,
                            ),
                        )?,
                    ],
                };
                let target = ConnectorWriteTargetPlan::new(ordinal, handle, input.clone());
                let Some(&Some(field_id)) = self.statistics_fields.get(index) else {
                    return Ok(target);
                };
                let requirement = StatisticsRequiredAggregation::try_new(
                    StatisticsScanColumn::try_new(
                        0,
                        "v",
                        novarocks_scalar_types::FunctionValueType::new(
                            arrow::datatypes::DataType::Int64,
                            true,
                        ),
                    )?,
                    "$test_stat",
                    StatisticsArtifactIdentity::try_new(
                        vec![field_id],
                        "test/blob",
                    )?,
                )?;
                target.with_statistics_contract(
                    novarocks_connector_api::connector::write_stack::WriteStatisticsContract::try_new(
                        &input,
                        vec![requirement],
                    )?,
                )
            })
            .collect::<Result<Vec<_>, ConnectorError>>()?;
        ConnectorWriteSessionPlan::try_new(commit, targets)
    }

    fn finish_write(
        &self,
        request: ConnectorWriteFinishRequest<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        self.record_finish(
            request.commit,
            request.row_count,
            &request.statistics,
            &request.publication,
            &request.context,
        )
    }

    fn abort_write(
        &self,
        request: ConnectorWriteSessionAbortRequest<'_>,
    ) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
        use novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction;
        let mut receiving = self
            .adapter
            .commit_session(request.commit)?
            .0
            .lock()
            .unwrap();
        receiving.closed = true;
        let received = if request.production == ConnectorWriteAbortProduction::CompleteReceived {
            receiving.require_complete()?;
            Some(receiving.fragments.len())
        } else {
            None
        };
        let mut recorded = self.recorded.lock().expect("recorded");
        recorded.abort += 1;
        recorded.abort_production = Some(request.production);
        recorded.abort_received_fragments = received;
        if received.is_some() {
            for (_, _, proof) in &mut recorded.received_query_registrations {
                *proof = None;
            }
        }
        recorded.terminal_storage = Some(probe_vended_storage(&request.context));
        if let Some(outcome) = recorded.abort_outcome.take() {
            return Ok(outcome);
        }
        if let Some((needed, cleanup)) = &recorded.terminal_committed {
            return Ok(ConnectorWriteAbortOutcome::KnownCommitted {
                needed: Arc::clone(needed),
                cleanup: cleanup.clone(),
            });
        }
        Ok(ConnectorWriteAbortOutcome::KnownUncommitted {
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        })
    }

    fn reconcile_write(
        &self,
        request: ConnectorWriteSessionReconcileRequest<'_>,
    ) -> Result<ExternalMutationOutcome<ConnectorWriteReceipt>, ConnectorError> {
        let mut recorded = self.recorded.lock().expect("recorded");
        recorded.reconcile += 1;
        recorded.terminal_storage = Some(probe_vended_storage(&request.context));
        if recorded.reconcile_committed {
            Ok(known_committed())
        } else {
            Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "reconcile outcome is not scripted in this test",
            ))
        }
    }
}

// ---- codec facets -----------------------------------------------------

struct FakeEncoder {
    payload_bytes: usize,
}

impl ConnectorWriteHandleWireEncoder for FakeEncoder {
    fn owner(&self) -> &str {
        "fake"
    }

    fn encode_writer_handle_payload(
        &self,
        _handle: &ConnectorWriterHandle,
    ) -> Result<ConnectorEncodedPayload, novarocks_connector_types::ConnectorCodecError> {
        Ok(encoded_payload(
            ConnectorCodecCategory::WriteHandle,
            bytes::Bytes::from(vec![b'u'; self.payload_bytes]),
        ))
    }
}

struct FakeDecoder {
    adapter: WriteRuntimeAdapter<FakeConnector>,
    recorded: Arc<Mutex<Recorded>>,
}

impl ConnectorWriteFragmentWireDecoder for FakeDecoder {
    fn owner(&self) -> &str {
        "fake"
    }

    fn decode_commit_fragment_payload(
        &self,
        _fragment: &ConnectorEncodedPayload,
        author: &novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
    ) -> Result<ConnectorCommitFragment, novarocks_connector_types::ConnectorCodecError> {
        let (retain, charge) = {
            let mut recorded = self.recorded.lock().unwrap();
            recorded.decoded_fragments += 1;
            (
                recorded.retain_decoded_payload,
                recorded.decoded_fragment_charge,
            )
        };
        let value = FakeFragment(0, retain.then(|| _fragment.payload().clone()));
        let Some(bytes) = charge else {
            return Ok(self.adapter.wrap_commit_fragment(value));
        };
        let receipt = author.reserve_owned_bytes(bytes).map_err(|error| {
            novarocks_connector_types::ConnectorCodecError::from_domain(
                novarocks_connector_types::ConnectorFieldPath::root("fake_fragment"),
                error,
            )
        })?;
        Ok(self.adapter.wrap_retained_commit_fragment(value, receipt))
    }
}

struct UnusedLegacyControl;

impl LegacyWriteControl for UnusedLegacyControl {
    fn binding_key(&self) -> &LocalConnectorBindingKey {
        unreachable!("the legacy control is not exercised by the write session")
    }
}

pub fn begin_for_test(
    write_stack_pin: ConnectorWriteStackPin,
    properties: novarocks_connector_types::CatalogProperties,
    request: ConnectorWriteBeginRequest,
) -> Result<Arc<ConnectorWriteSession>, ConnectorError> {
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let result = futures::executor::block_on(ConnectorWriteSession::begin_async_in(
        write_stack_pin,
        properties,
        request,
        &receiving,
    ));
    drop(receiving);
    drop(original);
    result
}

pub fn begin_pending_for_test(
    write_stack_pin: ConnectorWriteStackPin,
    properties: novarocks_connector_types::CatalogProperties,
    request: ConnectorWriteBeginRequest,
) -> Result<Arc<ConnectorWriteSession>, ConnectorError> {
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let result = futures::executor::block_on(
        ConnectorWriteSession::begin_pending_application_document_publication_async_in(
            write_stack_pin,
            properties,
            request,
            &receiving,
        ),
    );
    drop(receiving);
    drop(original);
    result
}

pub fn drain_call_for_test(
    call: &mut WritePublicationCall,
) -> Result<
    novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
    ConnectorError,
> {
    futures::executor::block_on(std::future::poll_fn(|cx| call.poll_completed(cx)));
    let mut result = None;
    call.take_outcome_in(&mut result)?;
    result.expect("same original completed publication")
}

impl ConnectorWriteSession {
    pub fn receive_for_test(
        self: &Arc<Self>,
        prepared: DecodedPreparedWriteSet,
    ) -> Result<(), ConnectorError> {
        let segment = self
            .computation_decode(&self.expected_targets())?
            .interpret(prepared)
            .map_err(crate::write_result::RootWriteDecodeFailure::into_connector_error)?;
        self.receiving_port().accept(segment).map(|_| ())
    }
    pub fn publish_for_test(
        self: &Arc<Self>,
        context: ConnectorRequestContext,
    ) -> Result<
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
        ConnectorError,
    > {
        let mut call = self.prepare_finish_call(context)?;
        drain_call_for_test(&mut call)
    }
    pub fn publish_prepared_for_test(
        self: &Arc<Self>,
        prepared: DecodedPreparedWriteSet,
        context: ConnectorRequestContext,
    ) -> Result<
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion,
        ConnectorError,
    > {
        self.receive_for_test(prepared)?;
        self.publish_for_test(context)
    }
    pub fn abort_for_test(
        self: &Arc<Self>,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
        let mut call = self.prepare_abort_call(context)?;
        futures::executor::block_on(std::future::poll_fn(|cx| call.poll_completed(cx)));
        let mut result = None;
        call.take_abort_outcome_in(&mut result)?;
        result.expect("same original completed abort")
    }
}

pub struct Fixture {
    pub session: Arc<ConnectorWriteSession>,
    pub recorded: Arc<Mutex<Recorded>>,
}

impl Fixture {
    pub(super) fn with_received_fragments<R>(
        &self,
        inspect: impl FnOnce(&[(WriteTargetOrdinal, ConnectorCommitFragment)]) -> R,
    ) -> R {
        // Open the same connector generation for fixture-only custody assertions.
        let adapter = self.fake_adapter();
        let commit = adapter
            .commit_session(self.session.plan.commit_session())
            .unwrap();
        let receiving = commit.0.lock().unwrap();
        inspect(&receiving.fragments)
    }

    fn fake_adapter(&self) -> WriteRuntimeAdapter<FakeConnector> {
        let binding = self.session.plan.commit_session().binding();
        WriteRuntimeAdapter::new(Arc::new(FakeConnector {
            binding: binding.clone(),
        }))
    }

    pub fn received_fragment_count(&self) -> usize {
        self.with_received_fragments(<[_]>::len)
    }

    pub async fn release_connector_direct(
        &self,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorWriteAbortOutcome, ConnectorError> {
        let control = self.session.write_stack_pin.session();
        control
            .abort_write_async(ConnectorWriteSessionAbortRequest {
                commit: self.session.plan.commit_session(),
                context,
                production:
                    novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::Unproven,
            })
            .await
    }
}

#[cfg(test)]
fn fixture(targets: usize, payload_bytes: usize) -> Fixture {
    fixture_with_outcome(
        targets,
        payload_bytes,
        ExternalMutationOutcome::KnownUncommitted {
            failure: novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unavailable,
                "scripted",
            ),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        },
    )
}

/// A write session on a scripted control, for tests in the statement flows
/// that need a real session but no real connector.
pub fn fixture_with_outcome(
    targets: usize,
    payload_bytes: usize,
    outcome: ExternalMutationOutcome<ConnectorWriteReceipt>,
) -> Fixture {
    fixture_with_outcome_and_publication(targets, payload_bytes, outcome, None)
}

fn fixture_with_outcome_and_publication(
    targets: usize,
    payload_bytes: usize,
    outcome: ExternalMutationOutcome<ConnectorWriteReceipt>,
    publication: Option<(
        ConnectorDocumentPublicationDeclaration,
        KeyedPublicationIntent,
    )>,
) -> Fixture {
    let (write_stack_pin, recorded) = unopened_fixture(targets, payload_bytes, outcome);
    let session = match publication {
        Some((declaration, publication)) => {
            let session = begin_pending_for_test(
                write_stack_pin,
                catalog_properties(),
                application_document_begin_request(declaration),
            )
            .expect("begin pending write");
            session
                .bind_keyed_document_publication(publication)
                .expect("bind exact publication");
            session
        }
        None => begin_for_test(write_stack_pin, catalog_properties(), begin_request())
            .expect("begin write"),
    };
    Fixture { session, recorded }
}

fn unopened_fixture(
    targets: usize,
    payload_bytes: usize,
    outcome: ExternalMutationOutcome<ConnectorWriteReceipt>,
) -> (ConnectorWriteStackPin, Arc<Mutex<Recorded>>) {
    unopened_fixture_with_encoder(targets, outcome, Arc::new(FakeEncoder { payload_bytes }))
}

fn unopened_fixture_with_encoder(
    targets: usize,
    outcome: ExternalMutationOutcome<ConnectorWriteReceipt>,
    encoder: Arc<dyn ConnectorWriteHandleWireEncoder>,
) -> (ConnectorWriteStackPin, Arc<Mutex<Recorded>>) {
    let adapter = adapter();
    let binding_key = LocalConnectorBindingKey {
        catalog_name: catalog_handle().catalog_name().clone(),
        incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
    };
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let session_control = Arc::new(FakeSession {
        adapter: adapter.clone(),
        binding_key,
        targets,
        statistics_fields: Vec::new(),
        recorded: Arc::clone(&recorded),
        finish_outcome: Mutex::new(Some(outcome)),
    });
    let group = ConnectorControlWriteBinding::new(
        Arc::new(UnusedLegacyControl),
        session_control,
        encoder,
        Arc::new(FakeDecoder {
            adapter,
            recorded: Arc::clone(&recorded),
        }),
    );
    let source_retirement = Arc::clone(&recorded);
    let write_stack_pin = novarocks_catalog::test_support::write_stack_lease(
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        group,
        move || {
            source_retirement.lock().unwrap().source_drops += 1;
        },
    );
    (write_stack_pin, recorded)
}

#[cfg(test)]
fn fixture_with_statistics(targets: usize) -> Fixture {
    fixture_with_statistics_fields(
        (1..=targets)
            .map(|index| Some(i32::try_from(index).unwrap()))
            .collect(),
    )
}

#[cfg(test)]
fn fixture_with_statistics_fields(statistics_fields: Vec<Option<i32>>) -> Fixture {
    let adapter = adapter();
    let binding_key = LocalConnectorBindingKey {
        catalog_name: catalog_handle().catalog_name().clone(),
        incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
    };
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let session_control = Arc::new(FakeSession {
        adapter: adapter.clone(),
        binding_key,
        targets: statistics_fields.len(),
        statistics_fields,
        recorded: Arc::clone(&recorded),
        finish_outcome: Mutex::new(Some(ExternalMutationOutcome::KnownUncommitted {
            failure: novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unavailable,
                "scripted",
            ),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        })),
    });
    let group = ConnectorControlWriteBinding::new(
        Arc::new(UnusedLegacyControl),
        session_control,
        Arc::new(FakeEncoder { payload_bytes: 16 }),
        Arc::new(FakeDecoder {
            adapter,
            recorded: Arc::clone(&recorded),
        }),
    );
    let write_stack_pin = novarocks_catalog::test_support::write_stack_lease(
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        group,
        || {},
    );
    let session = begin_for_test(write_stack_pin, catalog_properties(), begin_request())
        .expect("begin write");
    Fixture { session, recorded }
}

#[cfg(test)]
fn statistics_artifact(target: u32, field_id: i32, body: &'static [u8]) -> WriteStatisticsArtifact {
    WriteStatisticsArtifact::new(
        WriteTargetOrdinal::try_new(target).expect("target"),
        novarocks_connector_api::connector::StatisticsArtifactDraft::try_new(
            vec![field_id],
            "test/blob",
            bytes::Bytes::from_static(body),
            std::collections::BTreeMap::new(),
        )
        .expect("artifact"),
    )
}

fn begin_request() -> ConnectorWriteBeginRequest {
    ConnectorWriteBeginRequest {
        catalog_session: Default::default(),
        table: Arc::from("db.t"),
        target_ref: novarocks_connector_api::connector::ConnectorWriteTargetRef::main(),
        intent: novarocks_connector_api::connector::ConnectorWriteIntent::Append,
        purpose: novarocks_connector_api::connector::ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: novarocks_connector_api::connector::ConnectorWriteInputRequest::Data {
            fields: vec![
                novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
                    arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, true),
                    novarocks_scalar_types::FunctionValueType::new(
                        arrow::datatypes::DataType::Int64,
                        true,
                    ),
                )
                .expect("caller complete input declaration"),
            ],
        },
        base: None,
        flavor:
            novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::Ordinary,
        context: request_context(),
    }
}

#[cfg(test)]
struct FakeDocumentManagement {
    descriptor: CatalogConnectorBinding,
    incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
}

#[cfg(test)]
impl ConnectorDocumentStorageManagement for FakeDocumentManagement {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn admit_management(
        &self,
        _request: ConnectorDocumentManagementAdmissionRequest,
    ) -> Result<bytes::Bytes, ConnectorError> {
        Ok(bytes::Bytes::from_static(b"admitted-publication"))
    }
}

#[cfg(test)]
fn application_document_publication() -> (
    ConnectorDocumentPublicationDeclaration,
    KeyedPublicationIntent,
) {
    application_document_publication_for(
        novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::Full,
    )
}

#[cfg(test)]
fn application_document_publication_for(
    technique: novarocks_connector_api::connector::ConnectorManagedPublicationTechnique,
) -> (
    ConnectorDocumentPublicationDeclaration,
    KeyedPublicationIntent,
) {
    use novarocks_connector_api::connector::document_storage::{
        ConnectorDocumentManagementOperation, ConnectorDocumentStorageBinding,
    };
    use novarocks_connector_api::connector::mv_storage_table_name;
    use novarocks_connector_types::ConnectorMutationOperationId;
    use novarocks_mv::{
        persistence::{
            keyed_documents::keyed_publication_document_set, test_support::KeyedProjectionFixture,
        },
        product::MvTarget,
    };

    let catalog_name = catalog_handle().catalog_name().clone();
    let incarnation = novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([8; 16]);
    let descriptor = CatalogConnectorBinding {
        connector_name: ConnectorName::parse("iceberg").expect("connector name"),
        catalog_name: catalog_name.clone(),
    };
    let management = Arc::new(FakeDocumentManagement {
        descriptor: descriptor.clone(),
        incarnation,
    });
    let documents =
        ConnectorDocumentStorageBinding::try_new(descriptor, incarnation, None, Some(management))
            .expect("document storage binding");
    let binding =
        novarocks_catalog::test_support::test_control_binding_for(catalog_name.clone(), 8)
            .with_catalog_properties(catalog_properties())
            .and_then(|binding| binding.try_with_document_storage(Some(documents)))
            .expect("control binding");
    let documents = novarocks_connector_api::connector::ConnectorControlPlanningPin::new(
        Arc::new(binding),
        || {},
    )
    .derive_document_storage_lease()
    .expect("document storage lease");

    let publication_id = novarocks_connector_types::testkit::lake_publication_id();
    let table = mv_storage_table_name(ConnectorMutationOperationId::from_bytes([17; 16]));
    let fixture = KeyedProjectionFixture::new(
        MvTarget::from_parts(Some(catalog_name.as_str()), "db", &table),
        Some(17),
    );
    let object_id = fixture.object_id.clone();
    let target = novarocks_connector_types::ConnectorTableIdentity {
        catalog_name,
        namespace: Arc::from("db"),
        table: Arc::from(table),
    };
    let admission = documents
        .admit_management(
            ConnectorDocumentManagementAdmissionRequest::try_new(
                documents.owner().clone(),
                documents.catalog_handle().clone(),
                ConnectorMutationOperationId::from_bytes(publication_id.to_bytes()),
                target,
                Some(object_id.clone()),
                ConnectorDocumentManagementOperation::Publication,
                request_context(),
            )
            .expect("admission request"),
        )
        .expect("admission");
    let base = novarocks_connector_api::connector::ConnectorWriteBaseVersion::try_new(
        bytes::Bytes::from_static(b"exact-base"),
    )
    .expect("write base");
    let declaration = ConnectorDocumentPublicationDeclaration::try_new(
        publication_id,
        admission,
        object_id,
        base,
        technique,
        novarocks_connector_api::connector::ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
        None,
        None,
    )
    .expect("publication declaration");
    let facts = fixture.build().expect("view-backed result storage");
    let mut p = facts.publication().expect("fixture publication").clone();
    p.publication_id = novarocks_mv::persistence::identity::PublicationIdentity::try_new(
        publication_id.to_bytes().to_vec(),
    )
    .unwrap();
    let keyed = keyed_publication_document_set(facts.versions(), &p).unwrap();
    let publication = KeyedPublicationIntent {
        declaration: declaration.clone(),
        documents: keyed,
        refresh_state: Some(p.refresh_state.expect("fixture standard refresh record")),
        partition_replace: None,
        partition_removal: None,
    };
    (declaration, publication)
}

fn application_document_begin_request(
    declaration: ConnectorDocumentPublicationDeclaration,
) -> ConnectorWriteBeginRequest {
    let table = declaration.admission().target();
    ConnectorWriteBeginRequest {
        catalog_session: Default::default(),
        table: Arc::from(format!("{}.{}", table.namespace, table.table)),
        target_ref: novarocks_connector_api::connector::ConnectorWriteTargetRef::main(),
        intent: novarocks_connector_api::connector::ConnectorWriteIntent::Append,
        purpose: novarocks_connector_api::connector::ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
        input: novarocks_connector_api::connector::ConnectorWriteInputRequest::Data {
            fields: vec![novarocks_connector_types::ConnectorWriteFieldRequest::new(
                arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, true),
            )],
        },
        base: Some(declaration.expected_base().clone()),
        flavor: ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
            declaration: Box::new(declaration),
            shape: novarocks_connector_api::connector::write_stack::ConnectorManagedPublicationShape::Data,
        },
        context: request_context(),
    }
}

pub fn request_context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request context")
}

// ---- the terminal storage capability ----------------------------------

/// The table location the commit reads and writes through. The connector
/// resolves object-store access for it before it can reload metadata or
/// write a manifest.
const TABLE_LOCATION: &str = "s3://warehouse/db/t/metadata/v2.metadata.json";
#[cfg(test)]
const TABLE_PREFIX: &str = "s3://warehouse/db/t";

/// What a connector does at commit time. A terminal request that cannot
/// answer this cannot commit, whatever else it carries.
fn probe_vended_storage(context: &ConnectorRequestContext) -> Result<String, String> {
    let resolver = context
        .storage_resolver()
        .ok_or_else(|| "terminal request has no storage resolver".to_string())?;
    let request = StorageAccessRequest::try_new(
        catalog_handle(),
        novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
        TABLE_LOCATION,
    )
    .map_err(|error| error.to_string())?;
    resolver
        .resolve_vended_s3(&request)
        .map(|access| access.matched_prefix().prefix().unwrap().to_string())
        .map_err(|error| error.to_string())
}

/// The coordinator accounting a real query attempt keeps around its vended
/// credential leases, reduced to what a write session can observe: the
/// terminal capability resolves only after the attempt finalized, an
/// outstanding hold defers the lease cleanup that finalization would
/// otherwise perform, and releasing the last hold performs it.
#[cfg(test)]
#[derive(Default)]
struct TerminalCredentialAccounting {
    holds: AtomicUsize,
    finalized: std::sync::atomic::AtomicBool,
    leases_cleared: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl TerminalCredentialAccounting {
    fn finalize(&self) {
        self.finalized.store(true, Ordering::SeqCst);
        if self.holds.load(Ordering::SeqCst) == 0 {
            self.leases_cleared.store(true, Ordering::SeqCst);
        }
    }

    fn release_hold(&self) {
        if self.holds.fetch_sub(1, Ordering::SeqCst) == 1 && self.finalized.load(Ordering::SeqCst) {
            self.leases_cleared.store(true, Ordering::SeqCst);
        }
    }

    fn leases_cleared(&self) -> bool {
        self.leases_cleared.load(Ordering::SeqCst)
    }

    fn holds(&self) -> usize {
        self.holds.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
struct TerminalCredentialCapability {
    accounting: Arc<TerminalCredentialAccounting>,
}

#[cfg(test)]
impl ConnectorStorageResolver for TerminalCredentialCapability {
    fn resolve_vended_s3(
        &self,
        request: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        if !self.accounting.finalized.load(Ordering::SeqCst) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "vended storage terminal capability is unavailable before finalization",
            ));
        }
        if self.accounting.leases_cleared() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "vended storage access is unavailable for this query attempt",
            ));
        }
        let prefix = StorageCredentialScope::try_from_prefix(TABLE_PREFIX).expect("prefix");
        if !request.location().starts_with(prefix.prefix().unwrap()) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "vended storage access is out of the leased scope",
            ));
        }
        Ok(ResolvedVendedS3Access::new(
            StorageAccessDomainId::from_bytes([9; 32]),
            CredentialLeaseId::try_from_bytes([5; 16]).expect("lease id"),
            1,
            novarocks_connector_api::connector::CredentialSetBinding {
                set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
                ordinal: 0,
                refresh_enabled: true,
                source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
            },
            prefix,
            None,
            Some(novarocks_connector_types::testkit::vended_s3_seed_grant_id()),
            Some(
                novarocks_connector_api::connector::VendedS3SeedMaterial::new(
                    None,
                    novarocks_secret::SecretValue::new("access"),
                    novarocks_secret::SecretValue::new("secret"),
                    novarocks_secret::SecretValue::new("token"),
                ),
            ),
        ))
    }
}

#[cfg(test)]
impl Drop for TerminalCredentialCapability {
    fn drop(&mut self) {
        self.accounting.release_hold();
    }
}

#[cfg(test)]
impl TerminalCredentialAccounting {
    /// Hands out the same terminal-only capability a real vended-credential
    /// attempt hands the session, taking a hold for it.
    fn retain_capability(self: &Arc<Self>) -> Arc<dyn ConnectorStorageResolver> {
        self.holds.fetch_add(1, Ordering::SeqCst);
        Arc::new(TerminalCredentialCapability {
            accounting: Arc::clone(self),
        })
    }
}

/// Drive the two coordinator steps that stand between an attempt's
/// credential leases and a write's external commit: retain the terminal
/// capability while the attempt still owns its leases, then finish the
/// attempt.
#[cfg(test)]
fn finalize_attempt_retaining_terminal_storage(
    session: &Arc<ConnectorWriteSession>,
) -> Arc<TerminalCredentialAccounting> {
    let accounting = Arc::new(TerminalCredentialAccounting::default());
    session
        .retain_terminal_storage_for_test(accounting.retain_capability())
        .unwrap();
    accounting.finalize();
    accounting
}

/// A canonical connector-neutral commit-fragment envelope. The fake connector
/// owns the private payload and the session exercises the real outer codec.
pub fn fragment_bytes(path: &str) -> Vec<u8> {
    novarocks_rpc_codec::connector_write::ValidatedCommitFragment::encode_payload(&encoded_payload(
        ConnectorCodecCategory::CommitFragment,
        bytes::Bytes::copy_from_slice(path.as_bytes()),
    ))
}

pub fn empty_prepared() -> DecodedPreparedWriteSet {
    DecodedPreparedWriteSet::for_test(0, Vec::new())
}

fn evidence() -> ExternalMutationEvidence {
    ExternalMutationEvidence::try_new(
        1,
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("fake").expect("connector name"),
            catalog_name: catalog_handle().catalog_name().clone(),
        },
        novarocks_connector_types::testkit::local_connector_binding_epoch(),
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
        "write",
        bytes::Bytes::new(),
    )
    .expect("evidence")
}

/// Bytes a producer could actually emit, so a test that hands a fragment
/// to a session exercises the real decode path rather than a stub.
pub fn commit_fragment_bytes() -> Vec<u8> {
    fragment_bytes("s3://bucket/db/t/data/new.parquet")
}

pub fn known_committed() -> ExternalMutationOutcome<ConnectorWriteReceipt> {
    ExternalMutationOutcome::KnownCommitted {
        cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        effect: novarocks_connector_api::connector::ExternalMutationEffect::Applied,
        receipt: ConnectorWriteReceipt::try_new(bytes::Bytes::from_static(b"receipt"))
            .expect("receipt"),
        finalization: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
    }
}

pub fn commit_unknown() -> ExternalMutationOutcome<ConnectorWriteReceipt> {
    ExternalMutationOutcome::CommitUnknown {
        failure: novarocks_connector_api::connector::ConnectorMutationFailure::new(
            novarocks_connector_api::connector::ConnectorMutationFailureKind::Unavailable,
            "scripted commit outcome is unknown",
        ),
        evidence: evidence(),
    }
}

#[test]
fn logical_row_projection_uses_connector_effect_without_committing_or_changing_affected_rows() {
    use novarocks_connector_api::connector::write_stack::ConnectorWriteRowChange;
    let fixture = fixture_with_outcome(1, 16, known_committed());
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(1, Vec::new()))
        .unwrap();
    fixture.recorded.lock().unwrap().row_change = Some(Some(ConnectorWriteRowChange::Delta {
        inserted: 1,
        deleted: 0,
    }));
    assert_eq!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .unwrap(),
        Some(3)
    );
    assert_eq!(fixture.session.accumulated_row_count().unwrap(), 1);
    assert_eq!(fixture.session.finish_invocations(), 0);
    fixture.recorded.lock().unwrap().row_change = Some(None);
    assert_eq!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .unwrap(),
        None
    );
    fixture.recorded.lock().unwrap().row_change = None;
    assert!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .is_err()
    );
    assert_eq!(fixture.recorded.lock().unwrap().row_change_queries, 3);
    let completed = fixture.session.publish_for_test(request_context()).unwrap();
    assert!(matches!(completed, novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }));
    assert_eq!(fixture.recorded.lock().unwrap().finish_rows, 1);
    assert_eq!(fixture.session.finish_invocations(), 1);
}

#[test]
fn received_row_projection_and_publication_borrow_one_original_packet() {
    use novarocks_connector_api::connector::write_stack::ConnectorWriteRowChange;
    let fixture = fixture_with_statistics(1);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let decoded = fixture
        .session
        .computation_decode(&[target])
        .unwrap()
        .interpret(DecodedPreparedWriteSet::for_test_with_statistics(
            1,
            vec![(target, commit_fragment_bytes())],
            vec![statistics_artifact(0, 1, b"original-statistics")],
        ))
        .unwrap();
    fixture.session.receiving_port().accept(decoded).unwrap();
    {
        let mut recorded = fixture.recorded.lock().unwrap();
        recorded.row_change = Some(Some(ConnectorWriteRowChange::Delta {
            inserted: 1,
            deleted: 0,
        }));
        recorded.row_change_session = Some(Arc::downgrade(&fixture.session));
    }
    assert_eq!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .unwrap(),
        Some(3)
    );
    let received = fixture
        .session
        .lock_accumulated()
        .unwrap()
        .received
        .clone()
        .unwrap();
    assert_eq!(received.row_count, 1);
    assert_eq!(fixture.received_fragment_count(), 1);
    assert_eq!(
        received.statistics[0].draft().body().as_ref(),
        b"original-statistics"
    );
    assert!(fixture.session.lock_terminal().unwrap().is_none());
    assert_eq!(fixture.recorded.lock().unwrap().decoded_fragments, 1);
    assert!(
        fixture
            .session
            .receive_for_test(DecodedPreparedWriteSet::for_test(1, Vec::new()))
            .is_err()
    );
    assert!(fixture.session.lock_terminal().unwrap().is_none());
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    assert!(
        fixture
            .session
            .prepare_finish_call(request_context())
            .is_err()
    );
    assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
    {
        let input = fixture.session.publication_input.lock().unwrap();
        assert!(Arc::ptr_eq(&received, &input.as_ref().unwrap().received));
    }
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    let recorded = fixture.recorded.lock().unwrap();
    assert_eq!(recorded.decoded_fragments, 1);
    assert_eq!(recorded.row_change_queries, 1);
    assert_eq!(
        recorded.row_change_receiving_address,
        recorded.finish_receiving_address
    );
    assert_eq!(
        recorded.statistics[0].draft().body().as_ref(),
        b"original-statistics"
    );
    assert_eq!(recorded.finish, 1);
}

#[test]
fn received_projection_refusal_or_panic_keeps_original_payload_for_abort() {
    use novarocks_failure_types::SharedFailureCause;
    for panic in [false, true] {
        let fixture = fixture_with_outcome(1, 16, known_committed());
        let target = WriteTargetOrdinal::try_new(0).unwrap();
        fixture
            .session
            .receive_for_test(DecodedPreparedWriteSet::for_test(
                1,
                vec![(target, commit_fragment_bytes())],
            ))
            .unwrap();
        let failure = ConnectorError::from_domain(
            ConnectorErrorKind::ResourceExhausted,
            novarocks_query::statement_error::StatementError::Capacity(
                "original row projection refusal",
            ),
        );
        let original = std::error::Error::source(&failure)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        {
            let mut recorded = fixture.recorded.lock().unwrap();
            recorded.row_change_failure = Some(failure);
            recorded.panic_row_change = panic;
            recorded.row_change_session = Some(Arc::downgrade(&fixture.session));
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            fixture
                .session
                .logical_rows_after_received_write(Some(2), &request_context())
        }));
        if panic {
            assert!(result.is_err());
        } else {
            let failure = result.unwrap().unwrap_err();
            assert_eq!(failure.kind(), ConnectorErrorKind::ResourceExhausted);
            assert_eq!(
                std::error::Error::source(&failure)
                    .unwrap()
                    .downcast_ref::<SharedFailureCause>()
                    .unwrap(),
                &original
            );
        }
        let received = fixture
            .session
            .lock_accumulated()
            .unwrap()
            .received
            .clone()
            .unwrap();
        assert_eq!(received.row_count, 1);
        assert_eq!(fixture.received_fragment_count(), 1);
        assert!(fixture.session.lock_terminal().unwrap().is_none());
        let mut call = fixture
            .session
            .prepare_abort_call(request_context())
            .unwrap();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(call.poll_completed(&mut cx).is_ready());
        assert_eq!(fixture.recorded.lock().unwrap().row_change_queries, 1);
        assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
        assert_eq!(fixture.received_fragment_count(), 1);
    }
}

#[test]
fn received_input_validation_refusal_moves_no_original_inventory() {
    let (_control, _root, binding, _capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    let fixture = fixture_with_statistics(1);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    fixture
        .session
        .receive_for_test(
            DecodedPreparedWriteSet::for_test_with_statistics(
                1,
                vec![(target, commit_fragment_bytes())],
                vec![statistics_artifact(0, 1, b"retained-statistics")],
            )
            .with_test_capacity(&binding),
        )
        .unwrap();
    let original_address = fixture.with_received_fragments(|fragments| fragments.as_ptr() as usize);
    let foreign = WriteTargetOrdinal::try_new(1).unwrap();
    let key = *uuid::Uuid::now_v7().as_bytes();
    let query = ConnectorWriteQueryIdentity::try_new(key, 1, key).unwrap();
    let control = fixture.session.write_stack_pin.session();
    let commit = fixture.session.plan.commit_session();
    control
        .begin_write_query(commit, &query, &[target], None, None)
        .unwrap();
    let fragment = fixture
        .fake_adapter()
        .wrap_commit_fragment(FakeFragment(0, None));
    let author = novarocks_query::internal_result_cpu::InternalResultRetention::try_new(&binding)
        .unwrap()
        .try_spi_guard()
        .unwrap();
    let failure = control
        .arrive_write_fragments(commit, &query, vec![(foreign, fragment)], &author)
        .unwrap_err();
    assert_eq!(failure.kind(), ConnectorErrorKind::InvalidRequest);
    let union = fixture.session.lock_accumulated().unwrap();
    assert!(union.received.is_none());
    assert_eq!(
        fixture.with_received_fragments(|fragments| fragments.as_ptr() as usize),
        original_address
    );
    assert_eq!(fixture.received_fragment_count(), 1);
    assert_eq!(
        union.statistics[0].draft().body().as_ref(),
        b"retained-statistics"
    );
    assert!(union.retention.is_some());
    assert_eq!(union.rows.get(), 1);
    assert_eq!(fixture.recorded.lock().unwrap().row_change_queries, 0);
}

#[test]
fn unknown_publication_retains_the_same_projected_packet() {
    let fixture = fixture_with_outcome(1, 16, commit_unknown());
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(
            1,
            vec![(target, commit_fragment_bytes())],
        ))
        .unwrap();
    fixture.recorded.lock().unwrap().row_change = Some(None);
    assert_eq!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .unwrap(),
        None
    );
    let original = fixture
        .session
        .lock_accumulated()
        .unwrap()
        .received
        .clone()
        .unwrap();
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    assert!(matches!(call.outcome(), Some(Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::CommitUnknown { .. }))));
    assert!(call.retains_original_unknown());
    assert!(Arc::ptr_eq(
        &original,
        fixture
            .session
            .lock_accumulated()
            .unwrap()
            .received
            .as_ref()
            .unwrap()
    ));
    assert_eq!(fixture.received_fragment_count(), 1);
    assert_eq!(fixture.recorded.lock().unwrap().decoded_fragments, 1);
    assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    assert!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .is_err()
    );
    assert_eq!(fixture.recorded.lock().unwrap().row_change_queries, 1);
}

#[test]
fn received_packet_and_last_buffer_alias_keep_only_the_original_receipts() {
    let (_control, root, legacy_binding, capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    drop(legacy_binding);
    let binding = novarocks_query::admitted_query_context::QueryResultCapacityBinding::preparation(
        &root.statement,
    )
    .unwrap();
    let observed = binding.window_alias();
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    let fixture = fixture_with_outcome(1, 16, known_committed());
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let encoded = commit_fragment_bytes();
    let encoded_bytes = encoded.len() as u64;
    fixture.recorded.lock().unwrap().retain_decoded_payload = true;
    fixture
        .session
        .receive_for_test(
            DecodedPreparedWriteSet::for_test(1, vec![(target, encoded)])
                .with_test_capacity(&binding),
        )
        .unwrap();
    // The canonical backing exited. Its one real outer copy remains in
    // the Connector's actual Bytes, together with only that copy's receipt.
    assert_eq!(observed.retained_payload_bytes(), encoded_bytes);
    fixture.recorded.lock().unwrap().row_change = Some(None);
    assert_eq!(
        fixture
            .session
            .logical_rows_after_received_write(Some(2), &request_context())
            .unwrap(),
        None
    );
    let received = fixture
        .session
        .lock_accumulated()
        .unwrap()
        .received
        .clone()
        .unwrap();
    let payload = fixture
        .recorded
        .lock()
        .unwrap()
        .row_change_payload
        .take()
        .unwrap();
    drop(binding);
    root.statement.settle();

    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    let weak = Arc::downgrade(&fixture.session);
    drop(fixture);
    assert!(weak.upgrade().is_none());
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    drop(received);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    assert_eq!(observed.retained_payload_bytes(), encoded_bytes);
    drop(payload);
    assert_eq!(observed.retained_payload_bytes(), 0);
}

#[test]
fn ordinary_begin_finishes_without_an_application_publication() {
    let fixture = fixture_with_statistics(1);

    let _ = fixture
        .session
        .publish_prepared_for_test(empty_prepared(), request_context());

    assert_eq!(
        fixture.recorded.lock().expect("recorded").publication,
        Some(ConnectorWriteFinishPublication::None)
    );
}

#[test]
fn finish_sends_the_exact_application_publication_frozen_at_begin() {
    let (declaration, publication) = application_document_publication();
    let expected = ConnectorWriteFinishPublication::KeyedDocuments(publication.clone());
    let fixture = fixture_with_outcome_and_publication(
        1,
        16,
        known_committed(),
        Some((declaration, publication)),
    );

    fixture
        .session
        .publish_prepared_for_test(empty_prepared(), request_context())
        .expect("finish");

    assert_eq!(
        fixture.recorded.lock().expect("recorded").publication,
        Some(expected)
    );
}

#[tokio::test]
async fn pending_document_async_begin_retains_exact_declaration_and_one_late_bind() {
    struct BindingOnlyControl(LocalConnectorBindingKey);
    impl LegacyWriteControl for BindingOnlyControl {
        fn binding_key(&self) -> &LocalConnectorBindingKey {
            &self.0
        }
    }
    let (declaration, publication) = application_document_publication();
    let expected = ConnectorWriteFinishPublication::KeyedDocuments(publication.clone());
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let key = write_stack_pin.session().binding_key().clone();
    let write_lease =
        novarocks_connector_api::connector::ConnectorWrite::new_with_control_runtime_id(
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            key.clone(),
            Arc::new(BindingOnlyControl(key)),
            || {},
        )
        .unwrap()
        .with_catalog_properties(catalog_properties())
        .unwrap();
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let session = begin_connector_application_document_write_session_pending_async_in(
        write_stack_pin,
        &write_lease,
        application_document_begin_request(declaration.clone()),
        &receiving,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(
        &session,
        original.lock().unwrap().as_ref().unwrap()
    ));
    assert!(Arc::ptr_eq(&session, &receiving.session().unwrap()));
    assert_eq!(
        session.pending_publication_declaration().unwrap(),
        declaration
    );
    assert!(!session.metadata_only_publication);
    assert!(session.publish_for_test(request_context()).is_err());
    assert_eq!(recorded.lock().unwrap().finish, 0);
    session.receive_for_test(empty_prepared()).unwrap();
    session
        .bind_keyed_document_publication(publication.clone())
        .unwrap();
    assert!(
        session
            .bind_keyed_document_publication(publication)
            .is_err()
    );
    session.publish_for_test(request_context()).unwrap();
    let recorded = recorded.lock().unwrap();
    assert_eq!(recorded.begin, 1);
    assert_eq!(recorded.begin_async, 1);
    assert_eq!(recorded.begin_future_drops, 1);
    assert_eq!(recorded.begin_declaration, Some(declaration));
    assert_eq!(recorded.finish, 1);
    assert_eq!(recorded.publication, Some(expected));
    assert!(receiving.local_health_failure().is_none());
}

#[tokio::test]
async fn pending_document_async_metadata_only_permission_comes_from_the_declaration() {
    let (declaration, publication) = application_document_publication_for(
        novarocks_connector_api::connector::ConnectorManagedPublicationTechnique::MetadataOnly,
    );
    let expected = ConnectorWriteFinishPublication::KeyedDocuments(publication.clone());
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let mut request = application_document_begin_request(declaration.clone());
    request.intent = novarocks_connector_api::connector::ConnectorWriteIntent::Append;
    let session = ConnectorWriteSession::begin_pending_application_document_publication_async_in(
        write_stack_pin,
        catalog_properties(),
        request,
        &receiving,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(
        &session,
        original.lock().unwrap().as_ref().unwrap()
    ));
    assert_eq!(
        session.pending_publication_declaration().unwrap(),
        declaration
    );
    assert!(session.metadata_only_publication);
    assert!(session.publish_for_test(request_context()).is_err());
    assert_eq!(
        recorded.lock().unwrap().finish,
        0,
        "pending declaration is not a bound publication"
    );
    session
        .bind_keyed_document_publication(publication)
        .unwrap();
    session.publish_for_test(request_context()).unwrap();
    let recorded = recorded.lock().unwrap();
    assert_eq!(recorded.begin_async, 1);
    assert_eq!(recorded.begin_declaration, Some(declaration));
    assert_eq!(recorded.finish, 1);
    assert_eq!(recorded.finish_rows, 0);
    assert_eq!(recorded.publication, Some(expected));
}

#[test]
fn pending_document_async_drop_panic_retains_plan_input_and_exact_declaration() {
    let (declaration, _) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    recorded.lock().unwrap().panic_begin_future_drop = true;
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let mut borrowed = Box::pin(
        ConnectorWriteSession::begin_pending_application_document_publication_async_in(
            write_stack_pin,
            catalog_properties(),
            application_document_begin_request(declaration.clone()),
            &receiving,
        ),
    );
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            std::future::Future::poll(borrowed.as_mut(), &mut cx)
        }))
        .is_err()
    );
    assert!(receiving.retains_plan());
    assert!(receiving.retains_input());
    assert!(receiving.retains_pending_declaration(&declaration));
    assert!(receiving.local_health_failure().is_some());
    assert!(receiving.completed_result().is_err());
    assert!(receiving.session().is_none());
    assert!(original.lock().unwrap().is_none());
    let recorded = recorded.lock().unwrap();
    assert_eq!(recorded.begin, 1);
    assert_eq!(recorded.begin_async, 1);
    assert_eq!(recorded.begin_future_drops, 1);
    assert_eq!(recorded.begin_declaration, Some(declaration));
    assert_eq!(recorded.finish, 0);
}

#[tokio::test]
async fn async_document_and_ordinary_entries_reject_the_other_flavor_before_begin() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let receiving = WriteBeginReceiving::new(Arc::new(Mutex::new(None)));
    let failure = ConnectorWriteSession::begin_pending_application_document_publication_async_in(
        write_stack_pin,
        catalog_properties(),
        begin_request(),
        &receiving,
    )
    .await
    .err()
    .expect("ordinary request cannot acquire an application-document session");
    assert_eq!(failure.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(recorded.lock().unwrap().begin, 0);
    assert_eq!(recorded.lock().unwrap().begin_async, 0);
    assert!(receiving.session().is_none());
    assert!(!receiving.retains_input());

    let (declaration, _) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let receiving = WriteBeginReceiving::new(Arc::new(Mutex::new(None)));
    let failure = ConnectorWriteSession::begin_async_in(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
        &receiving,
    )
    .await
    .err()
    .expect("ordinary async entry cannot erase an application-document declaration");
    assert_eq!(failure.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(recorded.lock().unwrap().begin, 0);
    assert_eq!(recorded.lock().unwrap().begin_async, 0);
    assert!(receiving.session().is_none());
}

#[test]
fn pending_application_publication_binds_once_after_execution_and_reaches_finish() {
    let (declaration, publication) = application_document_publication();
    let expected = ConnectorWriteFinishPublication::KeyedDocuments(publication.clone());
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let session = begin_pending_for_test(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
    )
    .expect("begin pending application-document publication");

    session
        .receive_for_test(empty_prepared())
        .expect("execution result");
    session
        .bind_keyed_document_publication(publication)
        .expect("bind exact publication");
    session
        .publish_for_test(request_context())
        .expect("finish bound publication");

    let recorded = recorded.lock().expect("recorded");
    assert_eq!(recorded.begin, 1);
    assert_eq!(recorded.finish, 1);
    assert_eq!(recorded.publication, Some(expected));
}

#[test]
fn pending_application_publication_refuses_finish_before_connector_invocation() {
    let (declaration, publication) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let session = begin_pending_for_test(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
    )
    .expect("begin pending application-document publication");

    let error = session
        .publish_prepared_for_test(empty_prepared(), request_context())
        .expect_err("pending publication must not finish");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(session.finish_invocations(), 0);
    assert_eq!(recorded.lock().expect("recorded").finish, 0);

    session
        .bind_keyed_document_publication(publication)
        .expect("failed finish must leave publication bindable");
    session
        .publish_for_test(request_context())
        .expect("finish after bind");
    assert_eq!(recorded.lock().expect("recorded").finish, 1);
}

#[test]
#[cfg(test)]
fn application_document_publication_rejects_a_second_bind() {
    let (declaration, publication) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let session = begin_pending_for_test(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
    )
    .expect("begin pending application-document publication");

    session
        .bind_keyed_document_publication(publication.clone())
        .expect("first bind");
    let error = session
        .bind_keyed_document_publication(publication)
        .expect_err("second bind must be rejected");

    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(recorded.lock().expect("recorded").finish, 0);
}

#[test]
fn pending_application_publication_rejects_a_mismatched_bind() {
    let (declaration, publication) = application_document_publication();
    let (_, other_publication) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let session = begin_pending_for_test(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
    )
    .expect("begin pending application-document publication");

    let error = session
        .bind_keyed_document_publication(other_publication)
        .expect_err("mismatched publication must be rejected");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(recorded.lock().expect("recorded").finish, 0);

    session
        .bind_keyed_document_publication(publication)
        .expect("mismatched bind must leave the exact bind available");
}

#[test]
fn ordinary_write_session_rejects_application_document_bind() {
    let (_, publication) = application_document_publication();
    let fixture = fixture(1, 16);

    let error = fixture
        .session
        .bind_keyed_document_publication(publication)
        .expect_err("ordinary write must reject document publication");

    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(fixture.recorded.lock().expect("recorded").finish, 0);
}

#[test]
fn ordinary_begin_rejects_an_application_document_flavor_before_connector_begin() {
    let (declaration, _) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());

    let error = begin_for_test(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
    )
    .err()
    .expect("application-document flavor must use the exact publication entrypoint");

    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    let recorded = recorded.lock().expect("recorded");
    assert_eq!(recorded.begin, 0);
    assert_eq!(recorded.finish, 0);
}

#[test]
fn application_document_begin_rejects_an_ordinary_flavor_before_connector_begin() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());

    let error = begin_pending_for_test(write_stack_pin, catalog_properties(), begin_request())
        .err()
        .expect("publication intent must require an application-document flavor");

    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    let recorded = recorded.lock().expect("recorded");
    assert_eq!(recorded.begin, 0);
    assert_eq!(recorded.finish, 0);
}

#[test]
fn pending_application_document_begin_rejects_an_ordinary_flavor_before_connector_begin() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());

    let error = begin_pending_for_test(write_stack_pin, catalog_properties(), begin_request())
        .err()
        .expect("pending publication requires an application-document flavor");

    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    let recorded = recorded.lock().expect("recorded");
    assert_eq!(recorded.begin, 0);
    assert_eq!(recorded.finish, 0);
}

#[test]
fn application_document_pending_bind_rejects_a_mismatched_intent_without_finishing() {
    let (declaration, publication) = application_document_publication();
    let (_, other_publication) = application_document_publication();
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let session = begin_pending_for_test(
        write_stack_pin,
        catalog_properties(),
        application_document_begin_request(declaration),
    )
    .unwrap();
    let error = session
        .bind_keyed_document_publication(other_publication)
        .expect_err("publication intent must match the exact begin declaration");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(recorded.lock().expect("recorded").begin, 1);
    assert_eq!(recorded.lock().expect("recorded").finish, 0);
    session
        .bind_keyed_document_publication(publication)
        .expect("mismatched intent leaves the exact bind available");
}

pub fn refusing_writer() -> (Fixture, novarocks_connector_types::ConnectorCodecError) {
    use novarocks_connector_types::{
        ConnectorCodecError, ConnectorDecodeLedger, ConnectorDecodeLimits, ConnectorFieldPath,
    };

    struct RefusingEncoder(ConnectorCodecError);
    impl ConnectorWriteHandleWireEncoder for RefusingEncoder {
        fn owner(&self) -> &str {
            "fake"
        }
        fn encode_writer_handle_payload(
            &self,
            _handle: &ConnectorWriterHandle,
        ) -> Result<ConnectorEncodedPayload, ConnectorCodecError> {
            Err(self.0.clone())
        }
    }

    let mut ledger =
        ConnectorDecodeLedger::new(ConnectorDecodeLimits::try_new(8, 8, 8, 8, 8).unwrap());
    ledger.charge_raw(7).unwrap();
    let original = ConnectorCodecError::from_domain(
        ConnectorFieldPath::root("writer"),
        ledger.charge_raw(2).unwrap_err(),
    );
    let (write_stack_pin, recorded) = unopened_fixture_with_encoder(
        1,
        known_committed(),
        Arc::new(RefusingEncoder(original.clone())),
    );
    let session = begin_for_test(write_stack_pin, catalog_properties(), begin_request()).unwrap();
    (Fixture { session, recorded }, original)
}

#[test]
fn session_encoding_retains_the_original_codec_cause() {
    use novarocks_connector_types::ConnectorCodecError;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};
    let (Fixture { session, recorded }, original) = refusing_writer();
    let fact = original.failure_fact();
    for _ in 0..2 {
        let error = &session
            .writer_payload(session.targets()[0].ordinal())
            .expect_err("actual connector encoder refuses the payload");
        assert_eq!(error.failure_fact(), fact);
        let mut source: &(dyn std::error::Error + 'static) = error;
        loop {
            if let Some(codec) = source.downcast_ref::<ConnectorCodecError>() {
                assert_eq!(codec, &original);
                let cause = std::error::Error::source(codec)
                    .unwrap()
                    .downcast_ref::<SharedFailureCause>()
                    .unwrap();
                let expected = std::error::Error::source(&original)
                    .unwrap()
                    .downcast_ref::<SharedFailureCause>()
                    .unwrap();
                assert_eq!(cause, expected);
                break;
            }
            source = source.source().expect("retain the concrete original codec");
        }
    }
    session
        .abort_for_test(request_context())
        .expect("abort the same unstarted write session");
    assert_eq!(recorded.lock().unwrap().abort, 1);
}

#[test]
fn concurrent_plan_and_package_requests_encode_only_the_written_target() {
    struct CountingEncoder {
        calls: [AtomicUsize; 2],
        slice: bytes::Bytes,
    }
    impl ConnectorWriteHandleWireEncoder for CountingEncoder {
        fn owner(&self) -> &str {
            "fake"
        }
        fn encode_writer_handle_payload(
            &self,
            handle: &ConnectorWriterHandle,
        ) -> Result<ConnectorEncodedPayload, novarocks_connector_types::ConnectorCodecError>
        {
            let target = adapter().writer_handle(handle).unwrap().0;
            self.calls[target as usize].fetch_add(1, Ordering::SeqCst);
            Ok(encoded_payload(
                ConnectorCodecCategory::WriteHandle,
                self.slice.clone(),
            ))
        }
    }
    let encoder = Arc::new(CountingEncoder {
        calls: Default::default(),
        slice: bytes::Bytes::from(vec![3; 8 << 20]).slice(4..24),
    });
    let (pin, _) = unopened_fixture_with_encoder(2, known_committed(), encoder.clone());
    let session = begin_for_test(pin, catalog_properties(), begin_request()).unwrap();
    let targets = session.expected_targets();
    assert_eq!(targets.iter().map(|n| n.get()).collect::<Vec<_>>(), [0, 1]);
    let payload = std::thread::scope(|scope| {
        let plan = scope.spawn(|| session.writer_payload(targets[1]).unwrap());
        let recipe = session.writer_payload(targets[1]).unwrap();
        assert!(Arc::ptr_eq(&plan.join().unwrap(), &recipe));
        recipe
    });
    assert_eq!(payload.payload(), &encoder.slice);
    assert_ne!(payload.payload().as_ptr(), encoder.slice.as_ptr());
    assert_eq!(encoder.calls[0].load(Ordering::SeqCst), 0);
    assert_eq!(encoder.calls[1].load(Ordering::SeqCst), 1);
    let first = session.writer_payload(targets[0]).unwrap();
    assert_eq!(first, payload);
    assert!(!Arc::ptr_eq(&first, &payload));
    assert_eq!(encoder.calls[0].load(Ordering::SeqCst), 1);
    session.abort_for_test(request_context()).unwrap();
}

#[test]
fn distinct_targets_can_each_freeze_an_independent_large_recipe() {
    let fixture = fixture(5, 13 << 20);
    for target in fixture.session.targets() {
        let payload = fixture.session.writer_payload(target.ordinal()).unwrap();
        let draft = novarocks_connector_types::ConnectorWriteRecipeDraft::try_new(
            target.handle().binding().clone(),
            payload.clone(),
            target.input().clone(),
        )
        .unwrap();
        assert_eq!(draft.payload().payload().len(), 13 << 20);
        assert!(Arc::ptr_eq(draft.payload(), &payload));
    }
    fixture.session.abort_for_test(request_context()).unwrap();
}

#[test]
fn a_session_reaches_exactly_one_terminal_decision() {
    let fixture = fixture(1, 16);
    assert_eq!(fixture.session.finish_invocations(), 0);

    let prepared = empty_prepared();
    let _ = fixture
        .session
        .publish_prepared_for_test(prepared, request_context());
    assert_eq!(fixture.session.finish_invocations(), 1);
    assert_eq!(fixture.recorded.lock().expect("recorded").finish, 1);

    // A second, different decision is refused, and the connector is not
    // asked again.
    let error = fixture
        .session
        .abort_for_test(request_context())
        .expect_err("abort after commit");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(fixture.recorded.lock().expect("recorded").abort, 0);
}

/// The coordinator half of the write, composed the way production composes
/// it: begin, seal the recipes into the plan, read the root result back,
/// gate on both facts, commit.
///
/// Each piece has its own tests; this one exists because they have to fit
/// together, and a mismatch between them -- a target the encoder cannot
/// find, a relation the decoder cannot read, a set the session refuses --
/// is exactly the kind of defect no single unit test can see.
#[test]
fn computation_receiving_decodes_once_and_retains_original_window_until_commit() {
    let (_control, root, binding, capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    let fixture = fixture(1, 16);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let encoded = commit_fragment_bytes();
    let encoded_bytes = encoded.len() as u64;
    let prepared =
        DecodedPreparedWriteSet::for_test(7, vec![(target, encoded)]).with_test_capacity(&binding);
    let original_window = binding.window_alias();
    assert_eq!(original_window.retained_payload_bytes(), encoded_bytes);
    let decoded = fixture
        .session
        .computation_decode(&[target])
        .unwrap()
        .interpret(prepared)
        .unwrap();
    // FakeDecoder retains no original payload alias. Both its temporary
    // decode copy and the now-destroyed canonical backing have exited.
    assert_eq!(original_window.retained_payload_bytes(), 0);
    drop(original_window);
    assert_eq!(fixture.recorded.lock().unwrap().decoded_fragments, 1);
    assert_eq!(fixture.session.finish_invocations(), 0);
    let accepted = fixture.session.receiving_port().accept(decoded).unwrap();
    assert!(accepted.belongs_to(&fixture.session));
    assert_eq!(accepted.row_count(), 7);
    assert!(!accepted.is_empty());
    drop(binding);
    root.statement.settle();

    assert_eq!(capacity.snapshot().held_positions[2], 1);
    let _ = fixture.session.publish_for_test(request_context()).unwrap();
    assert_eq!(
        fixture.recorded.lock().unwrap().decoded_fragments,
        1,
        "publication cannot decode again"
    );
    assert_eq!(fixture.session.finish_invocations(), 1);
    drop(fixture);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}

#[test]
fn computation_receiving_rejects_a_different_original_session_before_union_mutation() {
    let first = fixture(1, 16);
    let second = fixture(1, 16);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let decoded = first
        .session
        .computation_decode(&[target])
        .unwrap()
        .interpret(DecodedPreparedWriteSet::for_test(
            7,
            vec![(target, commit_fragment_bytes())],
        ))
        .unwrap();
    assert!(second.session.receiving_port().accept(decoded).is_err());
    assert_eq!(second.session.accumulated_row_count().unwrap(), 0);
    assert_eq!(second.session.finish_invocations(), 0);
}

#[test]
fn the_coordinator_write_path_composes_from_begin_to_commit() {
    let fixture = fixture_with_outcome(
        1,
        16,
        ExternalMutationOutcome::KnownUncommitted {
            failure: novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unavailable,
                "scripted",
            ),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        },
    );

    let target = fixture.session.sole_target().unwrap();
    assert_eq!(target.ordinal().get(), 0);
    fixture.session.writer_payload(target.ordinal()).unwrap();

    // 2. The backends report their fragments through the root relation.
    //    Round-trip a canonical outer fragment envelope so the decoder is
    //    exercised against bytes a producer could emit.
    let fragment_bytes = commit_fragment_bytes();
    let prepared = DecodedPreparedWriteSet::for_test(
        7,
        vec![(
            WriteTargetOrdinal::try_new(0).expect("ordinal"),
            fragment_bytes,
        )],
    );

    // 3. The same session interprets and accepts this exact generation;
    //    Task readiness belongs to the registered consumer component tests.
    let decoded = fixture
        .session
        .computation_decode(&[WriteTargetOrdinal::try_new(0).expect("ordinal")])
        .unwrap()
        .interpret(prepared)
        .unwrap();
    let accepted = fixture.session.receiving_port().accept(decoded).unwrap();
    assert!(accepted.belongs_to(&fixture.session));
    assert_eq!(accepted.row_count(), 7);
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    let mut outcome = None;
    call.take_outcome_in(&mut outcome).unwrap();
    let outcome = outcome.unwrap().expect("finish reaches the connector");
    assert!(matches!(
        outcome,
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownUncommitted { .. }
    ));
    assert_eq!(fixture.session.finish_invocations(), 1);
}

/// A distributed rewrite can drive several
/// queries against one session and commit once. Each query's set is
/// complete for its own graph; the statement commits their union.
#[test]
fn write_union_reuses_one_exact_window_and_rejects_foreign_admission() {
    let (_control, root, binding, capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    let (_foreign_control, foreign_root, foreign_binding, foreign_capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    let fixture = fixture(1, 16);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    for path in ["s3://b/a.parquet", "s3://b/b.parquet"] {
        fixture
            .session
            .receive_for_test(
                DecodedPreparedWriteSet::for_test(4, vec![(target, fragment_bytes(path))])
                    .with_test_capacity(&binding),
            )
            .unwrap();
    }
    let error = fixture
        .session
        .receive_for_test(
            DecodedPreparedWriteSet::for_test(
                4,
                vec![(target, fragment_bytes("s3://b/c.parquet"))],
            )
            .with_test_capacity(&foreign_binding),
        )
        .unwrap_err();
    assert!(error.to_string().contains("allowance"));
    assert_eq!(fixture.session.accumulated_row_count().unwrap(), 8);
    drop(foreign_binding);
    foreign_root.statement.settle();

    assert_eq!(foreign_capacity.snapshot().held_positions, [0; 4]);
    drop(binding);
    root.statement.settle();

    assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
    let _ = fixture.session.publish_for_test(request_context());
    assert_eq!(fixture.session.finish_invocations(), 1);
    drop(fixture);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}

#[test]
fn a_session_commits_the_union_of_every_query_it_drove() {
    let fixture = fixture(1, 16);
    let target = WriteTargetOrdinal::try_new(0).expect("ordinal");

    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(
            4,
            vec![(target, fragment_bytes("s3://b/a.parquet"))],
        ))
        .expect("first query");
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(
            6,
            vec![
                (target, fragment_bytes("s3://b/b.parquet")),
                (target, fragment_bytes("s3://b/c.parquet")),
            ],
        ))
        .expect("second query");

    assert_eq!(
        fixture
            .session
            .accumulated_row_count()
            .expect("accumulated rows"),
        10
    );
    assert_eq!(fixture.session.finish_invocations(), 0);

    let _ = fixture.session.publish_for_test(request_context());
    // One commit for the whole statement, not one per query.
    assert_eq!(fixture.session.finish_invocations(), 1);
    let recorded = fixture.recorded.lock().expect("recorded");
    assert_eq!(recorded.finish, 1);
    assert_eq!(recorded.finish_rows, 10);
    assert_eq!(recorded.finish_fragments, 3);
    assert_eq!(recorded.write_confirmations, 2);
    assert_ne!(
        recorded.received_query_registrations[0].0,
        recorded.received_query_registrations[1].0
    );
}

#[test]
fn finish_callback_retains_fragment_only_capacity_after_root_logical_exit() {
    let (_control, root, binding, capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    let fixture = fixture(1, 1);
    fixture.recorded.lock().unwrap().expected_finish_capacity = Some(capacity.clone());
    fixture
        .session
        .receive_for_test(
            DecodedPreparedWriteSet::for_test(
                7,
                vec![(
                    WriteTargetOrdinal::try_new(0).unwrap(),
                    commit_fragment_bytes(),
                )],
            )
            .with_test_capacity(&binding),
        )
        .expect("accumulate admitted fragments");
    drop(binding);
    root.statement.settle();
    assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
    fixture
        .session
        .publish_for_test(request_context())
        .expect("connector callback returned");
    assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    drop(fixture);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}

#[test]
fn statistics_artifacts_follow_the_prepared_set_into_the_single_commit() {
    let fixture = fixture_with_statistics(2);
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test_with_statistics(
            4,
            Vec::new(),
            vec![statistics_artifact(0, 1, b"zero")],
        ))
        .expect("first query statistics");
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test_with_statistics(
            6,
            Vec::new(),
            vec![statistics_artifact(1, 2, b"one")],
        ))
        .expect("second query statistics");

    let _ = fixture.session.publish_for_test(request_context());
    let recorded = fixture.recorded.lock().expect("recorded");
    assert_eq!(recorded.finish, 1);
    assert_eq!(recorded.statistics.len(), 2);
    assert_eq!(recorded.statistics[0].target().get(), 0);
    assert_eq!(recorded.statistics[0].draft().body().as_ref(), b"zero");
    assert_eq!(recorded.statistics[1].target().get(), 1);
    assert_eq!(recorded.statistics[1].draft().body().as_ref(), b"one");
}

// Exercise the session's cross-computation identity set, before Iceberg unions bodies.
#[test]
fn statistics_on_the_same_field_are_unique_within_each_target_across_computations() {
    let fixture = fixture_with_statistics_fields(vec![Some(7), None, None, None, None, Some(7)]);
    let receive = |target, body| {
        fixture
            .session
            .receive_for_test(DecodedPreparedWriteSet::for_test_with_statistics(
                2,
                Vec::new(),
                vec![statistics_artifact(target, 7, body)],
            ))
    };
    receive(0, b"first").unwrap();
    let duplicate = receive(0, b"duplicate").unwrap_err();
    assert_eq!(duplicate.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(fixture.session.accumulated_row_count().unwrap(), 2);
    assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
    receive(5, b"second").unwrap();
    let _ = fixture.session.publish_for_test(request_context());
    let recorded = fixture.recorded.lock().unwrap();
    assert_eq!(recorded.finish, 1);
    assert_eq!(recorded.finish_rows, 4);
    assert_eq!(recorded.statistics.len(), 2);
    for (artifact, (target, body)) in recorded
        .statistics
        .iter()
        .zip([(0, b"first".as_slice()), (5, b"second".as_slice())])
    {
        assert_eq!(artifact.target().get(), target);
        assert_eq!(artifact.draft().identity().input_fields(), &[7]);
        assert_eq!(artifact.draft().body().as_ref(), body);
    }
}

#[test]
fn rejecting_an_unknown_statistics_artifact_is_transactional() {
    let fixture = fixture_with_statistics(1);
    let error = fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test_with_statistics(
            9,
            Vec::new(),
            vec![statistics_artifact(0, 99, b"foreign")],
        ))
        .expect_err("foreign artifact identity");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        fixture
            .session
            .accumulated_row_count()
            .expect("unchanged row count"),
        0
    );

    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test_with_statistics(
            3,
            Vec::new(),
            vec![statistics_artifact(0, 1, b"valid")],
        ))
        .expect("valid set after rejection");
    let _ = fixture.session.publish_for_test(request_context());
    let recorded = fixture.recorded.lock().expect("recorded");
    assert_eq!(recorded.statistics.len(), 1);
    assert_eq!(recorded.statistics[0].draft().body().as_ref(), b"valid");
}

#[test]
fn a_set_arriving_after_the_terminal_decision_is_refused() {
    let fixture = fixture(1, 16);
    let _ = fixture
        .session
        .publish_prepared_for_test(empty_prepared(), request_context());
    let error = fixture
        .session
        .receive_for_test(empty_prepared())
        .expect_err("accumulate after terminal");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(fixture.session.finish_invocations(), 1);
}

#[test]
fn reconcile_is_unreachable_until_a_commit_reported_an_unknown_outcome() {
    let fixture = fixture(1, 16);
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let error = call
        .start_reconciliation(evidence(), request_context())
        .expect_err("nothing to reconcile");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(fixture.recorded.lock().expect("recorded").reconcile, 0);
}

/// The commit happens after the lifecycle attempt finalizes -- that is the
/// whole reason the capability is retained rather than read from the live
/// attempt. A session that took the hold commits through storage the
/// attempt no longer serves; on a vended-credential deployment, a session
/// that took no hold would have watched the credential leases be cleared at
/// finalization and then reached the object store with nothing to
/// authenticate.
#[test]
fn a_commit_after_finalization_still_resolves_vended_storage() {
    let fixture = fixture_with_outcome(1, 16, known_committed());
    let accounting = finalize_attempt_retaining_terminal_storage(&fixture.session);

    // The outstanding hold is what kept the leases alive across finalize.
    assert_eq!(accounting.holds(), 1);
    assert!(!accounting.leases_cleared());

    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(7, Vec::new()))
        .unwrap();
    let outcome = fixture
        .session
        .publish_for_test(request_context())
        .expect("finish");
    assert!(matches!(
        outcome,
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }
    ));
    assert_eq!(fixture.recorded.lock().unwrap().finish_rows, 7);
    assert_eq!(
        fixture.recorded.lock().expect("recorded").terminal_storage,
        Some(Ok(TABLE_PREFIX.to_string()))
    );
    // The original publication input still belongs to the Session. Retire
    // that real holder before observing the final credential release.
    drop(fixture);
    assert_eq!(accounting.holds(), 0);
    assert!(accounting.leases_cleared());
}

/// A staged CTAS has two terminal actions: sealing the writer receipt, then
/// publishing the catalog-side create. The latter still writes manifests
/// and metadata, so sealing must transfer (not release) the capability.
#[test]
fn a_following_terminal_action_keeps_vended_storage_until_its_context_drops() {
    let fixture = fixture_with_outcome(1, 16, known_committed());
    let accounting = finalize_attempt_retaining_terminal_storage(&fixture.session);
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(7, Vec::new()))
        .unwrap();
    // The scripted Connector returns this same retained capability through
    // its real finalization getter; a following context is not an effect.
    let connector_context = fixture.session.terminal_context(request_context()).unwrap();
    fixture.recorded.lock().unwrap().finalization_context = Some(Ok(Some(connector_context)));
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .expect("seal write");
    let completed = drain_call_for_test(&mut call).unwrap();
    assert!(matches!(completed, novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }));
    let terminal_context = call
        .existing_finalization_context()
        .unwrap()
        .expect("actual Connector finalization context")
        .clone();
    assert_eq!(
        fixture.recorded.lock().unwrap().finalization_context_reads,
        1
    );
    assert_eq!(fixture.recorded.lock().unwrap().finish_rows, 7);
    drop(call);
    let connector_context = {
        let mut recorded = fixture.recorded.lock().unwrap();
        recorded.finalization_context.take()
    };
    drop(connector_context);
    // Leave the following context as the actual last capability holder.
    drop(fixture);
    assert_eq!(
        probe_vended_storage(&terminal_context),
        Ok(TABLE_PREFIX.to_string())
    );
    assert_eq!(accounting.holds(), 1);
    assert!(!accounting.leases_cleared());
    drop(terminal_context);
    assert_eq!(accounting.holds(), 0);
    assert!(accounting.leases_cleared());
}

#[test]
fn an_implicit_empty_seal_reaches_an_invisible_staged_create() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let mut request = begin_request();
    request.flavor =
        novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::StagedCreate(
            novarocks_connector_types::ConnectorTableHandle::try_new(
                catalog_handle().catalog_name().clone(),
                bytes::Bytes::from_static(b"invisible-staged-target"),
            )
            .expect("staged target handle"),
        );
    let session =
        begin_for_test(write_stack_pin, catalog_properties(), request).expect("begin staged write");

    let outcome = session
        .publish_for_test(request_context())
        .expect("seal connector-managed empty staged write");

    assert!(matches!(
        outcome,
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }
    ));
    assert_eq!(recorded.lock().unwrap().finish_rows, 0);
    assert_eq!(session.finish_invocations(), 1);
}

/// A commit whose external outcome is unknown is not finished with storage:
/// reconciliation reads the same object store, and it is the only decision
/// still reachable.
#[test]
fn a_commit_with_an_unknown_outcome_keeps_its_capability_for_reconciliation() {
    let fixture = fixture_with_outcome(1, 16, commit_unknown());
    let accounting = finalize_attempt_retaining_terminal_storage(&fixture.session);

    fixture.session.receive_for_test(empty_prepared()).unwrap();
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    futures::executor::block_on(std::future::poll_fn(|cx| call.poll_completed(cx)));
    assert_eq!(
        fixture.recorded.lock().expect("recorded").terminal_storage,
        Some(Ok(TABLE_PREFIX.to_string()))
    );
    assert_eq!(accounting.holds(), 1);
    assert!(!accounting.leases_cleared());

    // Reconciliation reaches the connector with the same capability. This
    // fixture scripts no reconcile outcome, so the session stays
    // reconcilable and keeps holding.
    call.start_reconciliation(evidence(), request_context())
        .unwrap();
    futures::executor::block_on(std::future::poll_fn(|cx| call.poll_completed(cx)));
    assert_eq!(fixture.recorded.lock().expect("recorded").reconcile, 1);
    assert_eq!(
        fixture.recorded.lock().expect("recorded").terminal_storage,
        Some(Ok(TABLE_PREFIX.to_string()))
    );
    assert!(!accounting.leases_cleared());
}

/// An abort is a terminal decision too: the connector may clean up staged
/// objects, and nothing can follow it.
#[test]
fn an_abort_carries_the_capability_and_then_releases_it() {
    let fixture = fixture(1, 16);
    let accounting = finalize_attempt_retaining_terminal_storage(&fixture.session);

    fixture
        .session
        .abort_for_test(request_context())
        .expect("abort");

    assert_eq!(
        fixture.recorded.lock().expect("recorded").terminal_storage,
        Some(Ok(TABLE_PREFIX.to_string()))
    );
    assert_eq!(accounting.holds(), 0);
    assert!(accounting.leases_cleared());
}

/// A query that neither commits nor reconciles must not pin credential
/// material for as long as anything happens to keep a reference to it.
#[test]
fn a_session_that_never_decides_releases_its_hold_when_dropped() {
    let fixture = fixture(1, 16);
    let accounting = finalize_attempt_retaining_terminal_storage(&fixture.session);
    assert!(!accounting.leases_cleared());

    drop(fixture);

    assert_eq!(accounting.holds(), 0);
    assert!(accounting.leases_cleared());
}
#[cfg(test)]
mod begin_context_tests;

#[tokio::test]
async fn async_begin_uses_the_original_session_plan_and_context() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    recorded.lock().unwrap().capture_begin_context = true;
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let session = ConnectorWriteSession::begin_async_in(
        write_stack_pin,
        catalog_properties(),
        begin_request(),
        &receiving,
    )
    .await
    .unwrap();
    assert_eq!(session.targets().len(), 1);
    assert_eq!(recorded.lock().unwrap().begin, 1);
    assert!(recorded.lock().unwrap().begin_context.is_some());
}

#[cfg(test)]
fn publication_fixture() -> Fixture {
    publication_fixture_with_outcome(known_committed())
}

#[cfg(test)]
fn publication_fixture_with_outcome(
    outcome: ExternalMutationOutcome<ConnectorWriteReceipt>,
) -> Fixture {
    let fixture = fixture_with_outcome(1, 16, outcome);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(
            7,
            vec![(target, commit_fragment_bytes())],
        ))
        .unwrap();
    fixture
}

#[test]
fn publication_call_preserves_real_input_and_transfers_only_after_child_drop() {
    let fixture = publication_fixture();
    let weak = Arc::downgrade(&fixture.session);
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    assert_eq!(
        fixture
            .session
            .publication_input
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .received
            .row_count,
        7
    );
    assert_eq!(fixture.received_fragment_count(), 1);
    let mut result = None;
    assert!(call.take_outcome_in(&mut result).is_err());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 1);
    call.take_outcome_in(&mut result).unwrap();
    assert!(matches!(
        result,
        Some(Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }))
    ));
    assert_eq!(fixture.recorded.lock().unwrap().finish_rows, 7);
    let recorded = Arc::clone(&fixture.recorded);
    drop(fixture);
    assert_eq!(recorded.lock().unwrap().source_drops, 0);
    assert!(
        weak.upgrade().is_some(),
        "the original Call still retains its source"
    );
    drop(call);
    assert!(weak.upgrade().is_none());
    assert_eq!(recorded.lock().unwrap().source_drops, 1);
}

#[test]
fn needed_ready_precedes_actual_safe_cleanup_and_preserves_its_success() {
    let fixture = publication_fixture();
    fixture.recorded.lock().unwrap().defer_finish_cleanup = true;
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_needed_ready(&mut cx).is_ready());
    assert_eq!(fixture.recorded.lock().unwrap().cleanup_started, 0);
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 0);
    let mut ready = None;
    call.take_needed_ready_in(&mut ready).unwrap();
    let actual = ready.as_ref().unwrap();
    assert_eq!(
        actual.effect(),
        novarocks_connector_api::connector::ExternalMutationEffect::Applied
    );
    assert_eq!(
        actual.finalization(),
        &novarocks_connector_api::connector::ExternalMutationFinalization::Complete
    );
    assert!(call.poll_retirement(&mut cx).is_pending());
    assert_eq!(fixture.recorded.lock().unwrap().cleanup_started, 1);
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 0);
    let mut duplicate = None;
    assert!(call.take_needed_ready_in(&mut duplicate).is_err());
    {
        let mut recorded = fixture.recorded.lock().unwrap();
        recorded.fail_safe_cleanup = true;
        recorded.allow_cleanup_exit = true;
    }
    assert!(call.poll_retirement(&mut cx).is_ready());
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 1);
    assert_eq!(
        actual.finalization(),
        &novarocks_connector_api::connector::ExternalMutationFinalization::Complete
    );
    let outcome = call.outcome().unwrap().as_ref().unwrap();
    let novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { needed, cleanup } = outcome
    else {
        panic!("actual committed result")
    };
    assert!(Arc::ptr_eq(needed, actual));
    assert_eq!(needed.finalization(), actual.finalization());
    assert!(matches!(
        cleanup,
        novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
            novarocks_connector_api::connector::ExternalMutationFinalization::Failed(_)
        )
    ));
}

#[test]
fn cancelled_close_retains_real_ready_and_continues_same_cleanup_future() {
    let fixture = publication_fixture();
    fixture.recorded.lock().unwrap().defer_finish_cleanup = true;
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    // Close never takes the success but must not deadlock the receiving.
    assert!(call.poll_completed(&mut cx).is_pending());
    assert_eq!(fixture.recorded.lock().unwrap().cleanup_started, 0);
    assert!(call.poll_retirement(&mut cx).is_pending());
    assert_eq!(fixture.recorded.lock().unwrap().cleanup_started, 1);
    fixture.recorded.lock().unwrap().allow_cleanup_exit = true;
    fixture.recorded.lock().unwrap().panic_finish_future_drop = true;
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || call.poll_retirement(&mut cx)
        ))
        .is_err()
    );
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
    );
    assert!(call.retains_unreceived_outcome());
    assert!(call.local_health_failure().is_some());
    assert!(call.poll_retirement(&mut cx).is_pending());
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 1);
}

#[test]
fn exact_reconciliation_has_the_same_needed_ready_cleanup_boundary() {
    let fixture = fixture_with_outcome(1, 16, commit_unknown());
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(
            7,
            vec![(
                WriteTargetOrdinal::try_new(0).unwrap(),
                commit_fragment_bytes(),
            )],
        ))
        .unwrap();
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_needed_ready(&mut cx).is_ready());
    assert!(call.needed_ready().is_none());
    let evidence = match call.outcome().unwrap() {
        Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::CommitUnknown { evidence, .. }) => evidence.clone(),
        _ => panic!("actual original unknown"),
    };
    {
        let mut recorded = fixture.recorded.lock().unwrap();
        recorded.reconcile_committed = true;
        recorded.defer_finish_cleanup = true;
    }
    call.start_reconciliation(evidence.clone(), request_context())
        .unwrap();
    assert!(call.poll_needed_ready(&mut cx).is_ready());
    assert!(call.retains_original_unknown());
    assert_eq!(fixture.recorded.lock().unwrap().cleanup_started, 0);
    let mut ready = None;
    call.take_needed_ready_in(&mut ready).unwrap();
    assert!(call.poll_retirement(&mut cx).is_pending());
    fixture.recorded.lock().unwrap().allow_cleanup_exit = true;
    assert!(call.poll_retirement(&mut cx).is_ready());
    assert_eq!(fixture.recorded.lock().unwrap().reconcile, 1);
    assert!(
        call.start_reconciliation(evidence, request_context())
            .is_err()
    );
}

#[test]
fn child_drop_panic_retains_original_result_and_forbids_repoll_or_transfer() {
    let fixture = publication_fixture();
    let context = request_context();
    struct OriginalFinalizationScope;
    let scope = context.request_scope_extension_or_insert_with(|| OriginalFinalizationScope);
    {
        let mut recorded = fixture.recorded.lock().unwrap();
        recorded.panic_finish_future_drop = true;
        recorded.finalization_context = Some(Ok(Some(context.clone())));
    }
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| call.poll_completed(&mut cx)))
            .is_err()
    );
    assert!(
        call.retains_unreceived_outcome(),
        "the actual Connector result preceded its failing destructor"
    );
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
    );
    assert!(call.local_health_failure().is_some());
    assert_eq!(
        call.received_committed_effect(),
        Some(novarocks_connector_api::connector::ExternalMutationEffect::Applied)
    );
    // The getter ran before the actual child destructor, not lazily after
    // this unwind. Its original context is still observable with no repoll.
    assert_eq!(
        fixture.recorded.lock().unwrap().finalization_context_reads,
        1
    );
    let received = call.existing_finalization_context().unwrap().unwrap();
    assert_eq!(received.deadline(), context.deadline());
    assert!(Arc::ptr_eq(
        &scope,
        &received.request_scope_extension_or_insert_with(|| OriginalFinalizationScope)
    ));
    assert!(call.poll_completed(&mut cx).is_pending());
    let mut result = None;
    assert!(call.take_outcome_in(&mut result).is_err());
    assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 1);
    assert_eq!(
        fixture.recorded.lock().unwrap().finalization_context_reads,
        1
    );
}

#[test]
fn finalization_getter_refusal_keeps_commit_and_original_cause_without_health_failure() {
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};
    let fixture = publication_fixture();
    let error = ConnectorError::from_domain(
        ConnectorErrorKind::Unavailable,
        novarocks_query::statement_error::StatementError::Released,
    );
    let fact = error.failure_fact();
    let original = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<SharedFailureCause>()
        .unwrap()
        .downcast_ref::<novarocks_query::statement_error::StatementError>()
        .unwrap();
    fixture.recorded.lock().unwrap().finalization_context = Some(Err(error.clone()));
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    assert!(call.local_health_failure().is_none());
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
    );
    fixture.recorded.lock().unwrap().finalization_context = Some(Ok(None));
    for _ in 0..2 {
        let observed = match call.existing_finalization_context() {
            Err(error) => error,
            Ok(_) => panic!("the original getter refusal remains independent of commit"),
        };
        assert_eq!(observed.failure_fact(), fact);
        let actual = std::error::Error::source(&observed)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .downcast_ref::<novarocks_query::statement_error::StatementError>()
            .unwrap();
        assert!(std::ptr::eq(actual, original));
    }
    assert_eq!(
        fixture.recorded.lock().unwrap().finalization_context_reads,
        1
    );
    assert_eq!(fixture.recorded.lock().unwrap().finish_future_drops, 1);
    let mut result = None;
    call.take_outcome_in(&mut result).unwrap();
    assert!(matches!(result, Some(Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }))));
}

#[test]
fn no_op_child_drop_panic_keeps_the_canonical_absence_of_effect() {
    let mut outcome = known_committed();
    let ExternalMutationOutcome::KnownCommitted { effect, .. } = &mut outcome else {
        unreachable!()
    };
    *effect = novarocks_connector_api::connector::ExternalMutationEffect::NoOp;
    let fixture = publication_fixture_with_outcome(outcome);
    fixture.recorded.lock().unwrap().panic_finish_future_drop = true;
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| call.poll_completed(&mut cx)))
            .is_err()
    );
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
    );
    assert_eq!(
        call.received_committed_effect(),
        Some(novarocks_connector_api::connector::ExternalMutationEffect::NoOp)
    );
    assert!(call.local_health_failure().is_some());
    assert!(call.poll_completed(&mut cx).is_pending());
    assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
}

#[test]
fn committed_abort_receives_context_before_its_actual_child_drop_panics() {
    let fixture = publication_fixture();
    let context = request_context();
    struct OriginalAbortFinalizationScope;
    let scope = context.request_scope_extension_or_insert_with(|| OriginalAbortFinalizationScope);
    let novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { needed, cleanup } =
        novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::from_outcome(known_committed())
    else { unreachable!() };
    {
        let mut recorded = fixture.recorded.lock().unwrap();
        recorded.abort_outcome =
            Some(ConnectorWriteAbortOutcome::KnownCommitted { needed, cleanup });
        recorded.finalization_context = Some(Ok(Some(context.clone())));
        recorded.panic_abort_future_drop = true;
    }
    let mut call = fixture
        .session
        .prepare_abort_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| call.poll_completed(&mut cx)))
            .is_err()
    );
    assert!(call.retains_unreceived_outcome());
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
    );
    assert!(call.local_health_failure().is_some());
    assert_eq!(
        call.received_committed_effect(),
        Some(novarocks_connector_api::connector::ExternalMutationEffect::Applied)
    );
    assert_eq!(
        fixture.recorded.lock().unwrap().finalization_context_reads,
        1
    );
    let received = call.existing_finalization_context().unwrap().unwrap();
    assert_eq!(received.deadline(), context.deadline());
    assert!(Arc::ptr_eq(
        &scope,
        &received.request_scope_extension_or_insert_with(|| OriginalAbortFinalizationScope)
    ));
    assert!(call.poll_completed(&mut cx).is_pending());
    let mut result = None;
    assert!(call.take_abort_outcome_in(&mut result).is_err());
    assert_eq!(fixture.recorded.lock().unwrap().abort, 1);
    assert_eq!(fixture.recorded.lock().unwrap().abort_future_drops, 1);
    assert_eq!(
        fixture.recorded.lock().unwrap().finalization_context_reads,
        1
    );
}

#[test]
fn cancellation_after_publication_ready_does_not_erase_the_commit() {
    let fixture = publication_fixture();
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let mut call = fixture.session.prepare_finish_call(context).unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    stop.request_stop();
    let mut result = None;
    call.take_outcome_in(&mut result).unwrap();
    assert!(matches!(
        result,
        Some(Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }))
    ));
}

#[test]
fn reconciliation_keeps_the_original_unknown_until_the_secondary_result_is_stable() {
    let fixture = fixture_with_outcome(1, 16, commit_unknown());
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    fixture
        .session
        .receive_for_test(DecodedPreparedWriteSet::for_test(
            7,
            vec![(target, commit_fragment_bytes())],
        ))
        .unwrap();
    let mut call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    let evidence = match call.outcome().unwrap() {
        Ok(novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::CommitUnknown { evidence, .. }) => evidence.clone(),
        _ => panic!("original unknown result"),
    };
    call.start_reconciliation(evidence.clone(), request_context())
        .unwrap();
    assert!(call.retains_original_unknown());
    let mut result = None;
    assert!(call.take_outcome_in(&mut result).is_err());
    assert!(call.poll_completed(&mut cx).is_ready());
    assert!(call.retains_original_unknown());
    assert!(
        call.start_reconciliation(evidence, request_context())
            .is_err()
    );
    call.take_outcome_in(&mut result).unwrap();
    assert!(matches!(result, Some(Err(_))));
    assert_eq!(fixture.recorded.lock().unwrap().reconcile, 1);
}

#[test]
fn cancellation_between_precheck_and_call_claim_retains_refusal_and_aborts_once() {
    let fixture = publication_fixture();
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    // This is the real precheck/claim interval, not a timer race or a
    // second request. The same context reaches the actual Session factory.
    ensure_finish_context_active(&context).unwrap();
    stop.request_stop();
    let mut call = None;
    let mut refusal = None;
    fixture
        .session
        .prepare_finish_or_abort_call_in(context, &mut call, &mut refusal)
        .unwrap();
    assert_eq!(
        refusal.as_ref().unwrap().kind(),
        ConnectorErrorKind::Cancelled
    );
    assert_eq!(
        *fixture.session.lock_terminal().unwrap(),
        Some(TerminalDecision::Aborted)
    );
    assert!(fixture.session.publication_input.lock().unwrap().is_none());
    assert_eq!(fixture.session.accumulated_row_count().unwrap(), 7);
    let mut call = call.unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    let mut outcome = None;
    call.take_abort_outcome_in(&mut outcome).unwrap();
    assert!(matches!(
        outcome,
        Some(Ok(ConnectorWriteAbortOutcome::KnownUncommitted { .. }))
    ));
    assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
    assert_eq!(fixture.recorded.lock().unwrap().abort, 1);
    assert_eq!(
        fixture.recorded.lock().unwrap().abort_production,
        Some(novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::Unproven)
    );
    assert_eq!(
        refusal.as_ref().unwrap().kind(),
        ConnectorErrorKind::Cancelled
    );
    assert!(
        fixture
            .session
            .prepare_finish_or_abort_call_in(request_context(), &mut None, &mut refusal,)
            .is_err()
    );
    assert_eq!(fixture.recorded.lock().unwrap().abort, 1);
}

#[test]
fn abort_evidence_requires_no_registered_production_and_an_empty_inventory() {
    use novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction as P;
    let fixture = fixture_with_outcome(1, 16, known_committed());
    let mut call = fixture
        .session
        .prepare_abort_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    assert_eq!(
        fixture.recorded.lock().unwrap().abort_production,
        Some(P::NotStarted)
    );
    let received = publication_fixture();
    let mut call = received
        .session
        .prepare_abort_call(request_context())
        .unwrap();
    assert!(call.poll_completed(&mut cx).is_ready());
    assert_eq!(
        received.recorded.lock().unwrap().abort_production,
        Some(P::Unproven)
    );
    assert_eq!(received.session.accumulated_row_count().unwrap(), 7);
}

#[test]
fn claimed_session_preparation_error_does_not_authorize_a_second_abort() {
    let fixture = publication_fixture();
    let original_call = fixture
        .session
        .prepare_finish_call(request_context())
        .unwrap();
    let mut refused_call = None;
    let mut refusal = None;
    assert!(
        fixture
            .session
            .prepare_finish_or_abort_call_in(request_context(), &mut refused_call, &mut refusal,)
            .is_err()
    );
    assert!(refused_call.is_none());
    assert!(
        refusal.is_some(),
        "the exact factory refusal remains in its original slot"
    );
    assert_eq!(
        *fixture.session.lock_terminal().unwrap(),
        Some(TerminalDecision::Committed)
    );
    assert_eq!(fixture.recorded.lock().unwrap().abort, 0);
    assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
    drop(original_call);
}

#[test]
fn stable_abort_after_refusal_uses_no_publication_or_empty_prepared_set() {
    let fixture = publication_fixture();
    let mut call = fixture
        .session
        .prepare_abort_call(request_context())
        .unwrap();
    assert!(fixture.session.publication_input.lock().unwrap().is_none());
    assert_eq!(fixture.session.accumulated_row_count().unwrap(), 7);
    let mut result = None;
    assert!(call.take_abort_outcome_in(&mut result).is_err());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    call.take_abort_outcome_in(&mut result).unwrap();
    assert!(matches!(
        result,
        Some(Ok(ConnectorWriteAbortOutcome::KnownUncommitted { .. }))
    ));
    assert_eq!(fixture.recorded.lock().unwrap().abort, 1);
    assert_eq!(fixture.recorded.lock().unwrap().abort_future_drops, 1);
    assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
}

#[test]
fn abort_child_drop_panic_retains_the_original_abort_result() {
    let fixture = publication_fixture();
    fixture.recorded.lock().unwrap().panic_abort_future_drop = true;
    let mut call = fixture
        .session
        .prepare_abort_call(request_context())
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| call.poll_completed(&mut cx)))
            .is_err()
    );
    assert!(call.retains_unreceived_outcome());
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownUncommitted)
    );
    assert!(call.local_health_failure().is_some());
    assert_eq!(call.received_committed_effect(), None);
    assert!(call.poll_completed(&mut cx).is_pending());
    let mut result = None;
    assert!(call.take_abort_outcome_in(&mut result).is_err());
    assert_eq!(fixture.recorded.lock().unwrap().abort, 1);
    assert_eq!(fixture.recorded.lock().unwrap().abort_future_drops, 1);
}

#[tokio::test]
async fn begin_in_installs_the_same_accepted_session_before_return() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    let session_receiving = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&session_receiving));
    let session = ConnectorWriteSession::begin_async_in(
        write_stack_pin,
        catalog_properties(),
        begin_request(),
        &receiving,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(
        &session,
        session_receiving.lock().unwrap().as_ref().unwrap()
    ));
    assert!(Arc::ptr_eq(&session, &receiving.session().unwrap()));
    assert_eq!(recorded.lock().unwrap().begin_future_drops, 1);
    assert!(receiving.local_health_failure().is_none());
}

#[test]
fn begin_child_drop_panic_keeps_the_actual_plan_as_original_session() {
    let (write_stack_pin, recorded) = unopened_fixture(1, 16, known_committed());
    recorded.lock().unwrap().panic_begin_future_drop = true;
    let original = Arc::new(Mutex::new(None));
    let receiving = WriteBeginReceiving::new(Arc::clone(&original));
    let mut future = Box::pin(ConnectorWriteSession::begin_async_in(
        write_stack_pin,
        catalog_properties(),
        begin_request(),
        &receiving,
    ));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| std::future::Future::poll(
            future.as_mut(),
            &mut cx
        )))
        .is_err()
    );
    assert!(receiving.local_health_failure().is_some());
    assert!(receiving.retains_plan());
    assert!(receiving.retains_input());
    assert!(receiving.session().is_none());
    assert!(original.lock().unwrap().is_none());
    assert_eq!(recorded.lock().unwrap().begin, 1);
    assert_eq!(recorded.lock().unwrap().begin_future_drops, 1);
    assert!(
        receiving.completed_result().is_err(),
        "unproven child exit cannot be returned as a completed begin"
    );
}

#[test]
fn begin_child_drop_panic_keeps_the_original_rejection_cause() {
    let (write_stack_pin, recorded) = unopened_fixture(0, 16, known_committed());
    recorded.lock().unwrap().panic_begin_future_drop = true;
    let receiving = WriteBeginReceiving::new(Arc::new(Mutex::new(None)));
    let mut future = Box::pin(ConnectorWriteSession::begin_async_in(
        write_stack_pin,
        catalog_properties(),
        begin_request(),
        &receiving,
    ));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| std::future::Future::poll(
            future.as_mut(),
            &mut cx
        )))
        .is_err()
    );
    assert!(receiving.retains_error());
    assert!(receiving.session().is_none());
    assert!(receiving.local_health_failure().is_some());
    assert_eq!(recorded.lock().unwrap().begin_future_drops, 1);
}

#[test]
fn one_query_can_publish_only_the_last_target_of_a_large_session() {
    let fixture = fixture_with_outcome(4097, 16, known_committed());
    let last = WriteTargetOrdinal::try_new(4096).unwrap();
    assert_eq!(fixture.session.targets().len(), 4097);
    for (index, target) in fixture.session.targets().iter().enumerate() {
        assert_eq!(target.ordinal().get() as usize, index);
    }
    fixture.session.writer_payload(last).unwrap();
    let (_control, root, binding, capacity) =
        novarocks_query::internal_result_cpu::admitted_internal_fixture();
    let prepared = DecodedPreparedWriteSet::for_test(7, vec![(last, commit_fragment_bytes())])
        .with_test_capacity(&binding);
    let result = fixture
        .session
        .computation_decode(&[last])
        .unwrap()
        .interpret(prepared)
        .unwrap();
    let accepted = fixture.session.receiving_port().accept(result).unwrap();
    assert_eq!(accepted.row_count(), 7);
    fixture.with_received_fragments(|fragments| {
        assert_eq!(fragments.len(), 1);
        assert_eq!(fragments[0].0, last);
    });
    drop(binding);
    root.statement.settle();

    let outcome = fixture.session.publish_for_test(request_context()).unwrap();
    assert!(matches!(outcome, novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { .. }));
    assert_eq!(fixture.recorded.lock().unwrap().finish_fragments, 1);
    drop(fixture);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}
