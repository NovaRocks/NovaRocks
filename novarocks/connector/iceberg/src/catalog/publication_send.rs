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

//! Prepared publication mechanisms have no independently writable verdict.
//! The journal consumes one mechanism, records its evidence synchronously, and
//! only then runs independently bounded finalization.

use crate::catalog::publication::EvidenceContext;
use crate::commit::attempt::observation::CatalogSendEvidence;
use crate::commit::publication_descriptor::RecoveryBinding;
use async_trait::async_trait;
use novarocks_connector_api::connector::ExternalMutationFinalization;
use novarocks_connector_api::connector::{ConnectorPublication, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, LakePublicationDisposition};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Preparation has never entered a mutation interval. Preserve its typed
/// refusal independently of an SDK error kind or a later transport fact.
#[derive(Debug)]
pub(crate) struct PreparationFailure(
    pub novarocks_connector_api::connector::ConnectorMutationFailure,
);
pub(crate) type PreparationResult<T> = std::result::Result<T, PreparationFailure>;
impl From<crate::iceberg::Error> for PreparationFailure {
    fn from(error: crate::iceberg::Error) -> Self {
        Self(crate::commit::attempt::before_send_failure(&error))
    }
}
impl From<novarocks_connector_types::ConnectorError> for PreparationFailure {
    fn from(error: novarocks_connector_types::ConnectorError) -> Self {
        crate::iceberg::Error::new(
            crate::iceberg::ErrorKind::Unexpected,
            "Publication preparation stopped",
        )
        .with_source(error)
        .into()
    }
}

pub(crate) enum PreparedPublication {
    Mutation {
        binding: Option<RecoveryBinding>,
        send: Box<dyn PreparedCatalogSend>,
    },
    NoOp,
}
impl std::fmt::Debug for PreparedPublication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Mutation { binding, .. } => formatter
                .debug_struct("PreparedPublication::Mutation")
                .field("bound", &binding.is_some())
                .finish_non_exhaustive(),
            Self::NoOp => formatter.write_str("PreparedPublication::NoOp"),
        }
    }
}

/// The evidence is complete when the adapter returns. Finalization may not be
/// awaited while deriving it, including cache acquisition or table construction.
pub(crate) struct CatalogSendCompletion {
    pub evidence: CatalogSendEvidence,
    pub finalization: Option<Box<dyn FinalizationWork>>,
}
impl CatalogSendCompletion {
    pub(crate) fn evidence(evidence: CatalogSendEvidence) -> Self {
        Self {
            evidence,
            finalization: None,
        }
    }
}

/// Shared with the journal for this exact prepared operation. The timestamp
/// in its recovery descriptor predates the final local admission and is never
/// used as evidence of transport handoff.
#[derive(Clone)]
pub(crate) struct CatalogHandoff {
    operation: ConnectorPublication,
    issued: Arc<AtomicBool>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) hold: Option<Arc<novarocks_dev_controls::statement_work::StatementWorkHold>>,
}

impl CatalogHandoff {
    pub(crate) fn open(
        context: &ConnectorRequestContext,
        id: [u8; 16],
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            operation: context.open_catalog_publication(id)?,
            issued: Arc::new(AtomicBool::new(false)),
            // Evidence I/O runs with a fresh connector request scope.
            #[cfg(novarocks_dev_controls)]
            hold: context.test_request_scope_extension(),
        })
    }

    pub(crate) fn authorize(&self) -> Result<(), ConnectorError> {
        self.operation.authorize()?;
        self.issued.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) fn issued(&self) -> bool {
        self.issued.load(Ordering::Acquire)
    }

    pub(crate) fn observe(&self, disposition: Option<LakePublicationDisposition>) {
        self.operation.observe(
            disposition,
            false,
            disposition != Some(LakePublicationDisposition::CommitUnknown),
        );
    }
}

#[async_trait]
pub(crate) trait PreparedCatalogSend: Send {
    /// Consumes the exact prepared request once. REST session/authentication
    /// and request encoding are complete; the retained filesystem protocol
    /// still loads, validates and encodes its metadata in this interval.
    async fn send_once(
        self: Box<Self>,
        evidence: EvidenceContext,
        handoff: CatalogHandoff,
    ) -> CatalogSendCompletion;
}

#[async_trait]
pub(crate) trait FinalizationWork: Send {
    /// The work owns any in-flight I/O until its actual exit. The context bounds
    /// starting/polling work; callers must not time out a join and detach it.
    async fn run(self: Box<Self>, context: EvidenceContext) -> ExternalMutationFinalization;
}

impl EvidenceContext {
    /// Project an explicit phase grant to already admitted storage capability.
    /// This grants no new credential collection, source operation, or admission;
    /// those belong to the statement/attempt that prepared the publication.
    pub(crate) fn for_io(
        self,
        original: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> std::result::Result<
        novarocks_connector_api::connector::ConnectorRequestContext,
        novarocks_connector_types::ConnectorError,
    > {
        use crate::catalog::publication::EvidencePhase;
        use novarocks_connector_api::connector::ConnectorRequestContext;
        use novarocks_resource_api::stop::StopSource;
        let inherited = original.necessary_finalization_deadline_cap();
        let deadline = match self.phase() {
            EvidencePhase::Reclamation => self.deadline(),
            EvidencePhase::Evidence | EvidencePhase::Finalization => {
                inherited.map_or(self.deadline(), |cap| cap.min(self.deadline()))
            }
        };
        let stop = if inherited.is_some() && self.phase() != EvidencePhase::Reclamation {
            // This is the necessary phase's own control, not the statement's
            // business stop. A nested publication must not replace it.
            original.stop().clone()
        } else {
            StopSource::new().view()
        };
        let mut request = if original.io_admission().is_some() {
            original
                .for_existing_obligation(deadline, stop)
                .after_external_effect()
        } else {
            // Keep the original no-MIO capability boundary: do not copy an
            // attempt source, credential collector or request-scope extension.
            let mut request = ConnectorRequestContext::try_new(
                deadline,
                stop,
                original.max_handle_payload_bytes(),
                original.max_total_payload_bytes(),
                original.identity().clone(),
            )?
            .with_publication_from(original)?
            .after_external_effect();
            if let Some(resolver) = original.storage_resolver() {
                request = request.with_storage_resolver(std::sync::Arc::clone(resolver));
            }
            request
        };
        // Cleanup keeps its independent deadline, but cannot erase a parent
        // restriction and thereby turn a later publication into fresh authority.
        if let Some(cap) = inherited {
            request = request.with_necessary_finalization_deadline_cap(cap);
        }
        if self.phase() == EvidencePhase::Finalization {
            request = request.with_necessary_finalization_deadline_cap(deadline);
        }
        Ok(request)
    }
}

#[cfg(test)]
pub(crate) mod test_authority {
    use novarocks_connector_api::connector::{
        ConnectorPublicationAuthority, ConnectorPublicationOperation,
    };
    use novarocks_connector_types::LakePublicationDisposition as Effect;
    use std::sync::{Arc, Mutex};

    /// One original operation, with the cut controlled independently of I/O.
    #[derive(Default, Clone)]
    pub(crate) struct Gate(Arc<Mutex<State>>);

    #[derive(Default)]
    struct State {
        closed: bool,
        opened: usize,
        authorized: usize,
        disposition: Option<Effect>,
        confirmed: bool,
        close_after_confirmation: bool,
    }

    impl Gate {
        pub(crate) fn close(&self) {
            self.0.lock().unwrap().closed = true;
        }
        pub(crate) fn close_after_confirmation(&self) {
            self.0.lock().unwrap().close_after_confirmation = true;
        }
        pub(crate) fn counts(&self) -> (usize, usize) {
            let state = self.0.lock().unwrap();
            (state.opened, state.authorized)
        }
        pub(crate) fn facts(&self) -> (Option<Effect>, bool) {
            let state = self.0.lock().unwrap();
            (state.disposition, state.confirmed)
        }
    }
    impl ConnectorPublicationAuthority for Gate {
        fn operation(&self) -> Option<Arc<dyn ConnectorPublicationOperation>> {
            let mut state = self.0.lock().unwrap();
            if state.closed {
                return None;
            }
            state.opened += 1;
            state.disposition = Some(Effect::KnownUncommitted);
            Some(Arc::new(self.clone()))
        }
    }
    impl ConnectorPublicationOperation for Gate {
        fn authorize(&self) -> bool {
            let mut state = self.0.lock().unwrap();
            if state.closed {
                return false;
            }
            state.authorized += 1;
            state.disposition = Some(Effect::CommitUnknown);
            true
        }
        fn observe(&self, disposition: Option<Effect>, confirmed: bool, _: bool) {
            let mut state = self.0.lock().unwrap();
            if state.closed {
                return;
            }
            state.disposition = disposition;
            state.confirmed |= confirmed;
            if confirmed && state.close_after_confirmation {
                state.closed = true;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::catalog::publication::CatalogEvidencePolicy;
    use novarocks_connector_api::connector::{
        ConnectorIoAdmissionPort, ConnectorIoRequest, ConnectorOperationControl,
        ConnectorPayloadRetentionGuard, ConnectorRequestContext, ConnectorStorageResolver,
        ResolvedVendedS3Access, StorageAccessRequest,
    };
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorRangeScope};
    use novarocks_resource_api::stop::StopSource;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    struct OriginalCredentialSink;
    impl novarocks_connector_api::connector::ConnectorVendedCredentialLeaseSink
        for OriginalCredentialSink
    {
        fn offer_vended_s3_credential_lease(
            &self,
            _: &novarocks_connector_types::CatalogProperties,
            _: novarocks_connector_api::connector::VendedS3CredentialLeaseContribution,
        ) -> Result<(), novarocks_connector_types::ConnectorError> {
            panic!("phase projection must not offer credentials");
        }
    }

    // Only capability identity is being projected. No operation should be issued.
    struct OriginalResolver;

    impl ConnectorStorageResolver for OriginalResolver {
        fn resolve_vended_s3(
            &self,
            _: &StorageAccessRequest,
        ) -> Result<ResolvedVendedS3Access, ConnectorError> {
            panic!("phase projection must not resolve storage")
        }
    }

    pub(crate) struct OriginalAdmission;

    impl ConnectorIoAdmissionPort for OriginalAdmission {
        fn request_owned(
            &self,
            _: std::num::NonZeroU64,
        ) -> Result<ConnectorIoRequest, ConnectorError> {
            panic!("phase projection must not issue new I/O")
        }

        fn request(
            &self,
            _: novarocks_resource_api::SharedDependency,
        ) -> Result<ConnectorIoRequest, ConnectorError> {
            panic!("phase projection must not issue new I/O")
        }

        fn publication_obligation_started(&self) {
            panic!("phase projection must not start another obligation")
        }

        fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
            panic!("phase projection must not retain new payload")
        }
    }

    #[test]
    fn necessary_control_keeps_the_original_identity_and_only_admitted_capabilities() {
        check_phase_projection(None);
        check_phase_projection(Some(Arc::new(OriginalAdmission)));
    }

    fn check_phase_projection(admission: Option<Arc<dyn ConnectorIoAdmissionPort>>) {
        let business_stop = StopSource::new();
        let original = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            business_stop.view(),
            64,
            128,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_storage_resolver(Arc::new(OriginalResolver))
        .with_vended_credential_lease_sink(Arc::new(OriginalCredentialSink))
        .with_execution_source(
            novarocks_connector_api::connector::ConnectorScanBinding::for_test(
                ConnectorRangeScope::for_test(1, 2, 3, 4, 5, 6).unwrap(),
            ),
        );
        let original = match &admission {
            Some(port) => original.with_io_admission(Arc::clone(port)),
            None => original,
        };
        let gate = Arc::new(super::test_authority::Gate::default());
        let original = original.with_statement_publication(Some(gate.clone()));
        let marker = original.request_scope_extension_or_insert_with(|| 42_u64);
        let policy = CatalogEvidencePolicy::default();
        let grant = policy.begin_finalization().unwrap();
        let necessary = grant.for_io(&original).unwrap();
        business_stop.request_stop();
        assert!(necessary.check_active().is_ok());
        assert!(necessary.deadline() > original.deadline());
        assert_eq!(
            necessary.necessary_finalization_deadline_cap(),
            Some(grant.deadline())
        );

        assert_eq!(necessary.max_handle_payload_bytes(), 64);
        assert_eq!(necessary.max_total_payload_bytes(), 128);

        // The original phase may carry a host-owned stop. Only this stop,
        // never the already-cancelled business stop, survives nesting.
        let phase_stop = StopSource::new();
        let necessary = necessary.with_additional_stop(phase_stop.view());
        let nested = policy.begin_evidence(&necessary).unwrap();
        assert_eq!(nested.deadline(), grant.deadline());
        let nested_io = nested.for_io(&necessary).unwrap();
        let final_io = policy
            .begin_finalization()
            .unwrap()
            .for_io(&necessary)
            .unwrap();
        let cleanup = policy
            .begin_reclamation()
            .unwrap()
            .for_io(&necessary)
            .unwrap();
        for context in [&necessary, &nested_io, &final_io, &cleanup] {
            assert_eq!(context.identity(), original.identity());
            assert_eq!(context.initiation(), original.initiation());
            assert!(Arc::ptr_eq(
                context.storage_resolver().unwrap(),
                original.storage_resolver().unwrap()
            ));
            assert!(context.fresh_catalog_observation_required());
            assert!(!Arc::ptr_eq(
                &marker,
                &context.request_scope_extension_or_insert_with(|| 42_u64)
            ));
            if let Some(port) = &admission {
                assert!(std::sync::Weak::ptr_eq(
                    context.io_admission().unwrap(),
                    &Arc::downgrade(port)
                ));
                assert_eq!(context.range_scope(), original.range_scope());
                assert!(Arc::ptr_eq(
                    context.vended_credential_lease_sink().unwrap(),
                    original.vended_credential_lease_sink().unwrap()
                ));
            } else {
                assert!(context.vended_credential_lease_sink().is_none());
                assert!(context.scan_binding().is_none());
                assert!(context.io_admission().is_none());
            }
        }
        assert_eq!(
            gate.counts(),
            (0, 0),
            "control projection is not a mutation"
        );
        let operations = [&necessary, &nested_io, &final_io, &cleanup]
            .map(|context| context.open_publication().unwrap());
        gate.close();
        for operation in operations {
            assert_eq!(
                operation.authorize().unwrap_err().kind(),
                ConnectorErrorKind::Cancelled
            );
        }
        assert_eq!(gate.counts(), (4, 0));
        phase_stop.request_stop();
        for context in [&nested_io, &final_io] {
            assert_eq!(context.deadline(), grant.deadline());
            assert_eq!(
                context.check_active().unwrap_err().kind(),
                ConnectorErrorKind::Cancelled
            );
        }
        assert!(cleanup.deadline() > grant.deadline());
        assert!(cleanup.check_active().is_ok());
        assert_eq!(
            cleanup.necessary_finalization_deadline_cap(),
            Some(grant.deadline())
        );
    }
}
