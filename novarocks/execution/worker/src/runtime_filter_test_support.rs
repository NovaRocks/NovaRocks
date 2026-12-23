//! RPC runtime-filter test helpers.
//!
//! These helpers construct adapter-owned participants and envelopes. Pure
//! contract fixtures are Worker-owned in `runtime_filter::fixture`.

use novarocks_cluster_types::UniqueId;
use novarocks_worker::runtime_filter::domain::BackendParticipantIdentity;

/// One installed, channel-less participant on a well-known attempt.
///
/// Channel-less is deliberate: it is the cheapest install that is still a real
/// participant, so a test about *reaching* a participant does not have to
/// build a route graph first. Any envelope it receives is refused by its own
/// route authority, which is exactly what distinguishes "the participant
/// decided" from "nobody was asked".
/// The caller closes and drops every participant alias before awaiting the
/// original owner's `finish`, including this participant's real sender work.
pub fn participant_for_test(
    owner: &mut novarocks_worker::NodeExecutionWorkTestOwner,
) -> std::sync::Arc<crate::runtime_filter_participant::RuntimeFilterParticipant> {
    use crate::runtime_filter_participant::WorkerRuntimeFilterParticipantFactory;

    let contribution = novarocks_rpc_codec::lifecycle::RuntimeFilterContribution::parse(
        novarocks_proto::novarocks::RuntimeFilterContribution {
            participant_id: 1,
            lifecycle: Some(
                novarocks_proto::filter::RuntimeFilterQueryLifecycleOptions {
                    delivery_expire_ms: 1,
                    query_expire_ms: 1,
                    transport_retry_interval_ms: 1,
                    transport_max_attempts: 1,
                    transport_deadline_ms: 1,
                    transport_max_pending_entries: 1,
                    transport_max_pending_bytes: 1,
                },
            ),
            install: Some(novarocks_proto::filter::RuntimeFilterParticipantInstall::default()),
        },
    )
    .expect("a channel-less contribution is legal");
    let decoded = crate::runtime_filter_install::decode_runtime_filter_contribution(
        participant_execution_id(),
        &contribution,
    )
    .expect("a channel-less contribution decodes");
    let manager = crate::execution_test_support::test_local_memory();
    let query = manager
        .open_query(novarocks_memory::ExternalRef::new(0x51, 0x53), None)
        .unwrap();
    let scope = query
        .open_memory_context(
            &std::sync::Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    WorkerRuntimeFilterParticipantFactory::new(local_sender())
        .install(
            participant_execution_id(),
            decoded,
            crate::runtime_filter_sender::RuntimeFilterLaunch::Admitted(
                owner
                    .runtime_filter_sender()
                    .with_memory_context(Some(&scope)),
            ),
        )
        .expect("a channel-less participant installs")
}

/// The attempt `participant_for_test` installs on.
pub fn participant_execution_id() -> novarocks_rpc_codec::lifecycle::QueryExecutionId {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    QueryExecutionId::new(
        QueryId::new(0x51, 0x53),
        AttemptId::new(59).expect("nonzero attempt"),
    )
    .expect("valid execution id")
}

/// One delivery envelope addressed to `participant_for_test`'s attempt.
pub fn delivery_envelope_for_test(
    kind: novarocks_worker::runtime_filter::domain::BackendEnvelopeKind,
) -> crate::runtime_filter_envelope::WorkerRuntimeFilterEnvelope {
    use crate::runtime_filter_envelope::{BackendRpcDeliveryRouteIdentity, WorkerRpcRouteIdentity};
    use novarocks_execution::runtime_filter::RuntimeFilterChannelId;
    use novarocks_worker::runtime_filter::domain::{BackendRouteEdgeId, BackendTransportSequence};

    let execution_id = participant_execution_id();
    crate::runtime_filter_envelope::WorkerRuntimeFilterEnvelope::new(
        kind,
        BackendParticipantIdentity::new(
            UniqueId::new(
                execution_id.query_id().high(),
                execution_id.query_id().low(),
            ),
            execution_id.attempt_id().get(),
        ),
        RuntimeFilterChannelId::new(3),
        WorkerRpcRouteIdentity::delivery(BackendRpcDeliveryRouteIdentity::new(
            BackendRouteEdgeId::new(5),
            BackendTransportSequence::new(1),
        )),
        None,
        None,
        [0; 32],
        std::sync::Arc::<[u8]>::from([]),
    )
    .expect("a delivery envelope with no payload is legal for this kind")
}

/// These fixtures install participants without any peer route. Any outbound
/// submission is a test failure. No sender work is admitted in this case.
pub(crate) fn local_sender()
-> std::sync::Arc<dyn crate::runtime_filter_sender::RuntimeFilterSenderFactory> {
    use crate::runtime_filter_sender::*;
    use std::sync::Arc;
    struct NoPeer;
    impl RuntimeFilterSenderFactory for NoPeer {
        fn prepare(&self) -> Box<dyn PreparedRuntimeFilterSender> {
            Box::new(NoPeer)
        }
    }
    impl PreparedRuntimeFilterSender for NoPeer {
        fn sink(&self) -> Arc<dyn WorkerRuntimeFilterEnvelopeSink> {
            Arc::new(NoPeer)
        }
        fn start_with_memory(
            self: Box<Self>,
            work: RuntimeFilterLaunch,
            _: novarocks_worker::runtime_filter::participant::RuntimeFilterMemoryDelivery,
        ) {
            drop(work);
        }
    }
    impl WorkerRuntimeFilterEnvelopeSink for NoPeer {
        fn try_send(
            &self,
            _: novarocks_worker::runtime_filter::domain::BackendRemoteRoute,
            _: BackendRpcRuntimeFilterTransportEnvelope,
        ) -> WorkerRuntimeFilterSinkSubmitOutcome {
            panic!("local fixture attempted peer delivery")
        }
        fn try_recv_completion(&self) -> Option<WorkerRuntimeFilterSinkCompletion> {
            None
        }
        fn shutdown(&self) {}
    }
    Arc::new(NoPeer)
}
