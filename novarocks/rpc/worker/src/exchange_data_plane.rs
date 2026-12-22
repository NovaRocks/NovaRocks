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
//! RPC Exchange Unit wire projection and Worker-owned route settlement.

use novarocks_execution::runtime::task::io::{ExchangeReceiverKey, ExchangeReceiverPort};
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_proto as proto;
use novarocks_worker::{InboundFrameClaim, NormalClosedInbound, TaskInboundCapabilities};
use std::sync::{Arc, OnceLock};

/// RPC exchange ingress composition.
///
/// This owns only wire-facing ports. Each route authority and the receiver it
/// delegates to remain owned by their respective runtime domains.
#[derive(Clone)]
pub struct RpcExchangeDataPlane {
    #[cfg(novarocks_dev_controls)]
    pub(crate) controls: Option<Arc<novarocks_worker_execution::test_controls::RpcTestControls>>,
    receiver_port: Arc<dyn ExchangeReceiverPort>,
    unit_capabilities: Arc<TaskInboundCapabilities>,
    unit_backend: novarocks_cluster_types::WorkerProcessId,
    transport_observation: Option<novarocks_memory::lane::LaneShards>,
    unit_publisher: Arc<
        OnceLock<
            Result<
                Arc<crate::exchange_grant_subscription::ExchangeGrantPublisher>,
                novarocks_execution_types::failure::FailureFact,
            >,
        >,
    >,
}

#[cfg(novarocks_dev_controls)]
struct HeldDelivery(String);

#[cfg(novarocks_dev_controls)]
impl HeldDelivery {
    fn record(&self, event: &str) {
        eprintln!(
            "{} {} event={event}",
            novarocks_observation_markers::EXCHANGE_RECEIVER_HOLD,
            self.0
        );
    }
}

#[cfg(novarocks_dev_controls)]
impl Drop for HeldDelivery {
    fn drop(&mut self) {
        self.record("exited");
    }
}

impl RpcExchangeDataPlane {
    pub fn new(
        receiver_port: Arc<dyn ExchangeReceiverPort>,
        capabilities: Arc<TaskInboundCapabilities>,
        backend: novarocks_cluster_types::WorkerProcessId,
    ) -> Self {
        Self::new_with_observation(receiver_port, capabilities, backend, None)
    }

    pub(crate) fn new_with_observation(
        receiver_port: Arc<dyn ExchangeReceiverPort>,
        capabilities: Arc<TaskInboundCapabilities>,
        backend: novarocks_cluster_types::WorkerProcessId,
        transport_observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Self {
        Self {
            receiver_port,
            unit_capabilities: capabilities,
            unit_backend: backend,
            #[cfg(novarocks_dev_controls)]
            controls: None,
            transport_observation,
            unit_publisher: Arc::new(OnceLock::new()),
        }
    }

    /// Installs the single change feed before any subscription enumerates the
    /// authoritative state. No alternate route owner or transport is consulted.
    pub(crate) fn initialize_unit_publications(
        &self,
    ) -> Result<
        Arc<crate::exchange_grant_subscription::ExchangeGrantPublisher>,
        novarocks_execution_types::failure::FailureFact,
    > {
        self.unit_publisher
            .get_or_init(|| {
                crate::exchange_grant_subscription::ExchangeGrantPublisher::install(
                    Arc::clone(&self.receiver_port),
                    self.transport_observation.as_ref(),
                )
            })
            .clone()
    }

    #[cfg(test)]
    pub(crate) fn deliver_unit(
        &self,
        raw: proto::novarocks::DeliverExchangeUnitRequest,
        caller: novarocks_cluster_types::WorkerProcessId,
    ) -> Result<proto::novarocks::DeliverExchangeUnitResponse, tonic::Status> {
        self.deliver_unit_until(
            raw,
            caller,
            crate::task_protocol::TaskIngressTiming::test_deadline(),
            std::time::Duration::ZERO,
        )
    }

    pub(crate) fn deliver_unit_until(
        &self,
        raw: proto::novarocks::DeliverExchangeUnitRequest,
        caller: novarocks_cluster_types::WorkerProcessId,
        deadline: std::time::Instant,
        _queue_wait: std::time::Duration,
    ) -> Result<proto::novarocks::DeliverExchangeUnitResponse, tonic::Status> {
        #[cfg(novarocks_dev_controls)]
        let started = std::time::Instant::now();
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeUnitPayload, ExchangeUnitReceiverFrame,
        };
        use novarocks_rpc_codec::exchange_unit_codec as codec;
        let frame = codec::decode_delivery_request(
            raw,
            novarocks_rpc_codec::FieldPath::root("exchange_unit_request"),
        )
        .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        let stream = frame.stream;
        self.check_unit_pair(codec::ExchangeProcessPair::for_stream(stream), caller)?;
        let request_range = frame.request_range();
        #[cfg(novarocks_dev_controls)]
        let mut _held_delivery = None;
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.controls
            && let Some(claim) = controls
                .claim(
                    novarocks_dev_controls::QueryLifecycleFaultKind::ExchangeDeliveryReceiverHold,
                    stream.destination().query_execution_id(),
                    self.unit_backend,
                    false,
                )
                .map_err(tonic::Status::failed_precondition)?
        {
            let execution = stream.destination().query_execution_id();
            let id = execution.query_id();
            let identity = format!(
                "backend={} execution_id={}:{}:{} source_task_key={} destination_task_key={} sender_ordinal={} node_id={} first={} last={}",
                self.unit_backend,
                id.high(),
                id.low(),
                execution.attempt_id().get(),
                stream.source().task().task_key().to_uuid_string(),
                stream.destination().task_key().to_uuid_string(),
                stream.source().sender_ordinal(),
                stream.destination_node().get(),
                request_range.first.get(),
                request_range.last.get()
            );
            let held = HeldDelivery(identity);
            held.record("entered");
            _held_delivery = Some(held);
            // This is already on the Data listener's blocking executor.
            // No route, queue or receiver lock is held while waiting.
            claim
                .record_hit()
                .map_err(tonic::Status::failed_precondition)?;
            tokio::runtime::Handle::current()
                .block_on(claim.wait_for_action_end())
                .map_err(tonic::Status::failed_precondition)?;
            if let Some(held) = &_held_delivery {
                held.record(if std::time::Instant::now() >= deadline {
                    "expired"
                } else {
                    "released"
                });
            }
        }
        crate::rpc_ingress::check_deadline(deadline)?;
        let sender_count = frame.sender_count;
        let outcome = {
            let capabilities = &self.unit_capabilities;
            let key = ExchangeReceiverKey {
                task: stream.destination(),
                node_id: stream.destination_node().get(),
            };
            let delivery = capabilities.with_claimed_stream(stream, |admission| {
                if admission.sender_count() != frame.sender_count {
                    return Err(unit_route_failure(460));
                }
                let receipt = self.receiver_port.receive_unit(
                    key,
                    ExchangeUnitReceiverFrame {
                        stream,
                        sender_count: frame.sender_count,
                        units: frame
                            .units
                            .into_iter()
                            .map(|unit| ExchangeUnitPayload {
                                range: unit.range,
                                payload: unit.payload,
                            })
                            .collect(),
                        terminal_end: frame.terminal_end,
                        backlog: frame.backlog,
                    },
                )?;
                validate_unit_facts(stream, receipt.facts)?;
                Ok(receipt)
            });
            match delivery {
                Ok(Ok(receipt)) => codec::DecodedExchangeDeliveryOutcome::Observed {
                    verdict: receipt.verdict,
                    facts: receipt.facts,
                },
                Ok(Err(fact)) => codec::DecodedExchangeDeliveryOutcome::Refused(fact),
                Err(InboundFrameClaim::NormallyClosed(proof)) => {
                    match unit_normal_close_facts(proof, stream, Some(sender_count)) {
                            Ok(facts) => codec::DecodedExchangeDeliveryOutcome::Observed {
                                verdict: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict::Idempotent,
                                facts,
                            },
                            Err(fact) => codec::DecodedExchangeDeliveryOutcome::Refused(fact),
                        }
                }
                Err(InboundFrameClaim::FailureStopped { sender_count: expected })
                    if sender_count == expected =>
                {
                    codec::DecodedExchangeDeliveryOutcome::Refused(
                        novarocks_execution::runtime::task::io::exchange_unit::EXCHANGE_ROUTE_FAILURE_STOP,
                    )
                }
                Err(claim) => {
                    codec::DecodedExchangeDeliveryOutcome::Refused(unit_claim_failure(claim))
                }
            }
        };
        let response = codec::encode_delivery_response(stream, request_range, outcome);
        #[cfg(novarocks_dev_controls)]
        if tracing::enabled!(target: "novarocks::exchange_delivery", tracing::Level::TRACE) {
            let execution = stream.destination().query_execution_id();
            tracing::trace!(
                target: "novarocks::exchange_delivery",
                "{} execution_id={}:{}:{} source_task_key={} destination_task_key={} sender_ordinal={} node_id={} sequence={} queue_ns={} service_ns={}",
                novarocks_observation_markers::EXCHANGE_DELIVERY_RPC,
                execution.query_id().high(),execution.query_id().low(),execution.attempt_id().get(),
                stream.source().task().task_key(),stream.destination().task_key(),
                stream.source().sender_ordinal(),stream.destination_node().get(),
                response.last_sequence,_queue_wait.as_nanos(),started.elapsed().as_nanos(),
            );
        }
        Ok(response)
    }

    #[cfg(test)]
    pub(crate) fn register_unit_demands(
        &self,
        raw: proto::novarocks::RegisterExchangeDemandRequest,
        caller: novarocks_cluster_types::WorkerProcessId,
    ) -> Result<proto::novarocks::RegisterExchangeDemandResponse, tonic::Status> {
        self.register_unit_demands_until(
            raw,
            caller,
            crate::task_protocol::TaskIngressTiming::test_deadline(),
            crate::TransportMessageLimits::DEFAULT
                .exchange
                .target_bytes(),
        )
    }

    pub(crate) fn register_unit_demands_until(
        &self,
        raw: proto::novarocks::RegisterExchangeDemandRequest,
        caller: novarocks_cluster_types::WorkerProcessId,
        deadline: std::time::Instant,
        target_bytes: std::num::NonZeroU32,
    ) -> Result<proto::novarocks::RegisterExchangeDemandResponse, tonic::Status> {
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeDemandEntry, ExchangeDemandOperation,
        };
        use novarocks_rpc_codec::exchange_unit_codec as codec;
        let batch = codec::decode_demand_request(
            &raw,
            novarocks_rpc_codec::FieldPath::root("exchange_demand_request"),
        )
        .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        self.check_unit_pair(batch.pair, caller)?;
        crate::rpc_ingress::check_deadline(deadline)?;
        let mut outcomes = Vec::with_capacity(batch.entries.len());
        for entry in batch.entries {
            let stream = entry.stream;
            let outcome = match self.unit_capabilities.with_claimed_stream(stream, |_| {
                let observation = self.receiver_port.register_unit_demand(
                    ExchangeReceiverKey {
                        task: stream.destination(),
                        node_id: stream.destination_node().get(),
                    },
                    ExchangeDemandEntry {
                        stream,
                        operation: match entry.operation {
                            codec::ExchangeDemandOperation::Backlog(backlog) => ExchangeDemandOperation::Register(backlog),
                            codec::ExchangeDemandOperation::TerminalEnd(end) => ExchangeDemandOperation::TerminalEnd(end),
                            codec::ExchangeDemandOperation::StopSender => {
                                ExchangeDemandOperation::StopSender
                            }
                        },
                    },
                )?;
                if observation.stream != stream {
                    return Err(unit_route_failure(462));
                }
                validate_unit_facts(stream, observation.facts)?;
                Ok(observation.facts)
            }) {
                Ok(outcome) => outcome,
                Err(InboundFrameClaim::NormallyClosed(proof)) => {
                    unit_normal_close_facts(proof, stream, None)
                }
                Err(InboundFrameClaim::FailureStopped { .. }) => Err(
                    novarocks_execution::runtime::task::io::exchange_unit::EXCHANGE_ROUTE_FAILURE_STOP,
                ),
                Err(claim) => Err(unit_claim_failure(claim)),
            };
            outcomes.push(codec::DecodedExchangeDemandResult { stream, outcome });
        }
        Ok(codec::encode_demand_response(target_bytes, &outcomes))
    }

    pub(crate) fn subscribe_unit_grants(
        &self,
        raw: proto::novarocks::SubscribeExchangeGrantsRequest,
        caller: novarocks_cluster_types::WorkerProcessId,
        response_max_bytes: usize,
        deadline: std::time::Instant,
    ) -> Result<crate::exchange_grant_subscription::ExchangeGrantStream, tonic::Status> {
        use novarocks_rpc_codec::exchange_unit_codec as codec;
        let subscription = codec::decode_grant_subscription(
            &raw,
            novarocks_rpc_codec::FieldPath::root("exchange_grant_subscription"),
        )
        .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        self.check_unit_pair(subscription.pair, caller)?;
        crate::rpc_ingress::check_deadline(deadline)?;
        let publisher = self
            .initialize_unit_publications()
            .map_err(crate::exchange_grant_subscription::failure_status)?;
        publisher.subscribe(subscription, response_max_bytes)
    }

    fn check_unit_pair(
        &self,
        pair: novarocks_rpc_codec::exchange_unit_codec::ExchangeProcessPair,
        caller: novarocks_cluster_types::WorkerProcessId,
    ) -> Result<(), tonic::Status> {
        if caller != pair.sender {
            return Err(tonic::Status::permission_denied(
                "exchange sender differs from authenticated backend process",
            ));
        }
        let backend = self.unit_backend;
        if backend != pair.receiver {
            return Err(tonic::Status::failed_precondition(
                "exchange destination differs from this backend process",
            ));
        }
        Ok(())
    }
}

pub(crate) fn authenticated_unit_sender<T>(
    request: &tonic::Request<T>,
) -> Result<novarocks_cluster_types::WorkerProcessId, tonic::Status> {
    match request
        .extensions()
        .get::<novarocks_rpc_trust::AuthenticatedRpcCaller>()
        .and_then(|caller| caller.process_identity())
    {
        Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(sender)) => Ok(sender),
        _ => Err(tonic::Status::unauthenticated(
            "exchange requires an authenticated backend process identity",
        )),
    }
}

fn unit_route_failure(code: u16) -> novarocks_execution_types::failure::FailureFact {
    crate::exchange_grant_subscription::exchange_failure(
        novarocks_execution_types::failure::FailureClass::Invariant,
        code,
    )
}

/// Project only the Worker's retained, source-authored close fact. A close
/// answers replay; it grants no authority to decode or accept another payload.
fn unit_normal_close_facts(
    proof: NormalClosedInbound,
    stream: ExchangeStreamIdentity,
    sender_count: Option<u32>,
) -> Result<
    novarocks_execution_types::ordered_retained_stream::exchange::ExchangeStreamFacts,
    novarocks_execution_types::failure::FailureFact,
> {
    use novarocks_execution_types::ordered_retained_stream::exchange::{
        ExchangeStreamFacts, ExchangeUnitCloseDisposition,
    };
    let close = proof.close();
    if close.stream != stream
        || proof.sender_count() == 0
        || stream.source().sender_ordinal() >= proof.sender_count()
        || sender_count.is_some_and(|count| count != proof.sender_count())
    {
        return Err(unit_route_failure(460));
    }
    let mut facts = ExchangeStreamFacts {
        receiver_closed: Some(close.disposition),
        ..Default::default()
    };
    if let ExchangeUnitCloseDisposition::Consumed { final_sequence } = close.disposition {
        facts.custody_through = final_sequence.get();
        facts.observed_end_sequence = Some(final_sequence);
    }
    validate_unit_facts(stream, facts)?;
    Ok(facts)
}

fn unit_claim_failure(claim: InboundFrameClaim) -> novarocks_execution_types::failure::FailureFact {
    match claim {
        InboundFrameClaim::NormallyClosed(_)
        | InboundFrameClaim::FailureStopped { .. }
        | InboundFrameClaim::NotHeld
        | InboundFrameClaim::Refused(_) => unit_route_failure(460),
    }
}

fn validate_unit_facts(
    stream: ExchangeStreamIdentity,
    facts: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeStreamFacts,
) -> Result<(), novarocks_execution_types::failure::FailureFact> {
    use novarocks_rpc_codec::exchange_unit_codec as codec;
    codec::decode_stream_state(
        &codec::encode_stream_state(codec::DecodedExchangeStreamState { stream, facts }),
        novarocks_rpc_codec::FieldPath::root("exchange_receiver_facts"),
    )
    .map(|_| ())
    .map_err(|_| unit_route_failure(462))
}

#[cfg(test)]
mod tests;
