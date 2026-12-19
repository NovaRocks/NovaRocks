use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use novarocks_execution::runtime::task::io::ExchangeFrameTransmitter;
#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime::task::io::exchange::ExchangeSendTestPhase;
use novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallActivity;

#[cfg(test)]
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use prost::Message;
use tokio_util::sync::CancellationToken;

#[cfg(novarocks_dev_controls)]
use novarocks_dev_controls::QueryLifecycleFaultKind;

use crate::{RpcClient, WorkerDataRuntime};

#[cfg(novarocks_dev_controls)]
pub(crate) struct ExchangeTestHooks {
    pub(crate) observations: Option<
        Arc<novarocks_worker_execution::test_observation_controls::WorkerObservationControls>,
    >,
    pub(crate) faults: Arc<novarocks_worker_execution::test_controls::RpcTestControls>,
}

pub(crate) fn grpc_exchange_transmitter(
    runtime: WorkerDataRuntime,
    send_timeout: Duration,
    capabilities: Arc<novarocks_worker::TaskInboundCapabilities>,
    #[cfg(novarocks_dev_controls)] test: Option<ExchangeTestHooks>,
) -> Arc<dyn ExchangeFrameTransmitter> {
    let grants = crate::exchange_grant_subscription::ExchangeGrantClients::new(
        runtime.clone(),
        send_timeout,
    );
    Arc::new(GrpcExchangeFrameTransmitter {
        runtime,
        send_timeout,
        capabilities,
        grants,
        #[cfg(novarocks_dev_controls)]
        test,
    })
}

struct GrpcExchangeFrameTransmitter {
    #[cfg(novarocks_dev_controls)]
    test: Option<ExchangeTestHooks>,
    runtime: WorkerDataRuntime,
    send_timeout: Duration,
    capabilities: Arc<novarocks_worker::TaskInboundCapabilities>,
    grants: Arc<crate::exchange_grant_subscription::ExchangeGrantClients>,
}

#[cfg(novarocks_dev_controls)]
fn observe_grant_only(
    observer: Option<&dyn novarocks_execution::runtime::exchange::TestEventObserver>,
    stream: novarocks_execution_types::ExchangeStreamIdentity,
    event: &str,
) {
    observe_grant_probe(observer, stream, event, format_args!(""));
}

#[cfg(novarocks_dev_controls)]
fn observe_grant_probe(
    observer: Option<&dyn novarocks_execution::runtime::exchange::TestEventObserver>,
    stream: novarocks_execution_types::ExchangeStreamIdentity,
    event: &str,
    suffix: std::fmt::Arguments<'_>,
) {
    let Some(observer) = observer.filter(|observer| observer.is_active()) else {
        return;
    };
    let source = stream.source().task();
    let destination = stream.destination();
    let execution = source.query_execution_id();
    observer.observe(&format!(
        "{} event={event} execution_id={}:{}:{} source={} source_stage={} source_task={} destination={} destination_stage={} destination_task={} node_id={} sender_ordinal={}{suffix}",
        novarocks_observation_markers::EXCHANGE_GRANT_ONLY_PROBE,
        execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
        source.worker_process_id(), source.stage_id().get(), source.task_id().get(),
        destination.worker_process_id(), destination.stage_id().get(), destination.task_id().get(),
        stream.destination_node().get(), stream.source().sender_ordinal(),
    ));
}

#[cfg(novarocks_dev_controls)]
impl GrpcExchangeFrameTransmitter {
    fn grant_probe(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
    ) -> Result<Option<novarocks_worker_execution::test_controls::RpcFaultClaim>, String> {
        self.claim_send_probe(
            stream,
            QueryLifecycleFaultKind::ExchangeDeliverBeforeRpcHold,
        )
    }

    fn claim_send_probe(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        kind: QueryLifecycleFaultKind,
    ) -> Result<Option<novarocks_worker_execution::test_controls::RpcFaultClaim>, String> {
        self.test.as_ref().map_or(Ok(None), |test| {
            let source = stream.source().task();
            test.faults.claim(
                kind,
                source.query_execution_id(),
                source.worker_process_id(),
                true,
            )
        })
    }

    fn probe_selector(
        scope: &novarocks_worker_execution::test_controls::RpcFaultClaim,
    ) -> Result<Option<[u32; 3]>, String> {
        use novarocks_dev_controls::target_binding::{
            exchange_probe_selector_path, read_exchange_probe_selector,
        };
        let path = exchange_probe_selector_path(scope.root(), scope.backend_index, &scope.token);
        match read_exchange_probe_selector(&path) {
            Ok(selection) => Ok(Some(selection)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    /// The selected probe waits inside its original RPC Data Unit call.
    /// The earlier pre-send control still owns strict-delivery scenarios.
    fn selected_probe_call_hold(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
    ) -> Result<Option<novarocks_worker_execution::test_controls::RpcFaultClaim>, String> {
        let Some(scope) = self.grant_probe(stream)? else {
            return Ok(None);
        };
        let Some(selected) = Self::probe_selector(&scope)? else {
            return Ok(None);
        };
        let actual = [
            stream.source().task().stage_id().get(),
            stream.destination().stage_id().get(),
            u32::try_from(stream.destination_node().get()).map_err(|error| error.to_string())?,
        ];
        if selected != actual {
            return Ok(None);
        }
        scope.record_hit()?;
        Ok(Some(scope))
    }

    fn probe_observer(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
    ) -> Result<Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>>, String>
    {
        self.test
            .as_ref()
            .and_then(|test| test.observations.as_deref())
            .map_or(Ok(None), |controls| {
                controls.observation_for(
                    novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str(),
                    stream.source().task().query_execution_id(),
                )
            })
    }
}

// The inner future (including a never-polled retry closure) is destroyed before
// the activity on completion, cancellation and data-runtime shutdown alike.
struct ExchangeCallFuture<F> {
    future: Option<Pin<Box<F>>>,
    activity: Option<ExchangeCallActivity>,
}
impl<F> ExchangeCallFuture<F> {
    fn finish(&mut self) {
        // If capture destruction panics, retain the original activity instead
        // of authoring a false exit while unwinding the remaining fields.
        let activity = ManuallyDrop::new(self.activity.take());
        let mut future = self.future.take();
        if let Some(owner) = activity
            .as_ref()
            .and_then(ExchangeCallActivity::task_memory)
        {
            if let Err(cause) = owner.run(|| drop(future.take())) {
                activity
                    .as_ref()
                    .unwrap()
                    .report_memory_binding_failure(cause);
                drop(future.take());
            }
        } else {
            match activity
                .as_ref()
                .and_then(ExchangeCallActivity::memory_observation)
            {
                Some(observation) => observation.run(|| drop(future)),
                None => drop(future),
            }
        }
        drop(ManuallyDrop::into_inner(activity));
    }
}
impl<F: Future<Output = ()>> Future for ExchangeCallFuture<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let future = this.future.as_mut().expect("live exchange call");
        let result = if let Some(activity) = this.activity.as_ref() {
            if let Some(memory) = activity.task_memory() {
                match memory.run(|| future.as_mut().poll(context)) {
                    Ok(result) => {
                        activity.report_memory_limit();
                        result
                    }
                    Err(cause) => {
                        activity.report_memory_binding_failure(cause);
                        Poll::Ready(())
                    }
                }
            } else if let Some(observation) = activity.memory_observation() {
                observation.run(|| future.as_mut().poll(context))
            } else {
                future.as_mut().poll(context)
            }
        } else {
            future.as_mut().poll(context)
        };
        if result.is_ready() {
            this.finish();
        }
        result
    }
}
impl<F> Drop for ExchangeCallFuture<F> {
    fn drop(&mut self) {
        self.finish();
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The original ExchangeCallActivity covers the transmitted future and its captures; see ADR-0218."
)]
fn spawn_exchange_call(
    runtime: &WorkerDataRuntime,
    activity: ExchangeCallActivity,
    future: impl Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let observation = activity.memory_observation().cloned();
    let build = || ExchangeCallFuture {
        future: Some(Box::pin(future)),
        activity: Some(activity),
    };
    let call = match &observation {
        Some(observation) => observation.run(build),
        None => build(),
    };
    // The original call retains its captures. Tokio's shared scheduling
    // storage follows the process service that sends the call.
    let spawn = || runtime.handle().spawn(call);
    match (runtime.transport_memory_observation(), observation) {
        (Some(owner), _) => owner.run_service(spawn),
        (None, Some(owner)) => owner.run(spawn),
        (None, None) => spawn(),
    }
}

#[cfg(novarocks_dev_controls)]
struct RpcSendTestHold {
    runtime: WorkerDataRuntime,
    scope: novarocks_worker_execution::test_controls::RpcFaultClaim,
    observer: Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>>,
    stream: novarocks_execution_types::ExchangeStreamIdentity,
}

#[cfg(novarocks_dev_controls)]
impl novarocks_execution::runtime::task::io::exchange::ExchangeSendTestHold for RpcSendTestHold {
    fn run(
        self: Box<Self>,
        stop: CancellationToken,
        activity: ExchangeCallActivity,
        release: Box<
            dyn FnOnce(Result<(), novarocks_execution_types::failure::FailureFact>) + Send,
        >,
    ) {
        let Self {
            runtime,
            scope,
            observer,
            stream,
        } = *self;
        spawn_exchange_call(&runtime, activity, async move {
            observe_grant_only(observer.as_deref(), stream, "dispatch_parked");
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    observe_grant_only(observer.as_deref(), stream, "parked_dispatch_stopped");
                }
                result = scope.wait_for_action_end() => {
                    observe_grant_only(observer.as_deref(), stream, "dispatch_unparked");
                    release(result.map_err(|_| unit_failure(
                        novarocks_execution_types::failure::FailureClass::Invariant, 464,
                    )));
                }
            }
        });
    }
}

impl ExchangeFrameTransmitter for GrpcExchangeFrameTransmitter {
    fn exchange_delivery_fits(
        &self,
        request: novarocks_execution::runtime::task::io::exchange_unit::ExchangeDeliverySizing<'_>,
    ) -> bool {
        novarocks_rpc_codec::exchange_unit_codec::delivery_encoded_len(
            request.stream,
            request.sender_count,
            request.sender_id,
            request.backend_number,
            request.units,
            request.terminal_end,
            request.backlog,
        )
        .is_some_and(|size| size <= self.runtime.message_limits().ordinary_request_max_bytes)
    }

    fn exchange_backlog_fits(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        backlog: &novarocks_execution_types::ordered_retained_stream::exchange::ExchangeBacklog,
    ) -> bool {
        novarocks_rpc_codec::exchange_unit_codec::backlog_registration_encoded_len(stream, backlog)
            <= self.runtime.message_limits().control_request_max_bytes
    }

    #[cfg(novarocks_dev_controls)]
    fn test_send_hold(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        phase: ExchangeSendTestPhase,
    ) -> Result<
        Option<Box<dyn novarocks_execution::runtime::task::io::exchange::ExchangeSendTestHold>>,
        novarocks_execution_types::failure::FailureFact,
    > {
        let control_failure = |_| {
            unit_failure(
                novarocks_execution_types::failure::FailureClass::Invariant,
                464,
            )
        };
        let kind = match phase {
            ExchangeSendTestPhase::BeforeDemand => {
                QueryLifecycleFaultKind::ExchangeDeliverBeforeDemandHold
            }
            ExchangeSendTestPhase::AfterCredit => {
                QueryLifecycleFaultKind::ExchangeDeliverBeforeRpcHold
            }
        };
        let Some(scope) = self
            .claim_send_probe(stream, kind)
            .map_err(control_failure)?
        else {
            return Ok(None);
        };
        if matches!(phase, ExchangeSendTestPhase::AfterCredit)
            && Self::probe_selector(&scope)
                .map_err(control_failure)?
                .is_some()
        {
            return Ok(None);
        }
        let observer = self.probe_observer(stream).map_err(control_failure)?;
        scope.record_hit().map_err(control_failure)?;
        Ok(Some(Box::new(RpcSendTestHold {
            runtime: self.runtime.clone(),
            scope,
            observer,
            stream,
        })))
    }

    #[cfg(novarocks_dev_controls)]
    fn test_send_backlog_sealed(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        retained_units: usize,
        retained_wire_bytes: usize,
    ) {
        let Ok(Some(_scope)) = self.claim_send_probe(
            stream,
            QueryLifecycleFaultKind::ExchangeDeliverBeforeDemandHold,
        ) else {
            return;
        };
        let Ok(Some(observer)) = self.probe_observer(stream) else {
            return;
        };
        observe_grant_probe(
            Some(observer.as_ref()),
            stream,
            "dispatch_backlog_sealed",
            format_args!(
                " retained_units={retained_units} retained_wire_bytes={retained_wire_bytes}"
            ),
        );
    }

    #[cfg(novarocks_dev_controls)]
    fn normal_close_accepted(
        &self,
        notice: novarocks_execution::runtime::task::io::exchange::ExchangeNormalCloseAccepted,
    ) {
        let stream = notice.stream;
        if notice.facts.receiver_closed.is_none()
            || notice.sender_count == 0
            || stream.source().sender_ordinal() >= notice.sender_count
            || self.runtime.native_trust().local_process_identity()
                != Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                    stream.source().task().worker_process_id(),
                ))
        {
            return;
        }
        // The original sender has already accepted these facts. Observation
        // authorization can suppress diagnostics, but cannot roll back that
        // acceptance or turn it into a new protocol failure.
        let Ok(Some(observer)) = self.probe_observer(stream) else {
            return;
        };
        observer.observe(&format!(
            "{} event=normal_close_validated destination_task={} attempt={} destination_task_key={} node_id={} sender_task_key={} sender_ordinal={} sender_count={} custody_through={} credit_end_offset={} close={:?}", novarocks_observation_markers::EXCHANGE_SNAPSHOT,
            stream.destination(), stream.destination().query_execution_id().attempt_id().get(),
            stream.destination_task_key(), stream.destination_node().get(),
            stream.source().task_key(), stream.source().sender_ordinal(),
            notice.sender_count, notice.facts.custody_through, notice.facts.credit_end_offset,
            notice.facts.receiver_closed,
        ));
    }

    fn deliver_unit(
        &self,
        frame: novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitFrame,
        stop: CancellationToken,
        activity: novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: novarocks_execution::runtime::task::io::exchange_unit::ExchangeDeliveryCallback,
    ) {
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeCallOutcome, ExchangeUnitReceipt,
        };
        use novarocks_rpc_codec::exchange_unit_codec as codec;
        let stream = frame.receiver.stream;
        let (Some(first), Some(last)) = (frame.receiver.units.first(), frame.receiver.units.last())
        else {
            done(ExchangeCallOutcome::Refused(unit_failure(
                novarocks_execution_types::failure::FailureClass::Invariant,
                464,
            )));
            return;
        };
        let request_range =
            novarocks_execution_types::ordered_retained_stream::exchange::ExchangeBatchRange {
                first: first.range.sequence,
                last: last.range.sequence,
            };
        // Keep the original pre-send binding check: a conflicting
        // observation scope still refuses this request before any I/O.
        #[cfg(novarocks_dev_controls)]
        let observer = match self.probe_observer(stream) {
            Ok(observer) => observer,
            Err(_) => {
                done(ExchangeCallOutcome::Refused(unit_failure(
                    novarocks_execution_types::failure::FailureClass::Invariant,
                    464,
                )));
                drop(activity);
                return;
            }
        };
        let local = self.runtime.native_trust().local_process_identity();
        if local
            != Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                stream.source().task().worker_process_id(),
            ))
        {
            done(ExchangeCallOutcome::Refused(unit_failure(
                novarocks_execution_types::failure::FailureClass::Data,
                451,
            )));
            drop(activity);
            return;
        }
        #[cfg(novarocks_dev_controls)]
        let probe_hold = match self.selected_probe_call_hold(stream) {
            Ok(hold) => hold,
            Err(_) => {
                done(ExchangeCallOutcome::Refused(unit_failure(
                    novarocks_execution_types::failure::FailureClass::Invariant,
                    464,
                )));
                return;
            }
        };
        let request = codec::encode_delivery_request(codec::DecodedExchangeUnitFrame {
            stream,
            sender_count: frame.receiver.sender_count,
            sender_id: frame.receiver.sender_id,
            backend_number: frame.receiver.backend_number,
            units: frame
                .receiver
                .units
                .into_iter()
                .map(|unit| codec::DecodedExchangeUnit {
                    range: unit.range,
                    payload: unit.payload,
                })
                .collect(),
            terminal_end: frame.receiver.terminal_end,
            backlog: frame.receiver.backlog,
        });
        if let Err(fact) = checked_envelope(&request, self.runtime.message_limits()) {
            done(ExchangeCallOutcome::Refused(fact));
            drop(activity);
            return;
        }
        if codec::decode_delivery_request(
            request.clone(),
            FieldPath::root("outgoing_exchange_unit"),
        )
        .is_err()
        {
            done(ExchangeCallOutcome::Refused(unit_failure(
                novarocks_execution_types::failure::FailureClass::Invariant,
                464,
            )));
            drop(activity);
            return;
        }
        let runtime = self.runtime.clone();
        let timeout = self.send_timeout;
        spawn_exchange_call(&self.runtime, activity, async move {
            #[cfg(novarocks_dev_controls)]
            if let Some(scope) = probe_hold {
                observe_grant_only(observer.as_deref(), stream, "dispatch_parked");
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => {
                        observe_grant_only(observer.as_deref(), stream, "parked_dispatch_stopped");
                        done(ExchangeCallOutcome::NotProcessed(
                            "selected probe stopped before its RPC call".into(),
                        ));
                        return;
                    }
                    released = scope.wait_for_action_end() => {
                        observe_grant_only(observer.as_deref(), stream, "dispatch_unparked");
                        if released.is_err() {
                            done(ExchangeCallOutcome::Refused(unit_failure(
                                novarocks_execution_types::failure::FailureClass::Invariant,
                                464,
                            )));
                            return;
                        }
                    }
                }
            }
            #[cfg(novarocks_dev_controls)]
            observe_grant_only(observer.as_deref(), stream, "deliver_started");
            let client = RpcClient::new_backend_endpoint(
                runtime,
                frame.destination.rpc_endpoint().clone(),
                stream.destination().worker_process_id(),
            );
            let outcome = match client
                .deliver_exchange_unit_async(request, timeout, stop)
                .await
            {
                Ok(response) => match codec::decode_delivery_response(
                    &response,
                    stream,
                    request_range,
                    FieldPath::root("exchange_unit_response"),
                ) {
                    Ok(codec::DecodedExchangeDeliveryOutcome::Observed { verdict, facts }) => {
                        #[cfg(novarocks_dev_controls)]
                        if facts.custody_through >= request_range.first.get() {
                            observe_grant_only(
                                observer.as_deref(),
                                stream,
                                "data_custody_received",
                            );
                        }
                        ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
                            request_range,
                            verdict,
                            facts,
                        })
                    }
                    Ok(codec::DecodedExchangeDeliveryOutcome::Refused(fact)) => {
                        ExchangeCallOutcome::Refused(fact)
                    }
                    Err(_) => ExchangeCallOutcome::Unknown(
                        "exchange unit response cannot be fully validated".into(),
                    ),
                },
                Err(crate::rpc_client::ExchangeRpcFailure::NotProcessed(detail)) => {
                    ExchangeCallOutcome::NotProcessed(detail)
                }
                Err(crate::rpc_client::ExchangeRpcFailure::Unknown(detail)) => {
                    ExchangeCallOutcome::Unknown(detail)
                }
            };
            done(outcome);
        });
    }

    fn register_unit_demands(
        &self,
        destination: novarocks_execution::runtime::endpoint::RuntimeEndpoint,
        entries: Vec<novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry>,
        stop: CancellationToken,
        activity: novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandCallback,
    ) {
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeDemandCallOutcome, ExchangeDemandOperation,
        };
        use novarocks_rpc_codec::exchange_unit_codec as codec;
        let streams = entries.iter().map(|entry| entry.stream).collect::<Vec<_>>();
        let Some(first) = streams.first().copied() else {
            done(ExchangeDemandCallOutcome::Refused(unit_failure(
                novarocks_execution_types::failure::FailureClass::Invariant,
                464,
            )));
            return;
        };
        let local = self.runtime.native_trust().local_process_identity();
        if streams.iter().any(|stream| {
            local
                != Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                    stream.source().task().worker_process_id(),
                ))
        }) {
            done(ExchangeDemandCallOutcome::Refused(unit_failure(
                novarocks_execution_types::failure::FailureClass::Data,
                451,
            )));
            return;
        }
        let stopping_one =
            entries.len() == 1 && entries[0].operation == ExchangeDemandOperation::StopSender;
        let entries = entries
            .into_iter()
            .map(|entry| codec::DecodedExchangeDemandEntry {
                stream: entry.stream,
                operation: match entry.operation {
                    ExchangeDemandOperation::Register(backlog) => {
                        codec::ExchangeDemandOperation::Backlog(backlog)
                    }
                    ExchangeDemandOperation::TerminalEnd(end) => {
                        codec::ExchangeDemandOperation::TerminalEnd(end)
                    }
                    ExchangeDemandOperation::StopSender => {
                        codec::ExchangeDemandOperation::StopSender
                    }
                },
            })
            .collect::<Vec<_>>();
        let request = match codec::encode_demand_request(
            &entries,
            FieldPath::root("outgoing_exchange_demands"),
        ) {
            Ok(request) => request,
            Err(_) => {
                done(ExchangeDemandCallOutcome::Refused(unit_failure(
                    novarocks_execution_types::failure::FailureClass::Invariant,
                    464,
                )));
                return;
            }
        };
        if let Err(fact) = checked_envelope_size(
            &request,
            self.runtime.message_limits().control_request_max_bytes,
        ) {
            done(ExchangeDemandCallOutcome::Refused(fact));
            return;
        }
        // Encoding is complete before the asynchronous request takes over.
        drop(entries);
        // Same-process routing still uses RPC for data and ordinary
        // control. Only the exact installed route's stop proof discharges
        // this already-stopped stream's debt locally.
        if stopping_one
            && first.source().task().query_execution_id()
                == first.destination().query_execution_id()
            && local
                == Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                    first.destination().worker_process_id(),
                ))
            && matches!(
                self.capabilities.claim_stream(first),
                Err(novarocks_worker::InboundFrameClaim::FailureStopped { .. })
            )
        {
            done(ExchangeDemandCallOutcome::RouteRetired(first));
            return;
        }
        let runtime = self.runtime.clone();
        let timeout = self.send_timeout;
        #[cfg(novarocks_dev_controls)]
        let observer = self
            .grant_probe(first)
            .ok()
            .flatten()
            .and_then(|_| self.probe_observer(first).ok().flatten());
        spawn_exchange_call(&self.runtime, activity, async move {
            #[cfg(novarocks_dev_controls)]
            observe_grant_only(
                observer.as_deref(),
                first,
                if stopping_one {
                    "stop_started"
                } else {
                    "demand_started"
                },
            );
            let outcome = async move {
                let client = RpcClient::new_backend_endpoint(
                    runtime,
                    destination.rpc_endpoint().clone(),
                    first.destination().worker_process_id(),
                );
                match client
                    .register_exchange_demand_async(request, timeout, stop)
                    .await
                {
                    Ok(response) => match codec::decode_demand_response(
                        &response,
                        &streams,
                        FieldPath::root("exchange_demand_response"),
                    ) {
                        Ok(results) => ExchangeDemandCallOutcome::Observed(
                            results
                                .into_iter()
                                .map(|result| (result.stream, result.outcome))
                                .collect(),
                        ),
                        Err(_) => ExchangeDemandCallOutcome::Unknown(
                            "exchange demand response cannot be fully validated".into(),
                        ),
                    },
                    Err(crate::rpc_client::ExchangeRpcFailure::NotProcessed(detail)) => {
                        ExchangeDemandCallOutcome::NotProcessed(detail)
                    }
                    Err(crate::rpc_client::ExchangeRpcFailure::Unknown(detail)) => {
                        ExchangeDemandCallOutcome::Unknown(detail)
                    }
                }
            }
            .await;
            #[cfg(novarocks_dev_controls)]
            observe_grant_only(
                observer.as_deref(),
                first,
                if stopping_one {
                    "stop_exited"
                } else {
                    "demand_exited"
                },
            );
            done(outcome);
        });
    }

    fn watch_unit_facts(
        &self,
        destination: novarocks_execution::runtime::endpoint::RuntimeEndpoint,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        wake: novarocks_execution::runtime::task::io::exchange_unit::ExchangeGrantWake,
    ) -> Result<(), novarocks_execution_types::failure::FailureFact> {
        #[cfg(novarocks_dev_controls)]
        if self.grant_probe(stream).ok().flatten().is_some()
            && let Ok(Some(observer)) = self.probe_observer(stream)
        {
            return self.grants.watch(destination, stream, Arc::new(move |notice| {
                if matches!(&notice, novarocks_execution::runtime::task::io::exchange_unit::ExchangeGrantNotice::Facts(_)) {
                    observe_grant_only(Some(observer.as_ref()), stream, "grant_observed");
                }
                wake(notice);
            }));
        }
        self.grants.watch(destination, stream, wake)
    }

    fn forget_unit_facts(&self, stream: novarocks_execution_types::ExchangeStreamIdentity) {
        self.grants.forget(stream);
    }

    fn schedule_unit_retry(
        &self,
        delay: Duration,
        activity: novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<(), novarocks_execution_types::failure::FailureFact> {
        spawn_exchange_call(&self.runtime, activity, async move {
            tokio::time::sleep(delay).await;
            task();
        });
        Ok(())
    }
}

fn unit_failure(
    class: novarocks_execution_types::failure::FailureClass,
    code: u16,
) -> novarocks_execution_types::failure::FailureFact {
    crate::exchange_grant_subscription::exchange_failure(class, code)
}

fn checked_envelope(
    value: &impl Message,
    limits: crate::TransportMessageLimits,
) -> Result<(), novarocks_execution_types::failure::FailureFact> {
    checked_envelope_size(value, limits.ordinary_request_max_bytes)
}

fn checked_envelope_size(
    value: &impl Message,
    limit: usize,
) -> Result<(), novarocks_execution_types::failure::FailureFact> {
    if value.encoded_len() > limit {
        Err(unit_failure(
            novarocks_execution_types::failure::FailureClass::Resource,
            463,
        ))
    } else {
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use bytes::Bytes;
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::task::io::exchange_unit::{
        ExchangeCallActivity, ExchangeCallOutcome, ExchangeUnitFrame, ExchangeUnitReceiverFrame,
    };
    use novarocks_execution_types::ordered_retained_stream::exchange::{
        ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeStreamFacts,
        ExchangeUnitCloseDisposition, ExchangeUnitRange, ExchangeUnitSequence,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{
        ExchangeSource, ExchangeStreamIdentity, FragmentNodeId, TaskIdentity,
    };
    use novarocks_rpc_codec::exchange_unit_codec as codec;

    #[test]
    fn checked_envelope_uses_the_runtime_request_limit() {
        use novarocks_execution_types::failure::FailureClass;
        let source = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let destination = TaskIdentity::new(
            source.query_execution_id(),
            StageId::new(2).unwrap(),
            TaskId::new(2).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let stream = ExchangeStreamIdentity::try_new(
            ExchangeSource::new(source, UniqueId::new(1, 1), 0),
            destination,
            UniqueId::new(2, 2),
            FragmentNodeId::new(1),
        )
        .unwrap();
        let mut limits = crate::TransportMessageLimits::DEFAULT;
        limits.ordinary_request_max_bytes = 4096;
        let make = |payload: Bytes| {
            codec::encode_delivery_request(codec::DecodedExchangeUnitFrame {
                stream,
                sender_count: 1,
                sender_id: 0,
                backend_number: 0,
                units: vec![codec::DecodedExchangeUnit {
                    range: ExchangeUnitRange {
                        sequence: ExchangeUnitSequence::FIRST,
                        start_offset: 0,
                        wire_bytes: payload.len() as u64,
                    },
                    payload,
                }],
                terminal_end: None,
                backlog: None,
            })
        };
        assert!(checked_envelope(&make(Bytes::from_static(b"abc")), limits).is_ok());
        let large = make(Bytes::from(vec![9u8; 5000]));
        let error = checked_envelope(&large, limits).expect_err("over the request limit");
        assert_eq!(error.class(), FailureClass::Resource);
        assert_eq!(error.reason().code(), 463);
    }

    fn task() -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }
    pub(crate) fn unit_frame() -> ExchangeUnitFrame {
        let destination = task();
        let source = TaskIdentity::new(
            destination.query_execution_id(),
            StageId::new(2).unwrap(),
            TaskId::new(2).unwrap(),
            destination.worker_process_id(),
        );
        let stream = ExchangeStreamIdentity::try_new(
            ExchangeSource::new(source, UniqueId::new(21, 22), 1),
            destination,
            UniqueId::new(11, 12),
            FragmentNodeId::new(7),
        )
        .unwrap();
        ExchangeUnitFrame {
            destination: novarocks_execution::runtime::endpoint::RuntimeEndpoint::new(
                "127.0.0.1",
                9090,
            )
            .unwrap(),
            receiver: ExchangeUnitReceiverFrame::test_single_unit(
                stream,
                2,
                4,
                15,
                Bytes::from_static(b"abc"),
                true,
            ),
        }
    }

    pub(crate) fn unit_frame_descriptor(
        stream: ExchangeStreamIdentity,
    ) -> novarocks_execution_types::TaskDescriptor {
        use novarocks_execution_types::{
            ExchangeDeliveryRequirement, ExchangeInbound, ExchangeTopology, TaskDescriptor,
        };
        let other = TaskIdentity::new(
            stream.source().task().query_execution_id(),
            stream.source().task().stage_id(),
            TaskId::new(3).unwrap(),
            stream.source().task().worker_process_id(),
        );
        let input = ExchangeInbound::try_new(
            stream.destination_node(),
            vec![
                ExchangeSource::new(other, UniqueId::new(31, 32), 0),
                stream.source(),
            ],
            ExchangeDeliveryRequirement::MustDrain,
        )
        .unwrap();
        TaskDescriptor::try_new(
            stream.destination(),
            stream.destination_task_key(),
            std::num::NonZeroUsize::MIN,
            Vec::new(),
            ExchangeTopology::try_new(Vec::new(), vec![input]).unwrap(),
        )
        .unwrap()
    }
    fn response(
        frame: &ExchangeUnitFrame,
        closed: ExchangeUnitCloseDisposition,
    ) -> proto::DeliverExchangeUnitResponse {
        let observed_end_sequence = match closed {
            ExchangeUnitCloseDisposition::Withdrawn => None,
            ExchangeUnitCloseDisposition::Consumed { final_sequence } => Some(final_sequence),
        };
        codec::encode_delivery_response(
            frame.receiver.stream,
            frame.receiver.request_range().unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed {
                verdict: ExchangeAdmissionVerdict::Idempotent,
                facts: ExchangeStreamFacts {
                    custody_through: observed_end_sequence.map_or(0, ExchangeUnitSequence::get),
                    observed_end_sequence,
                    receiver_closed: Some(closed),
                    ..Default::default()
                },
            },
        )
    }
    fn state(reply: &mut proto::DeliverExchangeUnitResponse) -> &mut proto::ExchangeStreamState {
        let proto::deliver_exchange_unit_response::Outcome::Observed(observed) =
            reply.outcome.as_mut().unwrap()
        else {
            panic!("observed reply")
        };
        observed.state.as_mut().unwrap()
    }
    fn decode(
        frame: &ExchangeUnitFrame,
        reply: &proto::DeliverExchangeUnitResponse,
    ) -> Result<codec::DecodedExchangeDeliveryOutcome, novarocks_rpc_codec::ProtocolError> {
        codec::decode_delivery_response(
            reply,
            frame.receiver.stream,
            frame.receiver.request_range().unwrap(),
            FieldPath::root("test"),
        )
    }

    struct ExitCapture(Arc<std::sync::Mutex<Vec<&'static str>>>);
    impl Drop for ExitCapture {
        fn drop(&mut self) {
            self.0.lock().unwrap().push("capture");
        }
    }

    struct ReadyCall(ExitCapture);
    impl Future for ReadyCall {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            // Keep the capture in the completed future until its real Drop.
            let _ = &self.0;
            Poll::Ready(())
        }
    }

    #[test]
    fn completed_exchange_call_drops_captures_before_its_activity() {
        let runtime = crate::worker_test_support::test_worker_data_runtime();
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let activity_events = events.clone();
        let job = spawn_exchange_call(
            &runtime,
            ExchangeCallActivity::for_test(move || {
                activity_events.lock().unwrap().push("activity")
            }),
            ReadyCall(ExitCapture(events.clone())),
        );
        runtime.block_on(job).unwrap();
        assert_eq!(*events.lock().unwrap(), ["capture", "activity"]);
    }

    #[test]
    fn exchange_poll_and_capture_drop_use_the_original_task_scope() {
        use novarocks_memory::attribution::AttributingAllocator;
        use novarocks_memory::lane::RecordRef;
        use std::alloc::{GlobalAlloc, Layout, System};

        fn origin() -> RecordRef {
            let allocator = AttributingAllocator::new(System);
            let layout = Layout::from_size_align(1024, 8).unwrap();
            // SAFETY: a valid nonzero layout with the exact paired release.
            let block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            // SAFETY: this allocator initialized the source tail for the tagged block.
            let source = unsafe { RecordRef::read(block.add(layout.size())) };
            // SAFETY: release the original block under its original allocator and layout.
            unsafe { allocator.dealloc(block, layout) };
            source
        }

        #[derive(Default)]
        struct WorkFacts {
            polls: Vec<RecordRef>,
            capture: Option<RecordRef>,
            activity: Option<RecordRef>,
        }
        struct PendingCall(Arc<std::sync::Mutex<WorkFacts>>);
        impl Future for PendingCall {
            type Output = ();

            fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
                self.0.lock().unwrap().polls.push(origin());
                Poll::Pending
            }
        }
        impl Drop for PendingCall {
            fn drop(&mut self) {
                self.0.lock().unwrap().capture = Some(origin());
            }
        }

        use novarocks_memory::{
            AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
        };

        let manager = LocalMemoryManager::for_worker(1 << 20, 0, 1 << 19).unwrap();
        let query = manager.open_query(ExternalRef::new(81, 93), None).unwrap();
        let attempt = Arc::new(AttemptMemoryLimit::new());
        let owner = query
            .open_memory_context(&attempt, MemoryConsumer::Stage(1))
            .unwrap();
        let outer = query
            .open_memory_context(&attempt, MemoryConsumer::Stage(2))
            .unwrap();
        let expected_owner = owner.record_ref();
        let expected_outer = outer.record_ref();

        for attempted_poll in [true, false] {
            let facts = Arc::new(std::sync::Mutex::new(WorkFacts::default()));
            let activity_facts = facts.clone();
            let mut call = ExchangeCallFuture {
                future: Some(Box::pin(PendingCall(facts.clone()))),
                activity: Some(ExchangeCallActivity::for_test_with_task_memory(
                    owner.clone(),
                    move || {
                        let mut facts = activity_facts.lock().unwrap();
                        assert_eq!(facts.capture, Some(expected_owner));
                        facts.activity = Some(origin());
                    },
                )),
            };
            outer
                .run(|| {
                    if attempted_poll {
                        let mut context = Context::from_waker(std::task::Waker::noop());
                        assert_eq!(Pin::new(&mut call).poll(&mut context), Poll::Pending);
                        assert_eq!(origin(), expected_outer);
                    }
                    drop(call);
                    assert_eq!(origin(), expected_outer);
                })
                .unwrap();
            assert_eq!(query.accounted_bytes(), 0);
            let facts = facts.lock().unwrap();
            assert_eq!(facts.polls.len(), usize::from(attempted_poll));
            assert!(facts.polls.iter().all(|record| *record == expected_owner));
            assert_eq!(facts.activity, Some(expected_outer));
        }
    }

    #[test]
    fn a_panicking_capture_destructor_does_not_report_activity_exit() {
        struct PanickingCapture;
        impl Future for PanickingCapture {
            type Output = ();
            fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
                Poll::Pending
            }
        }
        impl Drop for PanickingCapture {
            fn drop(&mut self) {
                panic!("capture destruction failed");
            }
        }
        let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let exit = exited.clone();
        let call = ExchangeCallFuture {
            future: Some(Box::pin(PanickingCapture)),
            activity: Some(ExchangeCallActivity::for_test(move || {
                exit.store(true, std::sync::atomic::Ordering::Release);
            })),
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(call)));
        assert!(outcome.is_err());
        assert!(!exited.load(std::sync::atomic::Ordering::Acquire));
    }
    #[test]
    fn runtime_shutdown_drops_a_sleeping_retry_capture_before_its_activity() {
        let carrier = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let runtime = WorkerDataRuntime::new(
            carrier.handle().clone(),
            crate::worker_test_support::test_backend_rpc_trust(),
            crate::WorkerRpcTransport::Plaintext,
            crate::TransportMessageLimits::DEFAULT,
        );
        let transmitter = grpc_exchange_transmitter(
            runtime,
            Duration::from_secs(1),
            novarocks_worker::TaskInboundCapabilities::new(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let activity_events = events.clone();
        let capture = ExitCapture(events.clone());
        transmitter
            .schedule_unit_retry(
                Duration::from_secs(3600),
                ExchangeCallActivity::for_test(move || {
                    activity_events.lock().unwrap().push("activity")
                }),
                Box::new(move || {
                    drop(capture);
                    panic!("shutdown must cancel the sleeping retry");
                }),
            )
            .unwrap();
        carrier.block_on(async {
            tokio::task::yield_now().await;
        });
        assert!(events.lock().unwrap().is_empty());
        drop(carrier);
        assert_eq!(*events.lock().unwrap(), ["capture", "activity"]);
    }
    #[test]
    fn missing_frozen_sender_process_is_refused_before_tcp_dial() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut frame = unit_frame();
        frame.destination =
            novarocks_execution::runtime::endpoint::RuntimeEndpoint::from_socket_addr(
                listener.local_addr().unwrap(),
            );
        let transmitter = grpc_exchange_transmitter(
            crate::worker_test_support::test_worker_data_runtime(),
            Duration::from_secs(1),
            novarocks_worker::TaskInboundCapabilities::new(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let exit = exited.clone();
        transmitter.deliver_unit(
            frame,
            CancellationToken::new(),
            ExchangeCallActivity::for_test(move || {
                exit.store(true, std::sync::atomic::Ordering::Release);
            }),
            Box::new(move |outcome| tx.send(outcome).unwrap()),
        );
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
            ExchangeCallOutcome::Refused(_)
        ));
        assert!(exited.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    #[test]
    fn stalled_control_cancellation_keeps_activity_until_callback_and_capture_exit() {
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeDemandCallOutcome, ExchangeDemandEntry, ExchangeDemandOperation,
        };
        use std::io::{Read, Write};
        use std::sync::mpsc;
        use std::time::Instant;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let frame = unit_frame();
        let stream = frame.receiver.stream;
        let runtime = crate::worker_test_support::test_worker_data_runtime();
        runtime
            .native_trust()
            .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                stream.source().task().worker_process_id(),
            ))
            .unwrap();
        let transmitter = grpc_exchange_transmitter(
            runtime,
            Duration::from_secs(3),
            novarocks_worker::TaskInboundCapabilities::new(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let (outcome_tx, outcome_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let (exit_tx, exit_rx) = mpsc::sync_channel(1);
        let stop = CancellationToken::new();
        transmitter.register_unit_demands(
            novarocks_execution::runtime::endpoint::RuntimeEndpoint::from_socket_addr(
                listener.local_addr().unwrap(),
            ),
            vec![ExchangeDemandEntry {
                stream,
                operation: ExchangeDemandOperation::StopSender,
            }],
            stop.clone(),
            ExchangeCallActivity::for_test(move || {
                exit_tx.send(()).unwrap();
            }),
            Box::new(move |outcome| {
                outcome_tx.send(outcome).unwrap();
                // Keep this actual callback/capture alive after reporting its
                // outcome. The activity must still belong to this same call.
                release_rx.recv().unwrap();
            }),
        );
        let accept_deadline = Instant::now() + Duration::from_secs(1);
        let mut accepted = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < accept_deadline, "control did not connect");
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("control blackhole accept failed: {error}"),
            }
        };
        accepted
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut preface = [0; 24];
        accepted.read_exact(&mut preface).unwrap();
        assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        accepted.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
        // Use the existing RPC client's H2 request barrier: a connected
        // socket alone would still permit pre-send cancellation.
        loop {
            let mut header = [0; 9];
            accepted.read_exact(&mut header).unwrap();
            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
            let mut payload = vec![0; length as usize];
            accepted.read_exact(&mut payload).unwrap();
            let stream_id = u32::from_be_bytes(header[5..9].try_into().unwrap()) & 0x7fff_ffff;
            if header[3] == 1 && stream_id != 0 {
                break;
            }
        }
        stop.cancel();
        let outcome = outcome_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(
            matches!(outcome, ExchangeDemandCallOutcome::Unknown(_)),
            "{outcome:?}"
        );
        assert!(matches!(exit_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        release_tx.send(()).unwrap();
        exit_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        drop(accepted);
    }

    #[test]
    fn only_the_exact_local_destination_abort_fence_retires_stop_without_dialing() {
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeDemandCallOutcome, ExchangeDemandEntry, ExchangeDemandOperation,
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut frame = unit_frame();
        frame.destination =
            novarocks_execution::runtime::endpoint::RuntimeEndpoint::from_socket_addr(
                listener.local_addr().unwrap(),
            );
        let stream = frame.receiver.stream;
        let runtime = crate::worker_test_support::test_worker_data_runtime();
        runtime
            .native_trust()
            .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                stream.source().task().worker_process_id(),
            ))
            .unwrap();
        let capabilities = novarocks_worker::TaskInboundCapabilities::new();
        let transmitter = grpc_exchange_transmitter(
            runtime,
            Duration::from_secs(1),
            capabilities.clone(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let call = |stream, operation| {
            let stop = CancellationToken::new();
            stop.cancel();
            let (tx, rx) = std::sync::mpsc::channel();
            transmitter.register_unit_demands(
                frame.destination.clone(),
                vec![ExchangeDemandEntry { stream, operation }],
                stop,
                ExchangeCallActivity::for_test(|| {}),
                Box::new(move |outcome| tx.send(outcome).unwrap()),
            );
            rx.recv_timeout(Duration::from_secs(2)).unwrap()
        };
        let node_execution = novarocks_execution_types::NodeExecutionRef::new(
            stream.destination().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            stream.destination().worker_process_id(),
        );
        // Missing metadata and normal release provide no retirement proof.
        assert!(matches!(
            call(stream, ExchangeDemandOperation::StopSender),
            ExchangeDemandCallOutcome::NotProcessed(_)
        ));
        let descriptor = unit_frame_descriptor(stream);
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        capabilities.close_node_execution(node_execution);
        assert!(matches!(
            call(stream, ExchangeDemandOperation::StopSender),
            ExchangeDemandCallOutcome::NotProcessed(_)
        ));
        let other_execution = QueryExecutionId::new(
            node_execution.query_execution_id().query_id(),
            AttemptId::new(2).unwrap(),
        )
        .unwrap();
        capabilities.abort_node_execution(novarocks_execution_types::NodeExecutionRef::new(
            other_execution,
            node_execution.coordinator_process_id(),
            node_execution.worker_process_id(),
        ));
        assert!(matches!(
            call(stream, ExchangeDemandOperation::StopSender),
            ExchangeDemandCallOutcome::NotProcessed(_)
        ));
        // The original positive abort fences all routes and late installation
        // even after their receiver descriptors have actually been removed.
        capabilities.abort_node_execution(node_execution);
        capabilities.remove(&descriptor);
        assert!(
            matches!(call(stream, ExchangeDemandOperation::StopSender), ExchangeDemandCallOutcome::RouteRetired(actual) if actual == stream)
        );
        let remote = TaskIdentity::new(
            stream.destination().query_execution_id(),
            stream.destination().stage_id(),
            stream.destination().task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let remote_stream = ExchangeStreamIdentity::try_new(
            stream.source(),
            remote,
            stream.destination_task_key(),
            stream.destination_node(),
        )
        .unwrap();
        assert!(matches!(
            call(remote_stream, ExchangeDemandOperation::StopSender),
            ExchangeDemandCallOutcome::NotProcessed(_)
        ));
        let demand = ExchangeBacklog {
            next_sequence: ExchangeUnitSequence::FIRST,
            start_offset: 0,
            pending_wire_bytes: 1,
            head_wire_bytes: 1,
            following_wire_lengths: Vec::new(),
        };
        assert!(matches!(
            call(stream, ExchangeDemandOperation::Register(demand)),
            ExchangeDemandCallOutcome::NotProcessed(_)
        ));
        capabilities.forget_node_execution(node_execution);
        assert!(matches!(
            call(stream, ExchangeDemandOperation::StopSender),
            ExchangeDemandCallOutcome::NotProcessed(_)
        ));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn exact_normal_close_names_only_one_destination_stream() {
        let frame = unit_frame();
        let reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
        assert!(
            matches!(decode(&frame,&reply).unwrap(),codec::DecodedExchangeDeliveryOutcome::Observed {facts,..} if facts.receiver_closed==Some(ExchangeUnitCloseDisposition::Withdrawn))
        );
        let mut other = frame.clone();
        other.receiver.stream = ExchangeStreamIdentity::try_new(
            frame.receiver.stream.source(),
            task(),
            UniqueId::new(31, 32),
            frame.receiver.stream.destination_node(),
        )
        .unwrap();
        assert!(decode(&other, &reply).is_err());
    }
    #[test]
    fn stale_process_wrong_sender_and_wrong_request_sequence_never_become_normal_close() {
        let frame = unit_frame();
        for mutation in 0..4 {
            let mut reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
            match mutation {
                0 => {
                    state(&mut reply).stream.as_mut().unwrap().destination_task =
                        Some(novarocks_rpc_codec::identity::encode_task_identity(task()))
                }
                1 => state(&mut reply).stream.as_mut().unwrap().sender_ordinal += 1,
                2 => {
                    state(&mut reply)
                        .stream
                        .as_mut()
                        .unwrap()
                        .source_task_key_lo += 1
                }
                _ => reply.last_sequence += 1,
            }
            assert!(decode(&frame, &reply).is_err());
        }
    }
    #[test]
    fn missing_or_unfrozen_destination_proof_fails_closed() {
        let frame = unit_frame();
        for missing in 0..3 {
            let mut reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
            match missing {
                0 => state(&mut reply).stream.as_mut().unwrap().destination_task = None,
                1 => state(&mut reply).stream = None,
                _ => reply.outcome = None,
            }
            assert!(decode(&frame, &reply).is_err());
        }
    }
    #[test]
    fn normal_close_requires_disposition_and_preserves_consumed_final_sequence() {
        let frame = unit_frame();
        let final_sequence = ExchangeUnitSequence::try_new(5).unwrap();
        let valid = response(
            &frame,
            ExchangeUnitCloseDisposition::Consumed { final_sequence },
        );
        assert!(
            matches!(decode(&frame,&valid).unwrap(),codec::DecodedExchangeDeliveryOutcome::Observed{facts,..} if facts.receiver_closed==Some(ExchangeUnitCloseDisposition::Consumed{final_sequence}))
        );
        let mut missing = valid.clone();
        state(&mut missing)
            .receiver_closed
            .as_mut()
            .unwrap()
            .disposition = None;
        assert!(decode(&frame, &missing).is_err());
        let mut zero = valid;
        state(&mut zero)
            .receiver_closed
            .as_mut()
            .unwrap()
            .disposition = Some(proto::exchange_unit_receiver_closed::Disposition::Consumed(
            proto::ExchangeUnitConsumed { final_sequence: 0 },
        ));
        assert!(decode(&frame, &zero).is_err());
    }
}
