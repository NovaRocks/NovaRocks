use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime::task::io::exchange::ExchangeSendTestPhase;
use novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallActivity;
use novarocks_execution::runtime::task::io::{
    ExchangeFrameTransmitter, TaskIoError, TaskIoErrorKind, TaskIoOperation,
};

use crate::rpc_client::PeerRpcFailure;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::rpc::RpcMethod;
use prost::Message;
use tokio_util::sync::CancellationToken;

#[cfg(novarocks_dev_controls)]
use novarocks_dev_controls::QueryLifecycleFaultKind;

use crate::{RpcClient, WorkerDataRuntime};

#[cfg(novarocks_dev_controls)]
pub struct ExchangeTestHooks {
    pub observations: Option<
        Arc<novarocks_worker_execution::test_observation_controls::WorkerObservationControls>,
    >,
    pub faults: Arc<novarocks_worker_execution::test_controls::RpcTestControls>,
}

pub fn grpc_exchange_transmitter(
    runtime: WorkerDataRuntime,
    send_timeout: Duration,
    #[cfg(novarocks_dev_controls)] test: Option<ExchangeTestHooks>,
) -> Arc<dyn ExchangeFrameTransmitter> {
    let grants = crate::exchange_grant_subscription::ExchangeGrantClients::new(
        runtime.clone(),
        send_timeout,
    );
    Arc::new(GrpcExchangeFrameTransmitter {
        runtime,
        send_timeout,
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
        // Declared before the captures, so it outlives them on every path.
        let activity = self.activity.take();
        let mut future = self.future.take();
        let mut panicked = false;
        let mut release = || {
            if let Some(future) = future.take()
                && let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(future)))
            {
                panicked = true;
                discard_panic(payload);
            }
        };
        if let Some(call) = &activity
            && let Some(owner) = call.task_memory()
        {
            if let Err(cause) = owner.run(&mut release) {
                call.report_memory_binding_failure(cause);
                release();
            }
        } else if let Some(observation) = activity
            .as_ref()
            .and_then(ExchangeCallActivity::memory_observation)
        {
            observation.run(&mut release);
        } else {
            release();
        }
        if panicked {
            const DETAIL: &str = "exchange call captures panicked while they were dropped";
            tracing::warn!("{DETAIL}");
            if let Some(activity) = &activity {
                activity.report_cleanup(TaskIoError::new(
                    TaskIoOperation::ExchangeTransmit,
                    TaskIoErrorKind::Internal,
                    DETAIL,
                ));
            }
        }
        drop(activity);
    }
}

fn discard_panic(payload: Box<dyn Any + Send>) {
    if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        // The payload's destructor panicked too. Leak what it raised, because
        // dropping that may panic again.
        std::mem::forget(secondary);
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
    reason = "The original ExchangeCallActivity covers the transmitted future and its captures; only a send-bounded stop notice carries none; see ADR-0218."
)]
fn spawn_exchange_call(
    runtime: &WorkerDataRuntime,
    activity: Option<ExchangeCallActivity>,
    future: impl Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let observation = activity
        .as_ref()
        .and_then(ExchangeCallActivity::memory_observation)
        .cloned();
    let build = || ExchangeCallFuture {
        future: Some(Box::pin(future)),
        activity,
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
        spawn_exchange_call(&runtime, Some(activity), async move {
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
            request.units,
            request.terminal_end,
            request.backlog,
        )
        .is_some_and(|size| size <= request.target_bytes)
    }

    fn exchange_backlog_fits(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        backlog: &novarocks_execution_types::ordered_retained_stream::exchange::ExchangeBacklog,
    ) -> bool {
        novarocks_rpc_codec::exchange_unit_codec::backlog_registration_encoded_len(stream, backlog)
            <= RpcMethod::RegisterExchangeDemand
                .limits(self.runtime.message_limits())
                .request_max_bytes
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
            || self.runtime.rpc_trust().local_process_identity()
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
            stream.destination().task_key(), stream.destination_node().get(),
            stream.source().task().task_key(), stream.source().sender_ordinal(),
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
        use novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallOutcome;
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
        let local = self.runtime.rpc_trust().local_process_identity();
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
        #[cfg(novarocks_dev_controls)]
        let units = observer.as_ref().map(|_| {
            frame
                .receiver
                .units
                .iter()
                .map(|unit| unit.range.wire_bytes.to_string())
                .collect::<Vec<_>>()
                .join(",")
        });
        let request = codec::encode_delivery_request(codec::DecodedExchangeUnitFrame {
            stream,
            sender_count: frame.receiver.sender_count,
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
        spawn_exchange_call(&self.runtime, Some(activity), async move {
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
            #[cfg(novarocks_dev_controls)]
            let attempt = |event: &str, custody: Option<u64>| {
                if let (Some(observer), Some(units)) = (observer.as_deref(), units.as_deref()) {
                    let execution = stream.destination().query_execution_id();
                    let id = execution.query_id();
                    observer.observe(&format!("{} event={event} execution_id={}:{}:{} backend={} source_task_key={} destination_task_key={} sender_ordinal={} node_id={} first={} last={} wire_bytes={units} custody={}",
                        novarocks_observation_markers::EXCHANGE_DELIVERY_ATTEMPT,
                        id.high(),id.low(),execution.attempt_id().get(),stream.destination().worker_process_id(),
                        stream.source().task().task_key(),stream.destination().task_key(),stream.source().sender_ordinal(),stream.destination_node().get(),
                        request_range.first.get(),request_range.last.get(),custody.map_or_else(||"none".into(),|n|n.to_string())));
                }
            };
            #[cfg(novarocks_dev_controls)]
            attempt("attempt", None);
            let response = client
                .deliver_exchange_unit_async(request, timeout, stop)
                .await;
            #[cfg(novarocks_dev_controls)]
            let job_full = matches!(
                &response,
                Err(PeerRpcFailure::Busy(
                    novarocks_rpc_transport::ingress::IngressRejection::DataJobsFull
                ))
            );
            let outcome = match response {
                Ok(response) => {
                    let outcome = delivery_outcome(&response, stream, request_range);
                    #[cfg(novarocks_dev_controls)]
                    if let ExchangeCallOutcome::Observed(receipt) = &outcome
                        && receipt.facts.custody_through >= request_range.first.get()
                    {
                        observe_grant_only(observer.as_deref(), stream, "data_custody_received");
                    }
                    outcome
                }
                Err(PeerRpcFailure::Refused { submitted, status }) => {
                    ExchangeCallOutcome::Refused(peer_refusal(submitted, status))
                }
                Err(PeerRpcFailure::Busy(marker)) => {
                    ExchangeCallOutcome::NotProcessed(format!("peer busy: {marker:?}").into())
                }
                Err(PeerRpcFailure::NotProcessed(detail)) => {
                    ExchangeCallOutcome::NotProcessed(detail)
                }
                Err(PeerRpcFailure::Unknown(detail)) => ExchangeCallOutcome::Unknown(detail),
            };
            #[cfg(novarocks_dev_controls)]
            match &outcome {
                ExchangeCallOutcome::Observed(receipt) => {
                    attempt("ack", Some(receipt.facts.custody_through))
                }
                ExchangeCallOutcome::NotProcessed(_) if job_full => attempt("data_jobs_full", None),
                ExchangeCallOutcome::NotProcessed(_) => attempt("not_processed", None),
                ExchangeCallOutcome::Refused(_) => attempt("refused", None),
                ExchangeCallOutcome::Unknown(_) => attempt("unknown", None),
            }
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
        let local = self.runtime.rpc_trust().local_process_identity();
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
            RpcMethod::RegisterExchangeDemand
                .limits(self.runtime.message_limits())
                .request_max_bytes,
        ) {
            done(ExchangeDemandCallOutcome::Refused(fact));
            return;
        }
        // Encoding is complete before the asynchronous request takes over.
        drop(entries);
        let runtime = self.runtime.clone();
        let timeout = self.send_timeout;
        #[cfg(novarocks_dev_controls)]
        let observer = self
            .grant_probe(first)
            .ok()
            .flatten()
            .and_then(|_| self.probe_observer(first).ok().flatten());
        spawn_exchange_call(&self.runtime, Some(activity), async move {
            #[cfg(novarocks_dev_controls)]
            observe_grant_only(observer.as_deref(), first, "demand_started");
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
                    Ok(response) => demand_outcome(&response, &streams),
                    Err(PeerRpcFailure::Refused { submitted, status }) => {
                        ExchangeDemandCallOutcome::Refused(peer_refusal(submitted, status))
                    }
                    Err(PeerRpcFailure::Busy(marker)) => ExchangeDemandCallOutcome::NotProcessed(
                        format!("peer busy: {marker:?}").into(),
                    ),
                    Err(PeerRpcFailure::NotProcessed(detail)) => {
                        ExchangeDemandCallOutcome::NotProcessed(detail)
                    }
                    Err(PeerRpcFailure::Unknown(detail)) => {
                        ExchangeDemandCallOutcome::Unknown(detail)
                    }
                }
            }
            .await;
            #[cfg(novarocks_dev_controls)]
            observe_grant_only(observer.as_deref(), first, "demand_exited");
            done(outcome);
        });
    }

    fn notify_sender_stopped(
        &self,
        destination: &novarocks_execution::runtime::endpoint::RuntimeEndpoint,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
    ) {
        use novarocks_rpc_codec::exchange_unit_codec as codec;
        if self.runtime.rpc_trust().local_process_identity()
            != Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                stream.source().task().worker_process_id(),
            ))
        {
            tracing::debug!(?stream, "exchange stop notice has a foreign sender process");
            return;
        }
        #[cfg(novarocks_dev_controls)]
        let observer = self
            .grant_probe(stream)
            .ok()
            .flatten()
            .and_then(|_| self.probe_observer(stream).ok().flatten());
        let send = || {
            let request = match codec::encode_demand_request(
                &[codec::DecodedExchangeDemandEntry {
                    stream,
                    operation: codec::ExchangeDemandOperation::StopSender,
                }],
                FieldPath::root("outgoing_exchange_stop_notice"),
            ) {
                Ok(request) => request,
                Err(error) => {
                    tracing::debug!(?stream, ?error, "exchange stop notice was not encoded");
                    return;
                }
            };
            let runtime = self.runtime.clone();
            let endpoint = destination.rpc_endpoint().clone();
            let timeout = self.send_timeout;
            spawn_exchange_call(&self.runtime, None, async move {
                #[cfg(novarocks_dev_controls)]
                observe_grant_only(observer.as_deref(), stream, "stop_started");
                let result = RpcClient::new_backend_endpoint(
                    runtime,
                    endpoint,
                    stream.destination().worker_process_id(),
                )
                .register_exchange_demand_async(request, timeout, CancellationToken::new())
                .await;
                #[cfg(novarocks_dev_controls)]
                observe_grant_only(observer.as_deref(), stream, "stop_exited");
                match result {
                    Ok(response) => {
                        let outcome = demand_outcome(&response, &[stream]);
                        tracing::debug!(?stream, ?outcome, "exchange stop notice answered");
                    }
                    Err(failure) => {
                        tracing::debug!(?stream, ?failure, "exchange stop notice failed");
                    }
                }
            });
        };
        // The caller may be inside its Task's memory scope, which this notice
        // can outlive. Charge its storage to the process transport instead.
        match self.runtime.transport_memory_observation() {
            Some(owner) => owner.run_service(send),
            None => send(),
        }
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
        spawn_exchange_call(&self.runtime, Some(activity), async move {
            tokio::time::sleep(delay).await;
            task();
        });
        Ok(())
    }
}

fn peer_refusal(
    submitted: bool,
    status: tonic::Status,
) -> novarocks_execution_types::failure::FailureFact {
    use novarocks_execution_types::failure::FailureClass;
    let ingress = novarocks_rpc_transport::ingress::IngressRejection::from_status(&status);
    tracing::warn!(submitted, code = ?status.code(), ?ingress, "permanent exchange RPC failure");
    match status.code() {
        tonic::Code::ResourceExhausted | tonic::Code::OutOfRange => {
            unit_failure(FailureClass::Resource, 463)
        }
        _ => unit_failure(FailureClass::Invariant, 464),
    }
}

// A response can arrive after remote admission and still fail verification.
// Never manufacture a stop proof, discard a prefix or request exact replay.
fn delivery_outcome(
    response: &proto::DeliverExchangeUnitResponse,
    stream: novarocks_execution_types::ExchangeStreamIdentity,
    request_range: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeBatchRange,
) -> novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallOutcome {
    use novarocks_execution::runtime::task::io::exchange_unit::{
        ExchangeCallOutcome, ExchangeUnitReceipt,
    };
    use novarocks_rpc_codec::exchange_unit_codec as codec;
    match codec::decode_delivery_response(
        response,
        stream,
        request_range,
        FieldPath::root("exchange_unit_response"),
    ) {
        Ok(codec::DecodedExchangeDeliveryOutcome::Observed { verdict, facts }) => {
            ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
                request_range,
                verdict,
                facts,
            })
        }
        Ok(codec::DecodedExchangeDeliveryOutcome::Refused(fact)) => {
            ExchangeCallOutcome::Refused(fact)
        }
        Err(_) => ExchangeCallOutcome::Refused(unit_failure(
            novarocks_execution_types::failure::FailureClass::Invariant,
            464,
        )),
    }
}

fn demand_outcome(
    response: &proto::RegisterExchangeDemandResponse,
    streams: &[novarocks_execution_types::ExchangeStreamIdentity],
) -> novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandCallOutcome {
    use novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandCallOutcome;
    match novarocks_rpc_codec::exchange_unit_codec::decode_demand_response(
        response,
        streams,
        FieldPath::root("exchange_demand_response"),
    ) {
        Ok(response) => ExchangeDemandCallOutcome::Observed(
            response.target_bytes,
            response
                .results
                .into_iter()
                .map(|result| (result.stream, result.outcome))
                .collect(),
        ),
        Err(_) => ExchangeDemandCallOutcome::Refused(unit_failure(
            novarocks_execution_types::failure::FailureClass::Invariant,
            464,
        )),
    }
}

fn unit_failure(
    class: novarocks_execution_types::failure::FailureClass,
    code: u16,
) -> novarocks_execution_types::failure::FailureFact {
    crate::exchange_grant_subscription::exchange_failure(class, code)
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
pub(crate) mod tests;
