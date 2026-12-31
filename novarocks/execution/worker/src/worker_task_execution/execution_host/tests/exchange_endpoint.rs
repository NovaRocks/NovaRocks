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

//! Strict input validation and how a Task's inputs close with its job.

use super::compiled_package_host::{compiled_host, package_carrier, sql_fragment};
use super::*;
use crate::worker_task_execution::execution_host::{
    EndpointClose, ExchangeReceiveEndpoint, TaskRuntime,
};

/// The creation factory of a receiver fixture and one non-null Int64 column.
fn int64_receiver() -> (
    Arc<dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory>,
    novarocks_execution::exec::chunk::ChunkSchemaRef,
) {
    struct Control;
    impl novarocks_scalar_types::PureCompileControl for Control {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }
    let factory = novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        novarocks_execution::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        novarocks_execution::runtime::layout_probe::LayoutProbe::new("receiver fixture"),
        Arc::new(novarocks_execution::runtime::runtime_state::RuntimeErrorState::default()),
    )
    .unwrap();
    let ty =
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int64, false);
    let declaration = novarocks_local_program::StaticLayout::try_new_typed_for_compile(
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ])),
        Arc::from([novarocks_local_program::SlotId::new(1)]),
        vec![(ty.typed_binding().clone(), None)],
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    )
    .unwrap();
    let schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
    (factory, schema)
}

pub(super) fn int64_payload(values: impl IntoIterator<Item = i64>) -> Vec<u8> {
    let chunk = novarocks_execution::exec::chunk::Chunk::try_new_with_columns(
        int64_receiver().1,
        vec![Arc::new(arrow::array::Int64Array::from_iter_values(values))],
    )
    .unwrap();
    encode_declared_exchange_unit(&chunk)
}

/// The Task's own receive endpoint for its first inbound node.
pub(super) fn first_endpoint(runtime: &TaskRuntime) -> Arc<ExchangeReceiveEndpoint> {
    let exchange = runtime.exchange.lock().unwrap();
    let exchange = exchange.as_ref().expect("the Task still has its inputs");
    Arc::clone(&exchange.endpoints()[0])
}

pub(super) fn live_endpoints(runtime: &ExecutionRuntime) -> usize {
    let factory = runtime.exchange_endpoint_factory();
    factory.try_flow_snapshot().unwrap().live_instances
}

#[derive(Clone, Copy)]
enum ReceiverStop {
    Success,
    Release,
    ReleaseThenAbort,
    DuringActivationCallback,
    Abort,
    Rollback,
}

pub(super) fn receiver_unit_frame(
    stream: novarocks_execution_types::ExchangeStreamIdentity,
    payload: Vec<u8>,
    end: bool,
) -> novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame {
    novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame::test_single_unit(
        stream, 1, 1, 0, bytes::Bytes::from(payload), end,
    )
}
pub(super) fn register_receiver_unit(
    endpoint: &ExchangeReceiveEndpoint,
    frame: &novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame,
) {
    use novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry;
    let first = frame.units.first().expect("one Unit").range;
    endpoint
        .register(ExchangeDemandEntry::test_backlog(
            frame.stream,
            first.sequence.get(),
            first.start_offset,
            first.wire_bytes,
        ))
        .unwrap();
}

#[test]
fn rpc_strict_input_validation_reads_actual_data_and_empty_end_consumption() {
    use novarocks_execution::runtime::exchange::{
        ExchangeEndpointFactory, ExchangeEndpointInput, ExchangeKey, ExchangePopResult,
    };
    use novarocks_execution_types::{
        ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeInputOrder,
        ExchangeStreamIdentity,
    };
    for data in [false, true] {
        let query = 84090 + i64::from(data);
        let task = identity(query, 2, 1);
        let inputs = [(73, 3), (74, 1)].map(|(node, stage)| {
            (
                FragmentNodeId::new(node),
                ExchangeSource::new(identity(query, stage, 1), 0),
            )
        });
        let topology = ExchangeTopology::try_new(
            Vec::new(),
            inputs
                .iter()
                .map(|(node, source)| {
                    ExchangeInbound::try_new(
                        *node,
                        vec![*source],
                        ExchangeDeliveryRequirement::MustDrain,
                    )
                    .unwrap()
                })
                .collect(),
        )
        .unwrap();
        let inbound = Arc::clone(topology.inbound_index());
        let (creation, schema) = int64_receiver();
        let preparation = super::super::super::tests::node_fixture::RpcNodePreparation::new(task);
        let control = Arc::new(
            novarocks_execution::runtime::runtime_state::RuntimeErrorState::for_task(
                preparation.execution_control(),
            ),
        );
        let factory = ExchangeEndpointFactory::default();
        let endpoints = inputs.map(|(node, source)| {
            let endpoint = factory
                .create(ExchangeEndpointInput {
                    key: ExchangeKey {
                        task,
                        node_id: node.get(),
                    },
                    inbound: Arc::clone(&inbound),
                    order: ExchangeInputOrder::Unordered,
                    wire_schema: schema.clone(),
                    local_schema: schema.clone(),
                    creation_factory: creation.clone(),
                    control: Arc::clone(&control),
                    memory: None,
                    #[cfg(novarocks_dev_controls)]
                    observer: None,
                })
                .unwrap();
            let stream = ExchangeStreamIdentity::try_new(source, task, node).unwrap();
            if data {
                let frame = receiver_unit_frame(stream, int64_payload([7]), true);
                register_receiver_unit(&endpoint, &frame);
                endpoint.deliver(frame).unwrap();
            } else {
                endpoint
                    .register(novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(stream, 1, 0))
                    .unwrap();
            }
            endpoint
        });
        for endpoint in &endpoints {
            assert_eq!(
                endpoint.stream_closes()[0].disposition,
                ExchangeCloseDisposition::Withdrawn
            );
            assert!(validate_strict_inputs(&endpoints).is_err());
            let receiver = endpoint.consumer().unwrap();
            assert!(receiver.has_output_or_finished());
            assert!(
                validate_strict_inputs(&endpoints).is_err(),
                "readiness cannot author consumption"
            );
            if data {
                assert!(
                    receiver.complete_input_consumption().is_err(),
                    "unread DATA+End cannot be consumed"
                );
                assert!(matches!(
                    receiver.consume_unit_for_fixture().unwrap(),
                    Some(ExchangePopResult::Chunk(_))
                ));
            }
            assert!(matches!(
                receiver.consume_unit_for_fixture().unwrap(),
                Some(ExchangePopResult::Finished(_))
            ));
            receiver.complete_input_consumption().unwrap();
        }
        validate_strict_inputs(&endpoints).unwrap();
        for endpoint in &endpoints {
            endpoint.shut(EndpointClose::Normal);
        }
        for endpoint in &endpoints {
            assert!(matches!(
                endpoint.stream_closes()[..],
                [close] if matches!(close.disposition, ExchangeCloseDisposition::Consumed { .. })
            ));
        }
    }
}

fn receiver_retirement_case(
    rpc_host: WorkerTaskExecutionHost,
    descriptor: TaskDescriptor,
    input: TaskCreationInput,
    stop: ReceiverStop,
    nonempty_data: bool,
) {
    use super::super::super::tests::node_fixture::{
        RpcNodeFixture, await_original, factory_from_host,
    };
    let host = Arc::new(CountingHost::from_rpc_host(rpc_host));
    let node_execution = descriptor.node_execution();
    // A held activation callback occupies this NodeExecution's original
    // serialized lifecycle group. Close must wait for its true return;
    // another worker cannot bypass that same-group ordering.
    let node = RpcNodeFixture::start(
        node_execution.worker_process_id(),
        factory_from_host(Arc::new(AcceptingNodeExecutionHost {
            queries: host.inner.queries.clone(),
            facts: host.inner.node_execution_facts.clone(),
        })),
        host.clone(),
        1,
    );
    node.establish(node_execution);
    let (started, reached_retirement) = std::sync::mpsc::sync_channel(1);
    let gate = Arc::new(CallbackGate {
        open: Mutex::new(false),
        changed: std::sync::Condvar::new(),
        started: Mutex::new(Some(started)),
    });
    let retirement_pause = CallbackPause(gate.clone());
    if matches!(stop, ReceiverStop::Rollback) {
        host.reject_submit.store(true, Ordering::Release);
        *host.remove_pause.lock().unwrap() = Some(gate);
    } else {
        *host.retire_pause.lock().unwrap() = Some(gate);
    }
    let (activation_started, activation_entered) = std::sync::mpsc::sync_channel(1);
    let commit_gate = matches!(stop, ReceiverStop::DuringActivationCallback).then(|| {
        let gate = Arc::new(CallbackGate {
            open: Mutex::new(false),
            changed: std::sync::Condvar::new(),
            started: Mutex::new(Some(activation_started)),
        });
        *host.commit_pause.lock().unwrap() = Some(gate.clone());
        CallbackPause(gate)
    });
    let request = CreateTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        descriptor.clone(),
    );
    let accepted = node.create(request, input);
    assert!(matches!(
        accepted.reply(),
        novarocks_worker::WorkerCreateReply::NodeExecution(
            novarocks_worker::WorkerNodeExecutionReplyBody::Create {
                outcome: OperationOutcome::Accepted,
                ..
            }
        )
    ));
    drop(accepted);
    let until = std::time::Instant::now() + Duration::from_secs(5);
    let reporter = loop {
        if let Some(view) = host
            .reads
            .lock()
            .unwrap()
            .get(&descriptor.identity())
            .cloned()
        {
            break view;
        }
        assert!(
            std::time::Instant::now() < until,
            "original backend submit was not reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    if !matches!(stop, ReceiverStop::Rollback) {
        while !reporter.current().unwrap().installed() {
            assert!(
                std::time::Instant::now() < until,
                "original Installed publication did not commit"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    if matches!(stop, ReceiverStop::DuringActivationCallback) {
        activation_entered
            .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
            .expect("the original activation callback actually entered its gate");
        assert_eq!(
            reporter.current().unwrap().state(),
            TaskState::Running,
            "the writer commits Running before it permits activation"
        );
        assert!(
            !reporter.convergence().unwrap().actual_stopped(),
            "a dormant prepared kernel is not an actual stop receipt"
        );
    }
    let runtime_alias = host
        .inner
        .task_runtime(descriptor.identity())
        .expect("the original receiver runtime remains held before retirement");
    let inbound = &descriptor.topology().inbound()[0];
    let source = inbound.sources()[0];
    let endpoint = first_endpoint(&runtime_alias);
    let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
        source,
        descriptor.identity(),
        inbound.node_id(),
    )
    .unwrap();
    let deliver =
        |unit: novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame| {
            register_receiver_unit(&endpoint, &unit);
            endpoint.deliver(unit)
        };
    let payload = nonempty_data.then(|| int64_payload([1]));
    let control = node.control.clone();
    let deadline = node.deadline();
    let (control_started, control_polled) = std::sync::mpsc::sync_channel(1);
    let control_reply = if matches!(stop, ReceiverStop::Success) {
        if let Some(payload) = &payload {
            let delivered = deliver(receiver_unit_frame(stream, payload.clone(), false));
            assert!(delivered.is_ok());
        }
        endpoint
            .register(novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(
                stream,
                if payload.is_some() { 2 } else { 1 },
                payload.as_ref().map_or(0, |data| data.len() as u64),
            ))
            .expect("actual exact sender End");
        None
    } else if matches!(stop, ReceiverStop::Rollback) {
        None
    } else {
        Some(std::thread::spawn(move || {
            let mut request = Box::pin(async move {
                match stop {
                    ReceiverStop::Abort => control
                        .abort(
                            novarocks_execution_types::AbortNodeExecution::new(
                                novarocks_execution_types::testkit::task_operation_id(),
                                node_execution,
                                AbortCause::QueryFailed,
                                novarocks_execution_types::testkit::protocol_retention(),
                            ),
                            deadline,
                        )
                        .await
                        .map(drop),
                    _ => control
                        .release(
                            ReleaseNodeExecution::new(
                                novarocks_execution_types::testkit::task_operation_id(),
                                node_execution,
                                novarocks_execution_types::testkit::protocol_retention(),
                            ),
                            deadline,
                        )
                        .await
                        .map(drop),
                }
            });
            let mut started = Some(control_started);
            await_original(std::future::poll_fn(move |cx| {
                let result = std::future::Future::poll(request.as_mut(), cx);
                if let Some(started) = started.take() {
                    let _ = started.send(());
                }
                result
            }))
        }))
    };
    if let Some(commit_gate) = commit_gate {
        control_polled
            .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
            .expect("the original Release future was actually polled");
        // Close shares the original group with this active callback. Its
        // actual return must precede the cancellation publication.
        drop(commit_gate);
        while !reporter.current().unwrap().state().is_cancellation() {
            assert!(
                std::time::Instant::now() < until,
                "original cancellation was not published after the activation callback returned"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    reached_retirement
        .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
        .expect("the original physical retirement callback");
    assert_eq!(
        endpoint.is_open(),
        !matches!(stop, ReceiverStop::Abort),
        "only the node's abort stops an input before its Task's job closes it"
    );
    if matches!(stop, ReceiverStop::Release)
        && let Some(payload) = &payload
    {
        let delivered = deliver(receiver_unit_frame(stream, payload.clone(), false));
        assert!(
            delivered.is_ok(),
            "DemandDriven normal withdrawal preserves the actual authorized DATA path until physical retirement: {delivered:?}"
        );
    }
    if matches!(stop, ReceiverStop::Abort)
        && let Some(payload) = &payload
    {
        assert!(matches!(
            endpoint.deliver(receiver_unit_frame(stream, payload.clone(), false)),
            Err(novarocks_execution::runtime::exchange::ExchangeRefusal::FailureStopped)
        ));
        let control = host.controls.lock().unwrap()[&descriptor.identity()]
            .in_phase(novarocks_execution_types::TaskFailurePhase::Execution);
        assert!(control.is_stopped() && control.accepted().is_some());
        control.report_failure(ExecutionFailure::from_domain(ReceiverConstructionAborted(
            AbortCause::QueryFailed,
        )));
    }
    drop(retirement_pause);
    if let Some(reply) = control_reply {
        reply
            .join()
            .expect("original control waiter")
            .expect("original control delivery");
    }
    if matches!(stop, ReceiverStop::ReleaseThenAbort) {
        while !endpoint.is_normally_closed() {
            assert!(
                std::time::Instant::now() < until,
                "normal receiver retirement must precede the subsequent Abort"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let reply = await_original(node.control.abort(
            novarocks_execution_types::AbortNodeExecution::new(
                novarocks_execution_types::testkit::task_operation_id(),
                node_execution,
                AbortCause::QueryFailed,
                novarocks_execution_types::testkit::protocol_retention(),
            ),
            node.deadline(),
        ))
        .unwrap();
        let novarocks_worker::WorkerCloseDelivery::Hosted(delivery) = reply else {
            panic!("original host retained")
        };
        assert!(
            matches!(delivery.body(),novarocks_worker::WorkerNodeExecutionReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::NodeExecutionTerminalReceipt && ack.receipt.termination_cause().is_none())
        );
    }
    let until = std::time::Instant::now() + Duration::from_secs(5);
    // Closing must not wait for TaskRuntime's last Arc.
    while endpoint.is_open() || runtime_alias.exchange.lock().unwrap().is_some() {
        assert!(
            std::time::Instant::now() < until,
            "the job did not close its input"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let normal = matches!(
        stop,
        ReceiverStop::Success
            | ReceiverStop::Release
            | ReceiverStop::ReleaseThenAbort
            | ReceiverStop::DuringActivationCallback
    );
    if !matches!(stop, ReceiverStop::Rollback) {
        assert_eq!(
            *host.retired_mode.lock().unwrap(),
            Some(if normal {
                novarocks_worker::TaskIngressRetirement::NormalClose
            } else {
                novarocks_worker::TaskIngressRetirement::FailureStop
            })
        );
    }
    let foreign = novarocks_execution_types::ExchangeStreamIdentity::try_new(
        ExchangeSource::new(
            TaskIdentity::new(
                source.task().query_execution_id(),
                source.task().stage_id(),
                source.task().task_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            source.sender_ordinal(),
        ),
        descriptor.identity(),
        inbound.node_id(),
    )
    .unwrap();
    assert!(
        matches!(
            endpoint.register(novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(foreign, 1, 0)),
            Err(novarocks_execution::runtime::exchange::ExchangeRefusal::Route)
        ),
        "a foreign sender never learns how the input ended"
    );
    assert_eq!(endpoint.is_normally_closed(), normal);
    assert_eq!(
        endpoint
            .register(novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(stream, 1, 0))
            .is_ok(),
        normal,
        "a normally closed input answers a replay, a stopped one refuses it"
    );
    drop(runtime_alias);
    drop(node);
}

fn check_receiver_retirement(query: i64, sql: &str, stops: &[ReceiverStop], nonempty_data: bool) {
    let (package, receiver) = sql_fragment(sql, false, true);
    for (query, stop) in (query..).zip(stops) {
        let host = compiled_host(Arc::new(StubNodeExecutionFacts::default()));
        let descriptor = TaskDescriptor::new(
            identity(query, 1, 1),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            NonZeroUsize::new(1).unwrap(),
            inbound_topology(
                FragmentNodeId::new(receiver as i32),
                vec![ExchangeSource::new(identity(query, 2, 1), 0)],
            ),
        );
        let input = TaskCreationInput::new(package_carrier(&package));
        receiver_retirement_case(host, descriptor, input, *stop, nonempty_data);
    }
}

// A normal stop does not revoke a sender's already authorized data path.
#[test]
fn compiled_receiver_nonempty_data_remains_authorized_after_normal_release() {
    let stops = [ReceiverStop::Success, ReceiverStop::Release];
    check_receiver_retirement(83_300, "SELECT CAST(1 AS BIGINT)", &stops, true);
}

#[test]
fn compiled_receiver_nonempty_data_stops_on_true_abort() {
    let stops = [ReceiverStop::Abort, ReceiverStop::ReleaseThenAbort];
    check_receiver_retirement(83_600, "SELECT CAST(1 AS BIGINT)", &stops, true);
}

#[test]
fn a_compiled_receiver_closes_with_its_job_and_only_an_abort_stops_it_earlier() {
    let stops = [
        ReceiverStop::Success,
        ReceiverStop::Release,
        ReceiverStop::DuringActivationCallback,
        ReceiverStop::Abort,
        ReceiverStop::Rollback,
    ];
    check_receiver_retirement(83_200, "SELECT 1", &stops, false);
}

#[test]
fn a_merge_input_can_withdraw_while_its_task_still_owes_a_strict_sibling() {
    use novarocks_execution::runtime::exchange::{
        ExchangeEndpointFactory, ExchangeEndpointInput, ExchangeKey, ExchangePopResult,
    };
    use novarocks_execution_types::{
        ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeInputOrder,
        ExchangeStreamIdentity,
    };

    let query = 84092;
    let task = identity(query, 2, 1);
    let preparation = super::super::super::tests::node_fixture::RpcNodePreparation::new(task);
    let control = Arc::new(
        novarocks_execution::runtime::runtime_state::RuntimeErrorState::for_task(
            preparation.execution_control(),
        ),
    );
    let inputs = [
        (73, 3, ExchangeDeliveryRequirement::DemandDriven),
        (74, 1, ExchangeDeliveryRequirement::MustDrain),
    ]
    .map(|(node, stage, delivery)| {
        (
            FragmentNodeId::new(node),
            ExchangeSource::new(identity(query, stage, 1), 0),
            delivery,
        )
    });
    let topology = ExchangeTopology::try_new(
        Vec::new(),
        inputs
            .iter()
            .map(|(node, source, delivery)| {
                ExchangeInbound::try_new(*node, vec![*source], *delivery).unwrap()
            })
            .collect(),
    )
    .unwrap();
    let (creation, schema) = int64_receiver();
    let factory = ExchangeEndpointFactory::default();
    let endpoints = inputs.map(|(node, source, _)| {
        let endpoint = factory
            .create(ExchangeEndpointInput {
                key: ExchangeKey {
                    task,
                    node_id: node.get(),
                },
                inbound: Arc::clone(topology.inbound_index()),
                order: ExchangeInputOrder::MergeSorted,
                wire_schema: schema.clone(),
                local_schema: schema.clone(),
                creation_factory: creation.clone(),
                control: Arc::clone(&control),
                memory: None,
                #[cfg(novarocks_dev_controls)]
                observer: None,
            })
            .unwrap();
        let stream = ExchangeStreamIdentity::try_new(source, task, node).unwrap();
        let frame = receiver_unit_frame(stream, int64_payload([7, 13]), true);
        register_receiver_unit(&endpoint, &frame);
        endpoint.deliver(frame).unwrap();
        endpoint
    });
    let [merge, sibling] = &endpoints;
    let mut receiver = merge.consumer().unwrap();
    let strict = sibling.consumer().unwrap();
    receiver.end_merge_demand().unwrap();
    assert!(merge.is_normally_closed());
    assert_eq!(merge.snapshot().queued_units, 0);
    assert_eq!(sibling.snapshot().queued_units, 1);
    assert!(strict.end_merge_demand().is_err());
    assert!(sibling.is_open());
    assert!(validate_strict_inputs(&endpoints).is_err());
    assert!(receiver.release_retired());
    let Some(ExchangePopResult::Chunk(chunk)) = strict.consume_unit_for_fixture().unwrap() else {
        panic!("the strict sibling still has its original data")
    };
    assert_eq!(chunk.len(), 2);
    assert!(matches!(
        strict.consume_unit_for_fixture().unwrap(),
        Some(ExchangePopResult::Finished(_))
    ));
    strict.complete_input_consumption().unwrap();
    validate_strict_inputs(&endpoints).unwrap();
    for endpoint in &endpoints {
        endpoint.shut(EndpointClose::Normal);
        endpoint.shut(EndpointClose::Normal);
    }
    assert_eq!(
        merge.stream_closes()[0].disposition,
        ExchangeCloseDisposition::Withdrawn
    );
    assert!(matches!(
        sibling.stream_closes()[0].disposition,
        ExchangeCloseDisposition::Consumed { .. }
    ));
    assert!(control.error().is_none());
}
