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

use super::*;
use novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort;

fn aggregate_fixture(query: i64, dop: i32, profile: bool) -> (OwnerFixture, Arc<RetirementPort>) {
    let mut port = None;
    let fixture = OwnerFixture::with_host(query, dop, 256 * 1024 * 1024, profile, |host| {
        host.compiler = Arc::new(compiled_package_host::interpreter_with_functions(
            novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        ));
        let receiver = Arc::new(RetirementPort {
            inner: Arc::new(ExecutionRuntimeExchangeReceiverPort::new(
                host.execution_runtime.clone(),
            )),
            removed: AtomicUsize::new(0),
            cancelled: AtomicUsize::new(0),
            expected_schema: Mutex::new(None),
        });
        host.exchange_receiver_port = receiver.clone();
        port = Some(receiver);
    });
    (fixture, port.unwrap())
}

#[test]
fn compiled_aggregate_host_creates_a_task_with_and_without_profiling() {
    for profile in [false, true] {
        let (fixture, _) = aggregate_fixture(44, 1, profile);
        let task = fixture.identity(1);
        let descriptor = consistent_descriptor(task, UniqueId::new(291, 292));
        let reply = fixture.create(
            &descriptor,
            &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
        );
        assert_eq!(reply.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, task);
        let info = fixture.final_info(task);
        let rows = info.operator_statistics();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].operator().as_str(), "ValuesSource");
        assert_eq!(rows[0].peak_memory_bytes(), Some(0));
        fixture.abort();
    }
}

const RECEIVER: u32 = 10;
const GROUP: u32 = 11;

fn grouped_body() -> Body {
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_physical_plan::*;
    use novarocks_scalar_types::EvaluationDemand;
    let mut builder = FragmentBuilder::new(FragmentId::new(7));
    let receiver = NodeId::new(RECEIVER);
    let group = NodeId::new(GROUP);
    let edge = EdgeId::new(1);
    let source = ValueId::new(0);
    let ty = novarocks_functions::FunctionValueType::new(arrow::datatypes::DataType::Int64, false);
    let key = builder
        .add_value(
            ty.clone(),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: source,
            },
        )
        .unwrap();
    builder
        .add_exchange_source(
            receiver,
            edge,
            Box::from([(source, key)]),
            Box::from([key]),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let properties = builder.node_output_properties(receiver).unwrap().clone();
    let unit = builder.unit(group).unwrap();
    let expr = unit.add(None, ty.clone(), ExprKind::input(key)).unwrap();
    let root = unit
        .root(expr, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: group,
            inputs: Box::from([receiver]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node: group,
                columns: Box::from([key]),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::from([(root, key)]),
                calls: Box::default(),
                grouping: AggregateGrouping::Complete,
            },
        })
        .unwrap();
    let cut = InboundFragmentCut {
        edge,
        kind: EdgeKind::Stream,
        source_fragment: FragmentId::new(6),
        destination_node: receiver,
        imports: Box::from([CutImport {
            source: CutValue { value: source, ty },
            destination: key,
        }]),
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::Relational,
        delivery: DeliveryRequirement::DemandDriven,
        order: ExchangeInputOrder::Unordered,
    };
    let contract = novarocks_result_types::RootOutputContract::new(
        novarocks_result_types::RootProfileId::V1,
        novarocks_result_types::FrozenRootOutput::CountOnly,
    );
    let mut body = creation_body::finish(
        builder,
        group,
        FragmentSink::RootResult(Box::new(contract)),
        2,
        ConstantPools::empty(),
        FragmentCuts {
            inbound: Box::from([cut]),
            ..Default::default()
        },
    );
    body.assignment.instance_ordinal = 0;
    body
}

#[test]
fn compiled_aggregate_operator_statistics_keep_the_two_real_stages_without_a_profiler_dependency() {
    use novarocks_execution::runtime::task::io::{ExchangeReceiverKey, ExchangeReceiverPort};
    use novarocks_execution_types::root_result::RootReadOutcome;
    use novarocks_result_types::RootOutputKind;
    let body = grouped_body();
    for profile in [false, true] {
        let query = 45 + i64::from(profile);
        let (fixture, port) = aggregate_fixture(query, 2, profile);
        let task = fixture.identity(1);
        let node = FragmentNodeId::new(RECEIVER as i32);
        let source = ExchangeSource::new(identity(query, 2, 1), UniqueId::new(query, 2), 0);
        let descriptor = descriptor_with(
            task,
            UniqueId::new(query, 1),
            2,
            inbound_topology(node, vec![source]),
        );
        let reply = fixture.create(&descriptor, &body);
        assert_eq!(reply.outcome(), OperationOutcome::Accepted, "{reply:?}");
        original_installed_read(&fixture.host, task);
        let schema = port
            .expected_schema
            .lock()
            .unwrap()
            .clone()
            .expect("installed receiver schema");
        let values = arrow::array::Int64Array::from_iter_values((0..2048_i64).chain(0..2048));
        let chunk = novarocks_execution::exec::chunk::Chunk::try_new_with_columns(
            schema,
            vec![Arc::new(values)],
        )
        .unwrap();
        let key = ExchangeReceiverKey {
            task_key: descriptor.task_key(),
            node_id: node.get(),
        };
        let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
            source,
            task,
            key.task_key,
            node,
        )
        .unwrap();
        let frame = receiver_unit_frame(stream, encode_declared_exchange_unit(&chunk), true);
        register_receiver_unit(port.as_ref(), key, &frame);
        port.receive_unit(key, frame).unwrap();
        wait_bounded_root_finished(&fixture, task);
        let info = fixture.final_info(task);
        assert!(!info.operator_statistics_truncated());
        let rows = info.operator_statistics();
        let lookup = |id, name: &str| {
            rows.iter()
                .find(|row| row.plan_node_id() == id && row.operator().as_str() == name)
                .unwrap_or_else(|| panic!("missing {name}: {rows:?}"))
        };
        let receiver = lookup(RECEIVER as i32, "remoteSource");
        assert_eq!(receiver.output_rows(), Some(4096));
        let partial = lookup(GROUP as i32, "COMPILED_AGGREGATE (node=1) LOCAL_PARTIAL");
        let final_stage = lookup(GROUP as i32, "COMPILED_AGGREGATE (node=1) LOCAL_FINAL");
        assert_eq!(partial.input_rows(), Some(4096));
        assert_eq!(final_stage.output_rows(), Some(2048));
        for row in [partial, final_stage] {
            assert!(row.peak_memory_bytes().unwrap() > 512, "{row:?}");
        }
        let helper = rows
            .iter()
            .find(|r| {
                r.plan_node_id() == GROUP as i32
                    && !r.operator().as_str().starts_with("COMPILED_AGGREGATE")
            })
            .expect("local exchange on the aggregate node");
        assert_eq!(helper.peak_memory_bytes(), Some(0));
        assert!(
            fixture
                .node
                .status(fixture.participation, task)
                .execution_counters()
                .unwrap()
                .total_drivers
                .is_some_and(|total| total >= 5)
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = bounded_read(task, RootOutputKind::CountOnly);
        let response = runtime
            .block_on(fixture.begin_read(&read).unwrap().read())
            .unwrap();
        assert!(
            matches!(response.reply().outcome,RootReadOutcome::End(end) if end.output_rows==2048)
        );
        drop(response);
        fixture.abort();
    }
}

#[test]
fn compiled_aggregate_operator_statistics_real_replacement_preserves_live_blocks() {
    use std::alloc::{Layout, alloc, dealloc};
    let manager = novarocks_memory::LocalMemoryManager::for_worker(1 << 24, 0, 1 << 22).unwrap();
    let query = manager
        .open_query(novarocks_memory::ExternalRef::new(7, 9), None)
        .unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Stage(1),
        )
        .unwrap();
    let scope = task.open_child("Operator").unwrap();
    let allocate = |size: usize| {
        let layout = Layout::from_size_align(size, 8).unwrap();
        let mut growth = scope.growth();
        growth.set_bytes((size + 8) as u64).unwrap();
        // SAFETY: the nonzero layout is retained until its matching release.
        let p = growth.run(|| unsafe { alloc(layout) }).unwrap();
        assert!(!p.is_null());
        assert_eq!(growth.remaining_bytes(), 0);
        (p, layout)
    };
    let (old, old_layout) = allocate(1024);
    assert_eq!(scope.accounted_bytes(), 1032);
    let (new, new_layout) = allocate(2048);
    assert_eq!(scope.accounted_bytes(), 3088);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    // SAFETY: old and new have distinct, live allocations with these layouts.
    unsafe {
        dealloc(old, old_layout);
    }
    assert_eq!(query.accounted_bytes(), 2056);
    unsafe {
        dealloc(new, new_layout);
    }
    assert_eq!(scope.accounted_bytes(), 0);
    assert_eq!(scope.peak_bytes(), 3088);
    assert_eq!(query.accounted_bytes(), 0);
}
