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

fn aggregate_fixture(
    query: i64,
    dop: i32,
    profile: bool,
) -> (
    OwnerFixture,
    Arc<RetirementPort>,
    novarocks_execution::runtime::node_memory::PoolNotificationPump,
) {
    let mut pump = None;
    let mut port = None;
    let fixture = OwnerFixture::with_host(query, dop, 256 * 1024 * 1024, profile, None, |host| {
        pump = host.test_pool_pump.take();
        host.compiler = Arc::new(crate::execution_fixture::interpreter_with_functions(
            count_catalog(),
        ));
        let receiver = Arc::new(RetirementPort {
            inner: Arc::new(ExecutionRuntimeExchangeReceiverPort::new(
                host.execution_runtime.clone(),
            )),
            removed: AtomicUsize::new(0),
            cancelled: AtomicUsize::new(0),
            expected_schema: Mutex::new(None),
            task_scope: Some(Mutex::new(None)),
            bind_attempts: None,
        });
        host.exchange_receiver_port = receiver.clone();
        port = Some(receiver);
    });
    (fixture, port.unwrap(), pump.unwrap())
}

#[test]
fn compiled_aggregate_host_creates_a_task_with_and_without_profiling() {
    for profile in [false, true] {
        let (fixture, _, _pump) = aggregate_fixture(44, 1, profile);
        let task = fixture.identity(1);
        let descriptor = consistent_descriptor(task, UniqueId::new(291, 292));
        let reply = fixture.create(
            &descriptor,
            &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
        );
        assert_eq!(reply.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, task);
        let info = fixture.final_info(task);
        let rows = info.operator_stats();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].operator().as_str(), "ValuesSource");
        assert_eq!(rows[0].peak_memory_bytes(), Some(0));
        fixture.abort();
    }
}

const RECEIVER: u32 = 10;
const GROUP: u32 = 11;

fn count_catalog() -> Arc<novarocks_functions::PureEngineFunctionCatalog> {
    use novarocks_aggregate_functions::AggregateFunctions;
    use novarocks_functions::{
        FunctionKind,
        testkit::{bundle_metadata, installed_functions},
    };
    static CATALOG: std::sync::LazyLock<Arc<novarocks_functions::PureEngineFunctionCatalog>> =
        std::sync::LazyLock::new(|| {
            let metadata = bundle_metadata(&[&AggregateFunctions]);
            Arc::new(installed_functions(|builder| {
                builder.register(
                    metadata
                        .definition("count", FunctionKind::Aggregate)
                        .unwrap()
                        .clone(),
                )
            }))
        });
    CATALOG.clone()
}

/// Freeze the actual COUNT(*) call through its installed owner. The original
/// zero-call fixture remains a control for directory-only accounting.
fn count_call(
    builder: &mut novarocks_physical_plan::FragmentBuilder,
    node: novarocks_physical_plan::NodeId,
) -> (
    novarocks_physical_plan::AggregateCall,
    novarocks_physical_plan::FrozenPhysicalCall,
    u64,
) {
    use creation_body::Control;
    use novarocks_expression_types::{BoundFunction, LegacyBindingMetadata};
    use novarocks_functions::{
        AggregateKernelPhase, AggregatePreparationOptions, CallArgumentUses, CallEffectInput,
        FunctionBindingRequest, FunctionKind, FunctionResultType, PureCallPreparation,
        ScopedRelationalEffects,
    };
    use novarocks_physical_plan::*;
    use novarocks_scalar_types::{
        CallProofScope, DecimalOverflowPolicy, RelationCallId, RelationEffectContext,
        SemanticParameters,
    };
    let catalog = count_catalog();
    let request = || FunctionBindingRequest {
        arguments: &[],
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let bound = catalog
        .metadata()
        .resolve_bound_trusted("count", FunctionKind::Aggregate, request(), &Control)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let FunctionResultType::Scalar(ty) = &selected.result_type else {
        panic!("COUNT must be scalar")
    };
    let mut function = BoundFunction::from_exact_signature(
        bound.function_id.clone(),
        selected.overload.clone(),
        FunctionKind::Aggregate,
        selected.argument_types.clone(),
        ty.clone(),
    );
    function.legacy_metadata = Some(LegacyBindingMetadata {
        volatility: bound.semantics.volatility,
        argument_evaluation: bound.semantics.argument_evaluation,
        failure_behavior: bound.semantics.failure_behavior,
        intrinsic_row_error: bound.semantics.intrinsic_row_error,
        semantic_parameters: Box::default(),
    });
    let id = AggregateCallId::new(1);
    let output = builder
        .add_value(ty.clone(), ValueOrigin::AggregateResult { call: id })
        .unwrap();
    let call = AggregateCall {
        id,
        output,
        filter_root: None,
        arguments: Box::default(),
        distinct: false,
        order_by: Box::default(),
        binding: AggregateBinding {
            function,
            phase: AggregatePhase::Single,
            logical_argument_count: 0,
            merge_state: selected
                .aggregate
                .as_ref()
                .map(|state| AggregateMergeBinding {
                    state_interpretation: None,
                    state_argument_contract: state.state_argument_contract,
                    intermediate_type: state.intermediate_type.clone(),
                    state_format: state.state_format.clone(),
                }),
        },
    };
    let context = RelationEffectContext::call(RelationCallId::new(0));
    let decimal_overflow_policy = DecimalOverflowPolicy::ReportError;
    let token = catalog
        .prepare_fresh(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&[]),
                function_id: &bound.function_id,
                kind: FunctionKind::Aggregate,
                selected: &selected,
                request: request(),
                environment: &[],
                parameters: &SemanticParameters::try_new([]).unwrap(),
                decimal_overflow_policy,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            selected.clone(),
            PureCallPreparation::Aggregate {
                arguments: ScopedRelationalEffects::pure_value(context),
                options: AggregatePreparationOptions {
                    state_interpretation: None,
                    phase: AggregateKernelPhase::Single,
                    distinct: false,
                    order_keys: Arc::from([]),
                    state_input_type: None,
                },
            },
            &Control,
        )
        .unwrap();
    let novarocks_functions::PreparedPureKernel::Aggregate(handle) = token.prepared() else {
        panic!("COUNT aggregate handle")
    };
    let stride = handle.state_layout().pad_to_align().size();
    let bytes = (65536 / stride).clamp(1, 4096) * stride;
    assert!(bytes >= novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES);
    let posted = (bytes + novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES) as u64;
    (
        call,
        FrozenPhysicalCall {
            materialized_writer_input: None,
            site: PhysicalCallSite::Aggregate { node, call: 0 },
            context,
            effects: token.call_contract().effects().clone(),
            decimal_overflow_policy,
        },
        posted,
    )
}

fn grouped_body(with_count: bool) -> (Body, u64) {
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
    let mut columns = vec![key];
    let mut calls = vec![];
    let mut block = 0;
    let frozen = with_count.then(|| {
        let (call, frozen, bytes) = count_call(&mut builder, group);
        block = bytes;
        columns.push(call.output);
        calls.push(call);
        frozen
    });
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: group,
            inputs: Box::from([receiver]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node: group,
                columns: columns.into_boxed_slice(),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::from([(root, key)]),
                calls: calls.into_boxed_slice(),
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
    let sink = FragmentSink::RootResult(Box::new(contract));
    let cuts = FragmentCuts {
        inbound: Box::from([cut]),
        ..Default::default()
    };
    let mut body = if let Some(frozen) = frozen {
        use creation_body::Control;
        creation_body::seal_units(&mut builder);
        let fragment = builder
            .finish_structure(
                group,
                sink,
                PipelineDopDomain {
                    min: 2,
                    max: 2,
                    requires_power_of_two: false,
                },
                PlanLimits::FROZEN,
                &Control,
                StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let fragment = fragment
            .with_call_requests_observed(
                vec![(
                    frozen.site,
                    novarocks_expression_types::PhysicalCallRequest {
                        json_path: None,
                        arguments: Box::default(),
                        logical_argument_count: 0,
                        expected_result_type: None,
                    },
                )],
                &Control,
            )
            .unwrap();
        let calls = FrozenFragmentCalls::try_new(&fragment, vec![frozen], &Control).unwrap();
        let fragment = fragment
            .with_frozen_calls_observed(calls, &Control)
            .unwrap();
        creation_body::package(fragment, ConstantPools::empty(), cuts)
    } else {
        creation_body::finish(builder, group, sink, 2, ConstantPools::empty(), cuts)
    };
    body.assignment.instance_ordinal = 0;
    (body, block)
}

#[test]
fn compiled_aggregate_operator_stats_keep_the_two_real_stages_without_a_profiler_dependency() {
    use novarocks_execution::runtime::task::io::{ExchangeReceiverKey, ExchangeReceiverPort};
    use novarocks_execution_types::root_result::RootReadOutcome;
    use novarocks_result_types::RootOutputKind;
    // The original high-cardinality input posts its key directory first.
    // A second input keeps that directory below the Task guarantee so that
    // the independently sized COUNT block is the first growth to park.
    #[derive(Clone, Copy)]
    enum Park {
        Directory,
        Count,
    }
    for (index, (profile, with_count, park)) in [
        (false, false, None),
        (true, false, None),
        (false, true, None),
        (false, true, Some(Park::Directory)),
        (true, true, Some(Park::Directory)),
        (false, true, Some(Park::Count)),
        (true, true, Some(Park::Count)),
    ]
    .into_iter()
    .enumerate()
    {
        let (body, block) = grouped_body(with_count);
        let query = 45 + index as i64;
        let groups = if matches!(park, Some(Park::Count)) {
            2_u64
        } else {
            2048
        };
        let (fixture, port, pump) = aggregate_fixture(query, 2, profile);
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
        let values =
            arrow::array::Int64Array::from_iter_values((0..groups as i64).chain(0..groups as i64));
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
        let scope = port
            .task_scope
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .take()
            .expect("original exchange Task memory");
        let pool = fixture.facts.local_memory.pool().unwrap();
        assert!(std::ptr::eq(scope.query().pool(), pool));
        let capacity = pool.capacity_bytes();
        let mut held = scope.growth();
        if let Some(wait) = park {
            let headroom = match wait {
                Park::Directory => 96 << 10,
                Park::Count => (block / 2) as i64,
            };
            let target = novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES - headroom;
            let current = scope.task_observation().accounted_bytes();
            held.set_bytes((target - current).max(0) as u64).unwrap();
            pool.publish_capacity_bytes(target as u64);
            assert!(!scope.is_task_restricted());
        }
        port.receive_unit(key, frame).unwrap();
        if let Some(wait) = park {
            let node = fixture.host.inner.execution_runtime.node_memory();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let growth = match wait {
                Park::Directory => {
                    // All keys are distinct on their first occurrence. The
                    // fresh directory and class vector both carry a token.
                    let sizing = novarocks_execution::exec::hash_table::estimate_content_key_index(
                        groups.into(),
                        [&arrow::datatypes::DataType::Int64],
                    )
                    .unwrap();
                    u64::try_from(sizing.hash_directory_bytes + sizing.class_bytes).unwrap()
                        + 2 * novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES as u64
                }
                Park::Count => block,
            };
            let expected = held.remaining_bytes() + growth;
            let parked = loop {
                let stats = node.parking_stats();
                let outstanding = scope.query().outstanding_growth_bytes();
                if stats.active > 0 && outstanding == expected {
                    break true;
                }
                if std::time::Instant::now() >= deadline {
                    break false;
                }
                std::thread::yield_now();
            };
            // Restore the real pool even when the expected wait was absent.
            let wait = node.watch_pool_decrease().unwrap();
            let ready = wait.notification();
            pool.publish_capacity_bytes(capacity);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime
                .block_on(pump.run_until(async {
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while !ready.is_ready() {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("pool expansion delivered");
                }))
                .unwrap();
            assert!(
                parked,
                "COUNT never parked with the expected exact growth: expected {expected}, observed {}, parking {:?}",
                scope.query().outstanding_growth_bytes(),
                node.parking_stats()
            );
        }
        drop(held);
        drop(scope);
        wait_bounded_root_finished(&fixture, task);
        let info = fixture.final_info(task);
        assert!(!info.operator_stats_truncated());
        let rows = info.operator_stats();
        let lookup = |id, name: &str| {
            rows.iter()
                .find(|row| row.plan_node_id() == id && row.operator().as_str() == name)
                .unwrap_or_else(|| panic!("missing {name}: {rows:?}"))
        };
        let receiver = lookup(RECEIVER as i32, "remoteSource");
        assert_eq!(receiver.output_rows(), Some(groups * 2));
        let partial = lookup(GROUP as i32, "COMPILED_AGGREGATE (node=1) LOCAL_PARTIAL");
        let final_stage = lookup(GROUP as i32, "COMPILED_AGGREGATE (node=1) LOCAL_FINAL");
        assert_eq!(partial.input_rows(), Some(groups * 2));
        assert_eq!(final_stage.output_rows(), Some(groups));
        assert_eq!(partial.output_rows(), final_stage.input_rows());
        assert!(partial.output_rows().unwrap() >= groups);
        assert_eq!(
            fixture
                .facts
                .local_memory
                .pool()
                .unwrap()
                .outstanding_growth_bytes(),
            0
        );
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
                .status(fixture.node_execution, task)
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
            matches!(response.reply().outcome,RootReadOutcome::End(end) if end.output_rows == groups)
        );
        drop(response);
        fixture.abort();
    }
}

#[test]
fn compiled_aggregate_operator_stats_real_replacement_preserves_live_blocks() {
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
