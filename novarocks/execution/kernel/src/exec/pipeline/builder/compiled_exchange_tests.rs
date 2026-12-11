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

//! A two-fragment compiled plan run end to end in process: the producer's
//! compiled stream sink encodes real exchange frames, a loopback transmitter
//! delivers them to the consumer's positional receiver, and the consumer's
//! compiled ExchangeSource feeds its Result sink.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_connector_contract::PureProviderProgramCatalog;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_providers,
};
use novarocks_local_program::SlotId;
use novarocks_local_program::{
    DataStreamPartitionType, KernelAbiVersion, LocalProgram, ProgramNodeKind, StaticSinkProgram,
};
use novarocks_physical_plan::{
    Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource,
    FragmentId, FragmentPackage, FragmentPackageAdmission, FragmentSink, FrozenFragmentPruning,
    HashDefinition, HashPartitionScheme, NodeId, PartitionCountDomain, PartitionCountParameter,
    PartitionCountParameterId, PartitionSpaceId, PhysicalPlan, PipelineDopDomain, PlanLimits,
    PlanVersionId, PropertyProofProjectionLimits, ResultField, ResultPort, RowMultiplicity,
    ValueId, ValueOrigin, extract_fragment_packages,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
};

use crate::exec::chunk::{Chunk, ChunkSchema};
use crate::exec::fragment::program::FragmentNodeId;
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory, partition_chunk_by_hash_arrays};
use crate::exec::pipeline::binding::{ExchangeBinding, ExchangeBindings};
use crate::exec::pipeline::executor::prepare_compiled_program_pipeline_execution;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::endpoint::{RuntimeEndpoint, TaskDestination};
use crate::runtime::exchange::ExchangeKey;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::exchange::{
    CompiledExchangeReceivers, materialize_compiled_exchange_receivers,
};
use crate::runtime::task::instance::{
    ExchangeInputAssignment, ExchangeInputAssignments, TaskSinkAssignment,
};
use crate::runtime::task::io::exchange::test_support::{Fixture, UnitLoopback};
use crate::runtime::task::io::{ExchangeFrameTransmitter, NoopTaskEventSink};
use crate::runtime::task::sink::materialize_compiled_sink;

const PRODUCER_FINST: UniqueId = UniqueId::new(0x71, 0x01);
const CONSUMER_FINST: UniqueId = UniqueId::new(0x72, 0x02);
/// Literal rows `(a, b)` authored by the producer's Values node.
const ROWS: [(i64, i64); 3] = [(1, 10), (2, 20), (3, 30)];
const CONSUMER_FINST_2: UniqueId = UniqueId::new(0x72, 0x03);
const HASH_ROWS: [(i64, i64); 8] = [
    (1, 10),
    (2, 20),
    (3, 30),
    (4, 40),
    (5, 50),
    (6, 60),
    (7, 70),
    (8, 80),
];

struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn int64() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, false)
}

fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    }
}

/// Producer `Values(a, b) -> Stream(Gather)` whose edge projects `(b, a)`;
/// consumer `ExchangeSource(b', a') -> Result`. Both fragments allocate local
/// slots from zero, so the sender's wire slots are `[slot(b), slot(a)] =
/// [1, 0]` while the receiver expects `[slot(b'), slot(a')] = [0, 1]`: every
/// wire id exists in the receiver namespace in the other order.
fn plan(hashed: bool, values_rows: &[(i64, i64)]) -> (PhysicalPlan, NodeId) {
    plan_with_key_order(hashed, values_rows, false)
}

fn plan_with_key_order(
    hashed: bool,
    values_rows: &[(i64, i64)],
    reverse_keys: bool,
) -> (PhysicalPlan, NodeId) {
    plan_with_local_nullability(hashed, values_rows, reverse_keys, false)
}

fn plan_with_local_nullability(
    hashed: bool,
    values_rows: &[(i64, i64)],
    reverse_keys: bool,
    local_nullable: bool,
) -> (PhysicalPlan, NodeId) {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let edge = EdgeId::new(5);
    let producer_id = FragmentId::new(1);
    let consumer_id = FragmentId::new(2);

    let mut producer =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            producer_id,
            &fixture_sources,
        );
    let values = producer.reserve_node_id().unwrap();
    let a = producer
        .add_value(
            int64(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let b = producer
        .add_value(
            int64(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 1,
            },
        )
        .unwrap();
    let mut rows = Vec::new();
    for &(a_value, b_value) in values_rows {
        let a_cell = producer.constant(
            values,
            int64(),
            crate::exec::operators::family_fixture::constant_sources::i64(a_value),
        );
        let b_cell = producer.constant(
            values,
            int64(),
            crate::exec::operators::family_fixture::constant_sources::i64(b_value),
        );
        let a_cell = producer
            .unit(values)
            .unwrap()
            .root(a_cell, EvaluationDemand::Value, RootScope::AllPorts)
            .unwrap();
        let b_cell = producer
            .unit(values)
            .unwrap()
            .root(b_cell, EvaluationDemand::Value, RootScope::AllPorts)
            .unwrap();
        rows.push(vec![a_cell, b_cell].into_boxed_slice());
    }
    producer
        .add_values(values, rows.into_boxed_slice(), Box::from([a, b]))
        .unwrap();
    super::family_fixture::seal_no_call_units(&mut producer);
    let producer = producer
        .finish_definition(
            values,
            FragmentSink::Stream { edge },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let local_type = FunctionValueType::new(DataType::Int64, local_nullable);
    let mut consumer =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            consumer_id,
            &fixture_sources,
        );
    let exchange = consumer.reserve_node_id().unwrap();
    let b_import = consumer
        .add_value(
            local_type.clone(),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: b,
            },
        )
        .unwrap();
    let a_import = consumer
        .add_value(
            local_type.clone(),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: a,
            },
        )
        .unwrap();
    consumer
        .add_exchange_source(
            exchange,
            edge,
            Box::from([(b, b_import), (a, a_import)]),
            Box::from([b_import, a_import]),
            if hashed {
                hash(if reverse_keys {
                    [a_import, b_import]
                } else {
                    [b_import, a_import]
                })
            } else {
                Distribution::Singleton
            },
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    super::family_fixture::seal_no_call_units(&mut consumer);
    let consumer = consumer
        .finish_definition(
            exchange,
            FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let (source_distribution, destination_distribution) = if hashed {
        (
            hash(if reverse_keys { [a, b] } else { [b, a] }),
            hash(if reverse_keys {
                [a_import, b_import]
            } else {
                [b_import, a_import]
            }),
        )
    } else {
        (Distribution::Singleton, Distribution::Singleton)
    };
    let output = consumer.nodes()[&exchange].output.clone();

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([73; 16]).unwrap(),
        &fixture_sources,
    );
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: producer_id,
            projection: Box::from([b, a]),
        },
        destination: EdgeDestination {
            fragment: consumer_id,
            node: exchange,
            receive_mapping: Box::from([(b, b_import), (a, a_import)]),
        },
        partitioning: EdgePartitioning {
            source: source_distribution,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: destination_distribution,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.set_result_port(ResultPort {
        scalar_schema: None,
        fragment: consumer_id,
        output,
        fields: Box::from([
            ResultField {
                domain: crate::test_result_domain::result_value_domain(&local_type),
                name: "b".into(),
                alias: None,
                value: b_import,
                ty: local_type.clone(),
            },
            ResultField {
                domain: crate::test_result_domain::result_value_domain(&local_type),
                name: "a".into(),
                alias: None,
                value: a_import,
                ty: local_type.clone(),
            },
        ]),
    })
    .unwrap();
    (
        plan.finish_observed(&crate::exec::operators::family_fixture::constant_sources::control())
            .unwrap(),
        exchange,
    )
}

// Explicit small-fixture admission; these are test inputs, not defaults.
fn admission() -> FragmentPackageAdmission {
    FragmentPackageAdmission {
        plan_limits: PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

fn packages(plan: &PhysicalPlan) -> BTreeMap<FragmentId, FragmentPackage> {
    let pruning = plan
        .fragments()
        .keys()
        .map(|id| {
            (
                *id,
                FrozenFragmentPruning::try_new(*id, vec![], &FixtureControl).unwrap(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let admissions = plan
        .fragments()
        .keys()
        .map(|id| (*id, admission()))
        .collect::<BTreeMap<_, _>>();
    extract_fragment_packages(
        plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &FixtureControl,
    )
    .unwrap()
}

fn options(root_sink_dop: Option<NonZeroUsize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop,
        kernel_abi: KernelAbiVersion::CURRENT,
        // Explicit fixture admission; these values are not production defaults.
        constants: novarocks_functions::ConstantValidation::bounded(
            novarocks_functions::ConstantPolicy {
                max_rows: 16,
                max_array_nodes: 128,
                max_logical_elements: 1024,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            },
        ),
    }
}

fn compile(package: FragmentPackage, root_sink_dop: Option<NonZeroUsize>) -> Arc<LocalProgram> {
    // Literal-only fragments bind no function; the catalog is the real
    // sealed RAND subset because an empty catalog is refused.
    let functions = novarocks_functions::testkit::rng_subset();
    let providers =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    let validated =
        validate_fragment_providers(Arc::new(package), &providers, &FixtureControl).unwrap();
    Arc::new(
        compile_fragment(
            validated,
            &functions,
            options(root_sink_dop),
            &FixtureControl,
        )
        .unwrap_or_else(|error| panic!("fixture fragment compiles: {error}")),
    )
}

struct Programs {
    producer: Arc<LocalProgram>,
    consumer: Arc<LocalProgram>,
    receiver: NodeId,
}

/// A exchange hash scheme over the given ordered key columns.
fn hash(keys: [ValueId; 2]) -> Distribution {
    Distribution::Hash {
        keys: Box::from(keys),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([41; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([42; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 64,
                    requires_power_of_two: true,
                },
            },
            definition: HashDefinition::exchange(),
        },
    }
}

fn programs() -> Programs {
    programs_shaped(false, &ROWS)
}

#[test]
fn compiled_receivers_preserve_exact_destination_hash_key_slots() {
    let compiled = programs_shaped(true, &HASH_ROWS);
    let (id, receiver) = compiled.consumer.exchange_inputs().iter().next().unwrap();
    let slots = compiled.consumer.graph().nodes()[id.index()]
        .output_layout()
        .slots();
    // The wire order is (b, a), independently of the producer's value order.
    assert_eq!(receiver.hash_partition_slots.as_ref(), slots);
    assert_eq!(slots.len(), 2);
    let (plan, _) = plan_with_key_order(true, &HASH_ROWS, true);
    let mut cut_packages = packages(&plan);
    let reversed = compile(
        cut_packages.remove(&FragmentId::new(2)).unwrap(),
        Some(NonZeroUsize::new(1).unwrap()),
    );
    let (id, receiver) = reversed.exchange_inputs().iter().next().unwrap();
    let slots = reversed.graph().nodes()[id.index()].output_layout().slots();
    assert_eq!(
        receiver.hash_partition_slots.as_ref(),
        &[slots[1], slots[0]]
    );
    let unpartitioned = programs();
    assert!(
        unpartitioned
            .consumer
            .exchange_inputs()
            .values()
            .all(|input| input.hash_partition_slots.is_empty())
    );
}

fn programs_shaped(hashed: bool, values_rows: &[(i64, i64)]) -> Programs {
    let (plan, receiver) = plan(hashed, values_rows);
    programs_from_plan(plan, receiver)
}

fn programs_with_widened_local_roots() -> Programs {
    let (plan, receiver) = plan_with_local_nullability(false, &ROWS, false, true);
    programs_from_plan(plan, receiver)
}

fn programs_from_plan(plan: PhysicalPlan, receiver: NodeId) -> Programs {
    let mut packages = packages(&plan);
    let producer = packages.remove(&FragmentId::new(1)).unwrap();
    let consumer = packages.remove(&FragmentId::new(2)).unwrap();
    Programs {
        // The producer's sink is a stream: no root result placement.
        producer: compile(producer, None),
        consumer: compile(consumer, Some(NonZeroUsize::new(1).unwrap())),
        receiver,
    }
}

/// Delivers every encoded frame to the receiver port, as the data
/// plane does after its wire hop.
struct LoopbackTransmitter {
    unit: Arc<UnitLoopback>,
}

impl ExchangeFrameTransmitter for LoopbackTransmitter {
    fn exchange_delivery_fits(
        &self,
        request: crate::runtime::task::io::exchange_unit::ExchangeDeliverySizing<'_>,
    ) -> bool {
        self.unit.exchange_delivery_fits(request)
    }
    fn exchange_backlog_fits(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        backlog: &crate::runtime::task::io::exchange_unit::ExchangeBacklog,
    ) -> bool {
        self.unit.exchange_backlog_fits(stream, backlog)
    }

    fn deliver_unit(
        &self,
        frame: crate::runtime::task::io::exchange_unit::ExchangeUnitFrame,
        stop: tokio_util::sync::CancellationToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: crate::runtime::task::io::exchange_unit::ExchangeDeliveryCallback,
    ) {
        self.unit.deliver_unit(frame, stop, activity, done);
    }
    fn register_unit_demands(
        &self,
        destination: RuntimeEndpoint,
        entries: Vec<crate::runtime::task::io::exchange_unit::ExchangeDemandEntry>,
        stop: tokio_util::sync::CancellationToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: crate::runtime::task::io::exchange_unit::ExchangeDemandCallback,
    ) {
        self.unit
            .register_unit_demands(destination, entries, stop, activity, done)
    }
    fn watch_unit_facts(
        &self,
        destination: RuntimeEndpoint,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        wake: crate::runtime::task::io::exchange_unit::ExchangeGrantWake,
    ) -> Result<(), novarocks_failure_types::FailureFact> {
        self.unit.watch_unit_facts(destination, stream, wake)
    }
    fn forget_unit_facts(&self, stream: novarocks_execution_types::ExchangeStreamIdentity) {
        self.unit.forget_unit_facts(stream)
    }
    fn schedule_unit_retry(
        &self,
        delay: Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<(), novarocks_failure_types::FailureFact> {
        self.unit.schedule_unit_retry(delay, activity, task)
    }
}

fn runtime_state() -> Arc<RuntimeState> {
    Arc::new(RuntimeState::for_local_execution(
        None,
        None,
        None,
        None,
        None,
        Some(crate::runtime::mem_tracker::MemTracker::new_root(
            "compiled exchange tests",
        )),
        Some(crate::runtime::execution_runtime::test_execution_runtime()),
    ))
}

fn task_key(id: UniqueId) -> Option<(i64, i64)> {
    Some((id.high(), id.low()))
}

fn assignments(receiver: NodeId) -> ExchangeInputAssignments {
    ExchangeInputAssignments::new(BTreeMap::from([(
        FragmentNodeId::new(i32::try_from(receiver.get()).unwrap()),
        ExchangeInputAssignment::new(NonZeroUsize::new(1).unwrap()),
    )]))
}

fn stream_assignment() -> TaskSinkAssignment {
    TaskSinkAssignment::StreamDestinations {
        destinations: vec![
            TaskDestination::new(
                CONSUMER_FINST,
                RuntimeEndpoint::new("127.0.0.1", 9030).expect("endpoint"),
                PRODUCER_FINST,
                0,
                1,
            )
            .expect("destination"),
        ],
        sender_id: None,
    }
}

fn receivers(programs: &Programs, fixture: &Fixture) -> CompiledExchangeReceivers {
    receivers_at(programs, fixture, CONSUMER_FINST)
}

fn receivers_at(
    programs: &Programs,
    fixture: &Fixture,
    instance: UniqueId,
) -> CompiledExchangeReceivers {
    materialize_compiled_exchange_receivers(
        &programs.consumer,
        instance,
        &assignments(programs.receiver),
        fixture.port.clone(),
        Some(&fixture.creation(instance)),
    )
    .expect("compiled receivers")
}

fn run(
    fixture: &Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
) {
    prepare_compiled_program_pipeline_execution(
        Arc::clone(program),
        sink,
        bindings,
        task_key(instance),
        1,
        fixture.state(instance),
        Arc::new(NoopTaskEventSink),
    )
    .expect("compiled program prepares drivers")
    .start()
    .join()
    .expect("compiled program runs");
}

fn prepare_error(
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
) -> String {
    match prepare_compiled_program_pipeline_execution(
        Arc::clone(program),
        sink,
        bindings,
        task_key(instance),
        1,
        runtime_state(),
        Arc::new(NoopTaskEventSink),
    ) {
        Ok(_) => panic!("compiled program must be refused"),
        Err(error) => error.to_string(),
    }
}

fn int64_column(chunk: &Chunk, column: usize) -> Vec<i64> {
    chunk
        .record_batch()
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 column")
        .values()
        .to_vec()
}

// Values -> Stream(Gather) | ExchangeSource -> Result, both compiled by
// local-compiler and executed through compiled operators only. The receiver
// binds wire columns by position; by slot id it would swap `a` and `b`.
#[test]
fn compiled_gather_stream_reaches_compiled_exchange_source_positionally() {
    assert_gather_stream_positionally(programs(), [false, false]);
}

#[test]
fn compiled_required_wire_reaches_nullable_local_source_without_changing_values_or_order() {
    assert_gather_stream_positionally(programs_with_widened_local_roots(), [true, true]);
}

fn assert_gather_stream_positionally(programs: Programs, local_nullable: [bool; 2]) {
    // The producer routes to the consumer's physical exchange node, and its
    // wire slot ids collide with the receiver's in the opposite order: the
    // exact shape a slot-id binding would silently swap.
    let Some(StaticSinkProgram::DataStream { branch, .. }) = programs.producer.graph().sink()
    else {
        panic!("the producer compiles to a single-branch stream sink");
    };
    let (&source, input) = programs
        .consumer
        .exchange_inputs()
        .iter()
        .next()
        .expect("one compiled exchange input");
    assert_eq!(programs.consumer.exchange_inputs().len(), 1);
    assert_eq!(input.receiver_node, programs.receiver.get());
    assert_eq!((input.edge, input.source_fragment), (5, 1));
    let local_layout = programs.consumer.graph().nodes()[source.index()].output_layout();
    assert_eq!(local_layout.slots(), &[SlotId::new(0), SlotId::new(1)]);
    assert_eq!(input.wire_layout.slots(), &[SlotId::new(0), SlotId::new(1)]);
    for (ordinal, nullable) in local_nullable.into_iter().enumerate() {
        let required = FunctionValueType::new(DataType::Int64, false);
        let local = FunctionValueType::new(DataType::Int64, nullable);
        for (layout, expected) in [(&input.wire_layout, &required), (local_layout, &local)] {
            assert!(
                layout
                    .value_binding_at(ordinal)
                    .unwrap()
                    .borrowed()
                    .exactly_equals_observed(expected.typed_binding().borrowed(), || Ok::<
                        (),
                        std::convert::Infallible,
                    >(
                        ()
                    ))
                    .unwrap()
            );
        }
    }
    assert_eq!(
        branch.dest_node_id(),
        i32::try_from(programs.receiver.get()).unwrap()
    );
    let receiver_slots = programs.consumer.graph().nodes()[source.index()]
        .output_layout()
        .slots()
        .to_vec();
    let mut wire = branch.output_columns().to_vec();
    let mut expected = receiver_slots.clone();
    wire.sort();
    expected.sort();
    assert_eq!(wire, expected, "every wire slot id exists in the receiver");
    assert_ne!(
        branch.output_columns(),
        receiver_slots.as_slice(),
        "sender and receiver namespaces disagree on order"
    );

    let fixture = Fixture::new();
    let port = fixture.port.clone();
    let CompiledExchangeReceivers {
        registrations,
        bindings,
    } = receivers(&programs, &fixture);
    for registration in registrations {
        let key = registration.key;
        port.register(registration).expect("register receiver");
        fixture.bind(key, &[PRODUCER_FINST]);
    }

    let producer_sink = fixture
        .sink(
            &programs.producer,
            &stream_assignment(),
            PRODUCER_FINST,
            Arc::new(LoopbackTransmitter {
                unit: fixture.transport.clone(),
            }),
            None,
            None,
        )
        .expect("compiled stream sink");
    run(
        &fixture,
        &programs.producer,
        producer_sink,
        ExchangeBindings::default(),
        PRODUCER_FINST,
    );

    let output = ResultSinkBuffer::new();
    let consumer_sink = materialize_compiled_sink(
        &programs.consumer,
        &TaskSinkAssignment::None,
        CONSUMER_FINST,
        crate::runtime::task::io::exchange::discard_exchange_transmitter(),
        Some(Box::new(ResultSinkFactory::new(output.clone()))),
        None,
        &fixture.runtime,
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .expect("compiled result sink");
    run(
        &fixture,
        &programs.consumer,
        consumer_sink,
        bindings,
        CONSUMER_FINST,
    );

    let chunks = output.take_chunks();
    let mut rows = Vec::new();
    for chunk in &chunks {
        let schema = chunk.chunk_schema_ref();
        assert_eq!(schema.slots().len(), 2);
        assert_eq!(schema.slots()[0].slot_id(), SlotId::new(0));
        assert_eq!(schema.slots()[1].slot_id(), SlotId::new(1));
        for (ordinal, nullable) in local_nullable.into_iter().enumerate() {
            assert_eq!(schema.slots()[ordinal].data_type(), &DataType::Int64);
            assert_eq!(schema.slots()[ordinal].nullable(), nullable);
            assert_eq!(
                chunk.record_batch().schema().field(ordinal).is_nullable(),
                nullable
            );
            assert_eq!(chunk.columns()[ordinal].null_count(), 0);
        }
        let b = int64_column(chunk, 0);
        let a = int64_column(chunk, 1);
        rows.extend(b.into_iter().zip(a));
    }
    assert_eq!(
        rows,
        [(10, 1), (20, 2), (30, 3)],
        "result rows are (b, a) in literal order"
    );
}

#[test]
fn compiled_exchange_source_requires_exactly_its_own_receiver_binding() {
    let programs = programs();
    let fixture = Fixture::new();
    let port = fixture.port.clone();
    let result_sink = || -> Box<dyn OperatorFactory> {
        Box::new(ResultSinkFactory::new(ResultSinkBuffer::new()))
    };

    let missing = prepare_error(
        &programs.consumer,
        result_sink(),
        ExchangeBindings::default(),
        CONSUMER_FINST,
    );
    assert!(missing.contains("missing exchange binding"), "{missing}");

    let receiver = i32::try_from(programs.receiver.get()).unwrap();
    let binding = |node_id: i32, instance: UniqueId| ExchangeBinding {
        key: ExchangeKey {
            task_key_hi: instance.high(),
            task_key_lo: instance.low(),
            node_id,
        },
        expected_senders: 1,
        receiver_port: Arc::clone(&port),
    };

    let mut extra = ExchangeBindings::default();
    extra.insert(receiver, binding(receiver, CONSUMER_FINST));
    extra.insert(receiver + 97, binding(receiver + 97, CONSUMER_FINST));
    let extra = prepare_error(&programs.consumer, result_sink(), extra, CONSUMER_FINST);
    assert!(extra.contains("has no compiled exchange source"), "{extra}");

    let mut miskeyed = ExchangeBindings::default();
    miskeyed.insert(receiver, binding(receiver + 1, CONSUMER_FINST));
    let miskeyed = prepare_error(&programs.consumer, result_sink(), miskeyed, CONSUMER_FINST);
    assert!(miskeyed.contains("is keyed to node"), "{miskeyed}");

    let mut foreign = ExchangeBindings::default();
    foreign.insert(receiver, binding(receiver, PRODUCER_FINST));
    let foreign = prepare_error(&programs.consumer, result_sink(), foreign, CONSUMER_FINST);
    assert!(
        foreign.contains("belongs to fragment instance"),
        "{foreign}"
    );

    // The receiver projection itself refuses assignments that do not cover
    // exactly the compiled receivers.
    let uncovered = match materialize_compiled_exchange_receivers(
        &programs.consumer,
        CONSUMER_FINST,
        &ExchangeInputAssignments::default(),
        Arc::clone(&port),
        Some(&crate::runtime::task::exchange::test_receiver_creation_factory()),
    ) {
        Ok(_) => panic!("a receiver without an assignment must be refused"),
        Err(error) => error,
    };
    assert!(
        uncovered.detail().contains("missing exchange assignment"),
        "{uncovered}"
    );
    let mut surplus = BTreeMap::from([(
        FragmentNodeId::new(receiver),
        ExchangeInputAssignment::new(NonZeroUsize::new(1).unwrap()),
    )]);
    surplus.insert(
        FragmentNodeId::new(receiver + 97),
        ExchangeInputAssignment::new(NonZeroUsize::new(1).unwrap()),
    );
    let surplus = match materialize_compiled_exchange_receivers(
        &programs.consumer,
        CONSUMER_FINST,
        &ExchangeInputAssignments::new(surplus),
        Arc::clone(&port),
        Some(&crate::runtime::task::exchange::test_receiver_creation_factory()),
    ) {
        Ok(_) => panic!("an assignment without a receiver must be refused"),
        Err(error) => error,
    };
    assert!(
        surplus.detail().contains("has no compiled exchange source"),
        "{surplus}"
    );
}

#[test]
fn compiled_sink_materialization_refuses_mismatched_capabilities() {
    let runtime = crate::runtime::execution_runtime::test_execution_runtime();
    let programs = programs();
    let transmitter = crate::runtime::task::io::exchange::discard_exchange_transmitter;
    let detail = |result: Result<
        Box<dyn OperatorFactory>,
        crate::runtime::task::LocalTaskLaunchError,
    >| match result {
        Ok(_) => panic!("compiled sink must be refused"),
        Err(error) => error.detail().to_string(),
    };

    let no_result_sink = detail(materialize_compiled_sink(
        &programs.consumer,
        &TaskSinkAssignment::None,
        CONSUMER_FINST,
        transmitter(),
        None,
        None,
        &runtime,
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    ));
    assert!(
        no_result_sink.contains("requires a result sink"),
        "{no_result_sink}"
    );

    let stray_result_sink = detail(materialize_compiled_sink(
        &programs.producer,
        &stream_assignment(),
        PRODUCER_FINST,
        transmitter(),
        Some(Box::new(ResultSinkFactory::new(ResultSinkBuffer::new()))),
        None,
        &runtime,
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    ));
    assert!(
        stray_result_sink.contains("cannot take a result sink"),
        "{stray_result_sink}"
    );

    let no_destinations = detail(materialize_compiled_sink(
        &programs.producer,
        &TaskSinkAssignment::None,
        PRODUCER_FINST,
        transmitter(),
        None,
        None,
        &runtime,
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    ));
    assert!(
        no_destinations.contains("cannot be materialized with assignment none"),
        "{no_destinations}"
    );
}

fn destination(instance: UniqueId) -> TaskDestination {
    TaskDestination::new(
        instance,
        RuntimeEndpoint::new("127.0.0.1", 9030).expect("endpoint"),
        PRODUCER_FINST,
        0,
        1,
    )
    .expect("destination")
}

/// The producer's Values chunk exactly as its root output port presents it.
fn producer_chunk(program: &LocalProgram) -> Chunk {
    let root = program.graph().root();
    let ProgramNodeKind::Values { values } = program.graph().nodes()[root.index()].kind() else {
        panic!("the producer root is its Values node");
    };
    Chunk::new_with_chunk_schema(
        values.batch().expect("constant producer Values").clone(),
        ChunkSchema::from_compiled_layout(values.layout()).expect("compiled layout"),
    )
}

fn sorted(mut rows: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    rows.sort_unstable();
    rows
}

// Values -> Stream(Hash[b, a]) to two consumer instances. The partition keys
// are compiled SlotId roots over the sink's input port; each destination must
// receive exactly the rows the exchange placement assigns to it when
// applied to the same key columns in key order.
#[test]
fn compiled_hash_stream_places_rows_by_the_exchange_hash_of_its_key_roots() {
    let programs = programs_shaped(true, &HASH_ROWS);
    let Some(StaticSinkProgram::DataStream { branch, .. }) = programs.producer.graph().sink()
    else {
        panic!("the producer compiles to a single-branch stream sink");
    };
    assert_eq!(
        branch.partition_type(),
        DataStreamPartitionType::HashPartitioned
    );
    assert_eq!(branch.partition_exprs().len(), 2);

    let chunk = producer_chunk(&programs.producer);
    assert_eq!(
        int64_column(&chunk, 0),
        HASH_ROWS.iter().map(|(a, _)| *a).collect::<Vec<_>>(),
        "the Values port is (a, b)"
    );
    let keys: Vec<ArrayRef> = vec![
        Arc::clone(chunk.record_batch().column(1)),
        Arc::clone(chunk.record_batch().column(0)),
    ];
    let expected = partition_chunk_by_hash_arrays(&chunk, &keys, 2, false)
        .expect("oracle placement")
        .iter()
        .map(|part| {
            if part.is_empty() {
                return Vec::new();
            }
            sorted(
                int64_column(part, 1)
                    .into_iter()
                    .zip(int64_column(part, 0))
                    .collect(),
            )
        })
        .collect::<Vec<_>>();
    assert!(
        expected.iter().all(|rows| !rows.is_empty()),
        "fixture rows reach both destinations: {expected:?}"
    );

    let fixture = Fixture::new();
    let port = fixture.port.clone();
    let mut consumer_bindings = Vec::new();
    for instance in [CONSUMER_FINST, CONSUMER_FINST_2] {
        let CompiledExchangeReceivers {
            registrations,
            bindings,
        } = receivers_at(&programs, &fixture, instance);
        for registration in registrations {
            let key = registration.key;
            port.register(registration).expect("register receiver");
            fixture.bind(key, &[PRODUCER_FINST]);
        }
        consumer_bindings.push((instance, bindings));
    }

    let producer_sink = fixture
        .sink(
            &programs.producer,
            &TaskSinkAssignment::StreamDestinations {
                destinations: vec![destination(CONSUMER_FINST), destination(CONSUMER_FINST_2)],
                sender_id: None,
            },
            PRODUCER_FINST,
            Arc::new(LoopbackTransmitter {
                unit: fixture.transport.clone(),
            }),
            None,
            None,
        )
        .expect("compiled hash stream sink");
    run(
        &fixture,
        &programs.producer,
        producer_sink,
        ExchangeBindings::default(),
        PRODUCER_FINST,
    );

    for (index, (instance, bindings)) in consumer_bindings.into_iter().enumerate() {
        let output = ResultSinkBuffer::new();
        let consumer_sink = materialize_compiled_sink(
            &programs.consumer,
            &TaskSinkAssignment::None,
            instance,
            crate::runtime::task::io::exchange::discard_exchange_transmitter(),
            Some(Box::new(ResultSinkFactory::new(output.clone()))),
            None,
            &fixture.runtime,
            crate::exec::pipeline::driver_step::WorkPages::ENGINE,
        )
        .expect("compiled result sink");
        run(
            &fixture,
            &programs.consumer,
            consumer_sink,
            bindings,
            instance,
        );
        let mut rows = Vec::new();
        for chunk in &output.take_chunks() {
            rows.extend(
                int64_column(chunk, 0)
                    .into_iter()
                    .zip(int64_column(chunk, 1)),
            );
        }
        assert_eq!(
            sorted(rows),
            expected[index],
            "destination {index} receives exactly its hash placement as (b, a)"
        );
    }
}

// Intended append to compiled_exchange_tests.rs; reuses its private fixture helpers.
fn drop_distribution_key_project_plan(
    hashed: bool,
    values_rows: &[(i64, i64)],
) -> (PhysicalPlan, NodeId) {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let edge = EdgeId::new(5);
    let producer_id = FragmentId::new(1);
    let consumer_id = FragmentId::new(2);
    let result_id = FragmentId::new(3);
    let gather = EdgeId::new(6);

    let mut producer =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            producer_id,
            &fixture_sources,
        );
    let values = producer.reserve_node_id().unwrap();
    let a = producer
        .add_value(
            int64(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let b = producer
        .add_value(
            int64(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 1,
            },
        )
        .unwrap();
    let mut rows = Vec::new();
    for &(a_value, b_value) in values_rows {
        let a_cell = producer.constant(
            values,
            int64(),
            crate::exec::operators::family_fixture::constant_sources::i64(a_value),
        );
        let b_cell = producer.constant(
            values,
            int64(),
            crate::exec::operators::family_fixture::constant_sources::i64(b_value),
        );
        let a_cell = producer
            .unit(values)
            .unwrap()
            .root(a_cell, EvaluationDemand::Value, RootScope::AllPorts)
            .unwrap();
        let b_cell = producer
            .unit(values)
            .unwrap()
            .root(b_cell, EvaluationDemand::Value, RootScope::AllPorts)
            .unwrap();
        rows.push(vec![a_cell, b_cell].into_boxed_slice());
    }
    producer
        .add_values(values, rows.into_boxed_slice(), Box::from([a, b]))
        .unwrap();
    super::family_fixture::seal_no_call_units(&mut producer);
    let producer = producer
        .finish_definition(
            values,
            FragmentSink::Stream { edge },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut consumer =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            consumer_id,
            &fixture_sources,
        );
    let exchange = consumer.reserve_node_id().unwrap();
    let b_import = consumer
        .add_value(
            int64(),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: b,
            },
        )
        .unwrap();
    let a_import = consumer
        .add_value(
            int64(),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: a,
            },
        )
        .unwrap();
    consumer
        .add_exchange_source(
            exchange,
            edge,
            Box::from([(b, b_import), (a, a_import)]),
            Box::from([b_import, a_import]),
            if hashed {
                hash([b_import, a_import])
            } else {
                Distribution::Unconstrained
            },
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let project = consumer.reserve_node_id().unwrap();
    let selected = consumer
        .unit(project)
        .unwrap()
        .add(None, int64(), ExprKind::input(b_import))
        .unwrap();
    let selected = consumer
        .unit(project)
        .unwrap()
        .root(selected, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    consumer
        .add_project(
            project,
            exchange,
            Box::from([(selected, b_import)]),
            Box::from([b_import]),
        )
        .unwrap();
    super::family_fixture::seal_no_call_units(&mut consumer);
    let consumer = consumer
        .finish_definition(
            project,
            FragmentSink::Stream { edge: gather },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Spread {
                max_instances: None,
            },
        )
        .unwrap();
    assert_eq!(
        consumer.nodes()[&project].output_properties.distribution,
        Distribution::Unconstrained
    );
    if hashed {
        assert!(matches!(
            consumer.nodes()[&exchange].output_properties.distribution,
            Distribution::Hash { .. }
        ));
    } else {
        assert_eq!(
            consumer.nodes()[&exchange].output_properties.distribution,
            Distribution::Unconstrained
        );
    }
    let (source_distribution, destination_distribution) = if hashed {
        (hash([b, a]), hash([b_import, a_import]))
    } else {
        (Distribution::Unconstrained, Distribution::Unconstrained)
    };

    // Result placement is a separate Singleton anchor. The intermediate
    // receiver under test has no such proof for its Unconstrained input.
    let mut result =
        super::family_fixture::constant_sources::FragmentBuilder::new(result_id, &fixture_sources);
    let result_root = result.reserve_node_id().unwrap();
    let b_result = result
        .add_value(
            int64(),
            ValueOrigin::ExchangeImport {
                edge: gather,
                source_value: b_import,
            },
        )
        .unwrap();
    result
        .add_exchange_source(
            result_root,
            gather,
            Box::new([(b_import, b_result)]),
            Box::new([b_result]),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let result = result
        .finish_definition(
            result_root,
            FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let output = result.nodes()[&result_root].output.clone();

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([73; 16]).unwrap(),
        &fixture_sources,
    );
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_fragment(result).unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: producer_id,
            projection: Box::from([b, a]),
        },
        destination: EdgeDestination {
            fragment: consumer_id,
            node: exchange,
            receive_mapping: Box::from([(b, b_import), (a, a_import)]),
        },
        partitioning: EdgePartitioning {
            source: source_distribution,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: destination_distribution,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: gather,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: consumer_id,
            projection: Box::new([b_import]),
        },
        destination: EdgeDestination {
            fragment: result_id,
            node: result_root,
            receive_mapping: Box::new([(b_import, b_result)]),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.set_result_port(ResultPort {
        scalar_schema: None,
        fragment: result_id,
        output,
        fields: Box::from([ResultField {
            domain: crate::test_result_domain::result_value_domain(&int64()),
            name: "b".into(),
            alias: None,
            value: b_result,
            ty: int64(),
        }]),
    })
    .unwrap();
    (
        plan.finish_observed(&crate::exec::operators::family_fixture::constant_sources::control())
            .unwrap(),
        exchange,
    )
}

/// Literal cells are the only roots; each gets one eager use.
#[test]
fn checked_hash_receiver_project_may_drop_a_distribution_key() {
    let (plan, _) = drop_distribution_key_project_plan(true, &ROWS);
    let mut checked = packages(&plan);
    let consumer = compile(
        checked.remove(&FragmentId::new(2)).unwrap(),
        Some(NonZeroUsize::new(1).unwrap()),
    );
    assert!(
        consumer
            .graph()
            .nodes()
            .iter()
            .any(|node| matches!(node.kind(), ProgramNodeKind::Project { .. }))
    );
}

#[test]
fn unknown_exchange_source_does_not_gain_project_placement() {
    let (plan, receiver) = drop_distribution_key_project_plan(false, &ROWS);
    let mut checked = packages(&plan);
    let consumer = checked.remove(&FragmentId::new(2)).unwrap();
    let functions = novarocks_functions::testkit::rng_subset();
    let providers =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    let validated =
        validate_fragment_providers(Arc::new(consumer), &providers, &FixtureControl).unwrap();
    let result = compile_fragment(
        validated,
        &functions,
        options(Some(NonZeroUsize::new(1).unwrap())),
        &FixtureControl,
    );
    assert!(
        matches!(result, Err(novarocks_local_compiler::FragmentCompileError::Unsupported { node: Some(node), feature: "unconstrained distribution without a runtime-split scan placement" }) if node == receiver)
    );
}

#[test]
fn compiled_receiver_schema_uses_real_creator_until_last_slot_after_program_exit() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::runtime::mem_tracker::MemTracker;
    use crate::runtime::runtime_state::RuntimeErrorState;
    let programs = programs_with_widened_local_roots();
    let weak = Arc::downgrade(&programs.consumer);
    let fixture = Fixture::new();
    let port = fixture.port.clone();
    let assignment = assignments(programs.receiver);
    let missing = match materialize_compiled_exchange_receivers(
        &programs.consumer,
        CONSUMER_FINST,
        &assignment,
        port.clone(),
        None,
    ) {
        Ok(_) => panic!("receiver schema needs its actual creator"),
        Err(cause) => cause,
    };
    assert!(matches!(missing, ConstructionFailure::MissingOwner));
    let tracker = MemTracker::new_root("compiled receiver independent schema");
    let factory = super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        Arc::new(RuntimeErrorState::default()),
    );
    let receivers = materialize_compiled_exchange_receivers(
        &programs.consumer,
        CONSUMER_FINST,
        &assignment,
        port,
        Some(&factory),
    )
    .unwrap();
    let wire_schema = receivers.registrations[0].wire_chunk_schema.clone();
    let schema = receivers.registrations[0].expected_chunk_schema.clone();
    let wire_slot = wire_schema.slots()[0].clone();
    let slot = schema.slots()[0].clone();
    assert!(wire_schema.is_typed());
    assert_eq!(wire_schema.slots().len(), 2);
    assert_eq!(schema.slots().len(), 2);
    for ordinal in 0..2 {
        assert!(!wire_schema.slots()[ordinal].nullable());
        assert!(schema.slots()[ordinal].nullable());
    }
    assert!(schema.is_typed());
    assert!(
        schema
            .slots()
            .iter()
            .all(|slot| slot.field_ref().metadata().as_arc().is_none())
    );
    drop(receivers);
    drop(factory);
    drop(programs);
    assert!(weak.upgrade().is_none());
    assert!(tracker.current() > 0);
    drop(wire_schema);
    drop(schema);
    assert!(tracker.current() > 0);
    drop(wire_slot);
    assert!(tracker.current() > 0);
    drop(slot);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_receiver_schema_first_memory_refusal_rolls_back_without_registration() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::runtime::mem_tracker::MemTracker;
    use crate::runtime::runtime_state::RuntimeErrorState;
    let programs = programs();
    let fixture = Fixture::new();
    let port = fixture.port.clone();
    let tracker = MemTracker::new_root("compiled receiver first schema refusal");
    let factory = super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        Arc::new(RuntimeErrorState::default()),
    );
    let baseline = tracker.current();
    assert!(baseline > 0);
    tracker.install_limit_once(baseline + 1).unwrap();
    let error = match materialize_compiled_exchange_receivers(
        &programs.consumer,
        CONSUMER_FINST,
        &assignments(programs.receiver),
        port,
        Some(&factory),
    ) {
        Ok(_) => panic!("actual schema allocation crosses its installed tracker limit"),
        Err(cause) => cause,
    };
    assert!(matches!(error, ConstructionFailure::Memory(_)));
    assert_eq!(tracker.current(), baseline);
    drop(factory);
    assert_eq!(tracker.current(), 0);
}

// The retained DataStream path must bind the outbound gate at materialization,
// before an operator can send. Multi/split legacy fixture materializers retire
// with their old evaluator; this uses an actual compiled single-branch sink.
#[test]
fn compiled_stream_materialization_keeps_its_exact_edge_gate() {
    let runtime = crate::runtime::execution_runtime::test_execution_runtime();
    let programs = programs();
    let gates =
        crate::runtime::task::io::exchange_edge::ExchangeEdgeGates::try_new(std::iter::empty())
            .unwrap();
    for gated in [false, true] {
        let factory = materialize_compiled_sink(
            &programs.producer,
            &stream_assignment(),
            PRODUCER_FINST,
            crate::runtime::task::io::exchange::discard_exchange_transmitter(),
            None,
            gated.then(|| Arc::clone(&gates)),
            &runtime,
            crate::exec::pipeline::driver_step::WorkPages::ENGINE,
        )
        .unwrap();
        assert_eq!(factory.is_edge_gated(), gated);
        let expected = format!(
            "EXCHANGE_SINK (id={})",
            programs.producer.graph().root().index()
        );
        assert_eq!(factory.name(), expected);
        assert_eq!(factory.create(1, 0).name(), expected);
    }
}

include!("compiled_router_runtime_tests.rs");
