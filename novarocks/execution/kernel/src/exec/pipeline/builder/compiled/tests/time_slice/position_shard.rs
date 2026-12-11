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

use std::{collections::BTreeMap, num::NonZeroUsize};

use arrow::{
    array::{BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray},
    datatypes::{DataType, Field, Schema},
};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_contract::{ConnectorMutationContributionGroupId, WriteTargetOrdinal};
use novarocks_execution_types::{
    DataStreamPartitionType, ExchangeDeliveryRequirement, ExchangeInputOrder,
};
use novarocks_local_program::SlotId;
use novarocks_local_program::{
    BindingRequirement, BindingRequirements, CompileProfile, CompiledExchangeInput,
    CompiledExchangeRouting, CompiledProgramFacts, DiagnosticSourceNodeId, InputCompletion,
    KernelAbiVersion, LocalOperatorId, LocalOperatorOrigin, LocalOperatorProvenance,
    LocalProgramGraph, MetricAggregation, OperatorMetricAggregation, ProgramChannelLayoutRole,
    ProgramChannelSite, ProgramNode, ProgramNodeId, ProgramNodeKind, ProgramOutputRole,
    ProgramPositionShardInput, StaticLayout, StaticSinkProgram, StaticStreamBranch,
    StaticStreamContract, StaticStreamRouting, StaticValues,
};
use novarocks_scalar_types::FunctionValueType;
use roaring::RoaringBitmap;

use super::{
    Arc, DeliveryBuffer, Duration, ENGINE_OUTPUT_POLICY, ExchangeBindings, LocalProgram,
    NonZeroU32, NoopTaskEventSink, RecordingSink, ScanBindings, ScanOutputPolicy,
    test_execution_runtime_with_slice,
};
use crate::{
    exec::{
        chunk::typed_fixture,
        operators::{
            aggregate_fixture::{
                LoopbackTransmitter, destination, register, stream_sink, try_run_with_scans,
            },
            family_fixture::FixtureControl,
        },
        pipeline::executor::prepare_compiled_program_with_sink_materializer,
    },
    runtime::task::{
        CompiledWriterBindings, io::exchange::test_support::Fixture, sink::MaterializedCompiledSink,
    },
};

const SOURCE: UniqueId = UniqueId::new(17, 1);
const DESTINATION: UniqueId = UniqueId::new(17, 2);
const RECEIVER: u32 = 47;

fn layout(start: u32, columns: &[(&str, DataType, bool)]) -> StaticLayout {
    let slots = (start..)
        .map(SlotId::new)
        .take(columns.len())
        .collect::<Vec<_>>();
    let types = columns
        .iter()
        .map(|(_, ty, nullable)| FunctionValueType::new(ty.clone(), *nullable))
        .collect::<Vec<_>>();
    typed_fixture::layout(
        Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, ty, nullable)| Field::new(*name, ty.clone(), *nullable))
                .collect::<Vec<_>>(),
        )),
        &slots,
        &types,
    )
}

fn node(
    id: ProgramNodeId,
    physical: u32,
    kind: ProgramNodeKind,
    layout: &StaticLayout,
) -> ProgramNode {
    ProgramNode::new_local(
        id,
        vec![DiagnosticSourceNodeId::new(physical)],
        kind,
        layout.clone(),
    )
}

fn checked_program(
    nodes: Vec<ProgramNode>,
    root: ProgramNodeId,
    sink: StaticSinkProgram,
    requirements: Vec<BindingRequirement>,
    facts: CompiledProgramFacts,
) -> Arc<LocalProgram> {
    let layout_identity = nodes[root.index()].output_layout().identity().unwrap();
    let graph = LocalProgramGraph::try_new_with_sink(
        nodes,
        root,
        &[],
        CompileProfile::new(
            NonZeroUsize::MIN,
            None,
            layout_identity,
            KernelAbiVersion::CURRENT,
        ),
        BindingRequirements::try_new(requirements).unwrap(),
        Some(sink),
    )
    .unwrap();
    let channels = graph
        .nodes()
        .iter()
        .flat_map(|node| {
            let layout = node.output_layout();
            (0..layout.slots().len()).map(move |ordinal| {
                (
                    ProgramChannelSite::Layout {
                        node: node.local_id().unwrap(),
                        role: ProgramChannelLayoutRole::NodeOutput,
                        ordinal: ordinal as u32,
                    },
                    FunctionValueType::try_from_typed_binding(
                        layout.value_binding_at(ordinal).unwrap().clone(),
                    )
                    .unwrap(),
                )
            })
        })
        .collect();
    let operators = graph
        .nodes()
        .iter()
        .map(|node| {
            let local = node.local_id().unwrap();
            let id = LocalOperatorId::new(local.index() as u32);
            LocalOperatorProvenance {
                id,
                lowered_nodes: Box::from([local]),
                sources: node.physical_sources().into(),
                origin: LocalOperatorOrigin::Direct,
                cost_owner: id,
                metrics: OperatorMetricAggregation {
                    cpu_time: MetricAggregation::Sum,
                    wall_time: MetricAggregation::Maximum,
                    peak_retained_bytes: MetricAggregation::Maximum,
                },
            }
        })
        .collect();
    let sources = graph
        .nodes()
        .iter()
        .flat_map(|node| node.physical_sources().iter().copied())
        .collect();
    Arc::new(
        LocalProgram::try_new(
            graph,
            vec![],
            vec![],
            channels,
            operators,
            &sources,
            facts,
            &FixtureControl,
        )
        .unwrap(),
    )
}

fn programs() -> [Arc<LocalProgram>; 2] {
    let partition = DataType::Struct(Default::default());
    let input = layout(
        1,
        &[
            ("file", DataType::Utf8, false),
            ("position", DataType::Int64, false),
            ("spec_id", DataType::Int32, false),
            ("partition", partition.clone(), false),
        ],
    );
    let output = layout(
        10,
        &[
            ("file", DataType::Utf8, false),
            ("spec_id", DataType::Int32, false),
            ("partition", partition, false),
            ("author", DataType::Int64, false),
            ("high32", DataType::Int32, false),
            ("container", DataType::Int32, false),
            ("index", DataType::Int64, false),
            ("count", DataType::Int64, false),
            ("bitmap", DataType::Binary, false),
        ],
    );
    let group = ConnectorMutationContributionGroupId::from_bytes([7; 32]);
    let role = ProgramOutputRole::PositionContribution {
        group,
        target: WriteTargetOrdinal::try_new(0).unwrap(),
    };
    let delivery = ExchangeDeliveryRequirement::MustDrain;
    let batch = RecordBatch::try_new(
        input.schema().clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "a", "b", "a", "a", "b"])),
            Arc::new(Int64Array::from(vec![
                66_001,
                66_003,
                9,
                (1_i64 << 32) + 3,
                66_001,
                13,
            ])),
            Arc::new(Int32Array::from(vec![1, 1, 2, 1, 1, 2])),
            Arc::new(StructArray::new_empty_fields(6, None)),
        ],
    )
    .unwrap();
    let leaf = ProgramNodeId::new(0);
    let root = ProgramNodeId::new(1);
    let sender_sink = StaticSinkProgram::try_data_stream(
        StaticStreamBranch::try_new(
            RECEIVER as i32,
            DataStreamPartitionType::Unpartitioned,
            vec![],
            input.slots().to_vec(),
            StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role,
                delivery,
                routing: StaticStreamRouting::Ordinary,
            },
        )
        .unwrap(),
        &[],
    )
    .unwrap();
    let values = StaticValues::try_new(batch, input.clone()).unwrap();
    let sender = checked_program(
        vec![node(leaf, 1, ProgramNodeKind::Values { values }, &input)],
        leaf,
        sender_sink,
        vec![BindingRequirement::ExchangeOutput {
            role,
            delivery,
            branch: 0,
            layout: input.clone(),
        }],
        CompiledProgramFacts::default(),
    );
    let [file, position, spec_id, partition] = input.slots().try_into().unwrap();
    let receiver = checked_program(
        vec![
            node(
                leaf,
                RECEIVER,
                ProgramNodeKind::ExchangeSource {
                    runtime_filters: Default::default(),
                    hash_partition_exprs: vec![],
                },
                &input,
            ),
            node(
                root,
                48,
                ProgramNodeKind::PositionShard {
                    group,
                    inputs: Box::from([ProgramPositionShardInput {
                        input: leaf,
                        file,
                        position,
                        spec_id,
                        partition,
                    }]),
                    output_slots: output.slots().try_into().unwrap(),
                },
                &output,
            ),
        ],
        root,
        StaticSinkProgram::Result,
        vec![
            BindingRequirement::ExchangeInput {
                order: ExchangeInputOrder::Unordered,
                role,
                delivery,
                node: leaf,
                layout: input.clone(),
            },
            BindingRequirement::ResultSink { layout: output },
        ],
        CompiledProgramFacts {
            input_completion: InputCompletion::MustDrain,
            exchange_inputs: BTreeMap::from([(
                leaf,
                CompiledExchangeInput {
                    order: ExchangeInputOrder::Unordered,
                    wire_layout: input,
                    routing_layout: None,
                    role,
                    delivery,
                    routing: CompiledExchangeRouting::Unpartitioned,
                    receiver_node: RECEIVER,
                    edge: 1,
                    source_fragment: 1,
                    hash_partition_slots: Box::default(),
                },
            )]),
            ..Default::default()
        },
    );
    [sender, receiver]
}

fn delivered(programs: &[Arc<LocalProgram>; 2], slice: Duration) -> Vec<RecordBatch> {
    let [sender, receiver] = programs;
    let runtime = test_execution_runtime_with_slice(slice);
    let fixture = Fixture::with_runtime(runtime.clone());
    let bindings = register(&fixture, receiver, DESTINATION, &[SOURCE], &fixture.port);
    let transmitter = LoopbackTransmitter::new(fixture.transport.clone());
    let output = DeliveryBuffer::default();
    let state = Arc::new(Arc::unwrap_or_clone(fixture.state(DESTINATION)).with_test_query_memory());
    let sink = Box::new(RecordingSink::new(output.clone()));
    let running = prepare_compiled_program_with_sink_materializer(
        receiver.clone(),
        |_, authors| {
            authors.seal().expect("no summary outputs");
            Ok(MaterializedCompiledSink::single(sink))
        },
        bindings,
        ScanBindings::default(),
        CompiledWriterBindings::default(),
        Some((DESTINATION.high(), DESTINATION.low())),
        None,
        1,
        ScanOutputPolicy {
            max_rows: NonZeroU32::MIN,
            ..ENGINE_OUTPUT_POLICY
        },
        state,
        Arc::new(NoopTaskEventSink),
        None,
    )
    .expect("prepare exact position contribution receiver")
    .start();
    let sink = stream_sink(
        &fixture,
        sender,
        SOURCE,
        vec![destination(DESTINATION, SOURCE, 0, 1)],
        &transmitter,
    );
    try_run_with_scans(
        &fixture,
        sender,
        sink,
        ExchangeBindings::default(),
        ScanBindings::default(),
        SOURCE,
    )
    .expect("send original position contributions");
    running.join().expect("shards drain");
    assert!(running.stopped_fact().is_some());
    runtime.shutdown_driver_execution().unwrap();
    runtime.shutdown_sink_io().unwrap();
    let output = output.take();
    assert_eq!(output.eof, 1);
    output
        .chunks
        .iter()
        .map(|chunk| chunk.record_batch().clone())
        .collect()
}

#[test]
fn position_shard_drain_preserves_exact_delivered_batches_and_bitmap_ordinals() {
    let programs = programs();
    let short = delivered(&programs, Duration::ZERO);
    let long = delivered(&programs, Duration::from_secs(30));
    assert_eq!(short, long);
    assert_eq!(short.len(), 3);
    let mut positions = Vec::new();
    for batch in short {
        assert_eq!(batch.num_rows(), 1);
        let file = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        let spec = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0);
        let author = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let high = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0);
        let index = batch
            .column(6)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let count = batch
            .column(7)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let bitmap = batch
            .column(8)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0);
        assert_eq!(author, 0);
        let partition = batch
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(partition.fields().is_empty());
        let container = batch
            .column(5)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0);
        let bits = RoaringBitmap::deserialize_from(bitmap)
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>();
        positions.push((file.to_owned(), spec, high, container, index, count, bits));
    }
    // File iteration is unordered, but a file's windows drain contiguously
    // in their own order. Each tuple describes one complete singleton batch.
    let a0 = ("a".to_owned(), 1, 0, 1, 0, 2, vec![66_001, 66_003]);
    let a1 = ("a".to_owned(), 1, 1, 0, 1, 2, vec![3]);
    let b0 = ("b".to_owned(), 2, 0, 0, 0, 1, vec![9, 13]);
    assert!(
        positions == [a0.clone(), a1.clone(), b0.clone()] || positions == [b0, a0, a1],
        "{positions:?}"
    );
}
