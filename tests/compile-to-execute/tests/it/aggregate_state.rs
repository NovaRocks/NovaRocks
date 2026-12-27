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

//! Run SQL's two SUM kernels across a deliberately permuted gather.
//! The fixture transports Arrow IPC in memory and owns no worker or RPC session.

use std::{io::Cursor, num::NonZeroUsize, sync::Arc, time::Duration};

use crate::compiler_results::{compile_options, validate_package};
use arrow::{
    array::{ArrayRef, Decimal128Array, Int64Array},
    datatypes::{DataType, Field},
    ipc::{reader::StreamReader, writer::StreamWriter},
    record_batch::RecordBatch,
};
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_execution::exec::chunk::{Chunk, ChunkSchema};
use novarocks_expression::{
    CompiledExpressionInstance, EvaluationInput, testkit::PassThroughCallHost,
};
use novarocks_functions::{
    AggregateKernelPhase, AggregateStateColumn, EvaluatedArgument, KernelEvaluationControl,
    KernelFailure, ScalarInvocationActivation, ScalarInvocationScope, SelectedAggregateMergeInput,
    SelectedAggregateUpdateInput, Selection, UnaccountedAggregateStateAllocator,
};
use novarocks_local_program::{
    LocalProgram, ProgramCallSite, ProgramNode, ProgramNodeKind, ProgramStateTemplate,
    StaticSinkProgram,
};
use novarocks_physical_plan::{AggregatePhase, NodeKind};
use novarocks_plan_codec::{
    physical_package_v2::{
        decode_fragment_package, encode_fragment_package, testkit::decode_limits,
    },
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_proto::physical_package_v2::{FragmentPackage, physical_node::Kind};
use novarocks_sql_testkit::packages::source_packages_with_declared_read_fields;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;
use prost::Message;

#[test]
fn reduce_agg_codec_preserves_callback_identity_and_rejects_wrong_stage_roots() {
    let fields = [Field::new("x", DataType::Int64, false)];
    let source = sql_source_with_declared_fields_in(
        crate::fixtures::product_functions(),
        "SELECT reduce_agg(x,BIGINT '0',(s,v)->s+v*v,(a,b)->a+b) FROM fixture.source",
        &fields,
    );
    let control = novarocks_functions::binding_test_control();
    let model = FragmentDecodeResourceModel::try_new(control).unwrap();
    let mut lengths = Vec::new();
    for package in source_packages_with_declared_read_fields(&source, &fields).values() {
        let wire = encode_fragment_package(package, control).unwrap();
        if wire.aggregate_bindings.is_empty() {
            continue;
        }
        let program = compile(wire.clone());
        let ProgramNodeKind::Aggregate { functions, .. } = aggregate(&program).kind() else {
            unreachable!()
        };
        let values = functions[0].inputs.len();
        lengths.push(values);
        assert_eq!(functions[0].callbacks.len(), 2);
        for change in 0..6 {
            let mut bad = wire.clone();
            let call = bad
                .fragment
                .as_mut()
                .unwrap()
                .nodes
                .iter_mut()
                .find_map(|n| match &mut n.kind {
                    Some(Kind::Aggregate(node)) => Some(&mut node.calls[0]),
                    _ => None,
                })
                .unwrap();
            let args = &mut call.argument_roots;
            match change {
                0 => args.swap(values, values + 1),
                1 | 2 => {
                    args.remove(values + change - 1);
                }
                3 => args[values + 1] = args[0],
                4 => bad.aggregate_bindings[0].state_format.push_str("-foreign"),
                _ => {
                    let id = bad.aggregate_bindings[0].function_binding_id.unwrap();
                    bad.function_bindings
                        .iter_mut()
                        .find(|f| f.id == id)
                        .unwrap()
                        .overload_id
                        .push_str("-foreign");
                }
            }
            let bytes = bad.encode_to_vec();
            if let Ok(decoded) = decode_fragment_package(&bytes, &model, &decode_limits(), control)
            {
                assert!(
                    novarocks_local_compiler::compile_fragment(
                        validate_package(Arc::new(decoded)),
                        &installed_builtin_owner_catalogue(),
                        compile_options(),
                        control
                    )
                    .is_err(),
                    "accepted mutation {change} with {values} inputs"
                );
            }
        }
    }
    lengths.sort();
    assert_eq!(lengths, [1, 2]);
}

struct Control;

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("SUM state transfer never waits")
    }
}

/// Reorder the physical exchange on both ends and the receiving input port.
/// Keep each expression bound to its original ValueId and leave both SUM
/// calls, their arguments and their result columns in SQL order.
fn reverse_gather(sender: &mut FragmentPackage, receiver: &mut FragmentPackage) {
    let [send] = sender.cuts.as_mut().unwrap().outbound.as_mut_slice() else {
        panic!("expected one stream output");
    };
    let [receive] = receiver.cuts.as_mut().unwrap().inbound.as_mut_slice() else {
        panic!("expected one stream input");
    };
    assert_eq!(send.edge_id, receive.edge_id);
    assert_eq!(send.destination_node_id, receive.destination_node_id);
    assert_eq!(send.projection.len(), 2);
    assert_eq!(send.destination_imports.len(), 2);
    assert_eq!(receive.imports.len(), 2);
    send.projection.swap(0, 1);
    send.destination_imports.swap(0, 1);
    receive.imports.swap(0, 1);

    let nodes = &mut receiver.fragment.as_mut().unwrap().nodes;
    let exchange = nodes
        .iter_mut()
        .find(|node| Some(node.id) == receive.destination_node_id)
        .unwrap();
    let Kind::ExchangeSource(source) = exchange.kind.as_mut().unwrap() else {
        panic!("expected the gather receiver");
    };
    assert_eq!(source.edge_id, receive.edge_id);
    source.imports.swap(0, 1);
    exchange.output.as_mut().unwrap().value_ids.swap(0, 1);
    let exchange_id = exchange.id;
    let merge = nodes
        .iter_mut()
        .find(|node| matches!(node.kind, Some(Kind::Aggregate(_))))
        .unwrap();
    assert_eq!(merge.input_node_ids, [exchange_id]);
    merge.expressions.as_mut().unwrap().ports[0]
        .values
        .swap(0, 1);
}

fn compile(package: FragmentPackage) -> LocalProgram {
    let control = novarocks_functions::binding_test_control();
    let model = FragmentDecodeResourceModel::try_new(control).unwrap();
    let bytes = package.encode_to_vec();
    let decoded = decode_fragment_package(&bytes, &model, &decode_limits(), control).unwrap();
    // The encoder assigns package-local type IDs in visitation order. A
    // manually permuted input has the same cuts after canonical encoding.
    let canonical = encode_fragment_package(&decoded, control)
        .unwrap()
        .encode_to_vec();
    let round_trip =
        decode_fragment_package(&canonical, &model, &decode_limits(), control).unwrap();
    assert_eq!(round_trip.cuts(), decoded.cuts());
    assert_eq!(
        encode_fragment_package(&round_trip, control)
            .unwrap()
            .encode_to_vec(),
        canonical
    );
    novarocks_local_compiler::compile_fragment(
        validate_package(Arc::new(round_trip)),
        &installed_builtin_owner_catalogue(),
        compile_options(),
        control,
    )
    .unwrap()
}

fn aggregate(program: &LocalProgram) -> &ProgramNode {
    let mut nodes = program
        .graph()
        .nodes()
        .iter()
        .filter(|node| matches!(node.kind(), ProgramNodeKind::Aggregate { .. }));
    let node = nodes.next().unwrap();
    assert!(nodes.next().is_none());
    node
}

/// Feed the actual compiled argument expressions into their installed kernels.
/// Each batch contributes one row to the same scalar group.
fn run_sums(program: &LocalProgram, batches: &[RecordBatch], phase: AggregateKernelPhase) -> Chunk {
    let node = aggregate(program);
    let ProgramNodeKind::Aggregate {
        functions,
        group_by,
        ..
    } = node.kind()
    else {
        unreachable!();
    };
    assert!(group_by.is_empty());
    assert_eq!(functions.len(), 2);
    let mut outputs = Vec::new();
    for (call, function) in functions.iter().enumerate() {
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) =
            program.state_template(ProgramCallSite::Aggregate {
                node: node.local_id(),
                call: u32::try_from(call).unwrap(),
            })
        else {
            panic!("missing SUM kernel");
        };
        assert_eq!(kernel.contract().phase(), phase);
        let [site] = function.inputs.as_slice() else {
            panic!("one argument per SUM");
        };
        let unit = program.unit(site.unit).unwrap();
        let root = unit.root(site.root).unwrap();
        let ordinal = unit.input(root.use_id).unwrap().ordinal as usize;
        assert_eq!(
            ordinal,
            if phase == AggregateKernelPhase::Final {
                1 - call
            } else {
                call
            }
        );
        let mut expression =
            CompiledExpressionInstance::try_new(unit.clone(), site.root, &Control).unwrap();
        let mut states = AggregateStateColumn::try_new(
            kernel.clone(),
            Arc::new(UnaccountedAggregateStateAllocator),
            NonZeroUsize::MIN,
        )
        .unwrap();
        states.push(&Control).unwrap();
        for batch in batches {
            assert_eq!(batch.num_rows(), 1);
            let selected = Selection::all(1);
            let result = expression
                .evaluate(
                    EvaluationInput::Batch {
                        batch,
                        source: None,
                    },
                    ScalarInvocationScope::new(selected, selected),
                    ScalarInvocationActivation::Activated,
                    &Control,
                    &mut PassThroughCallHost,
                )
                .unwrap();
            assert!(result.errors().is_empty());
            let argument = EvaluatedArgument::Column(result.values());
            match phase {
                AggregateKernelPhase::Partial => {
                    let args = [argument];
                    let input = SelectedAggregateUpdateInput::try_new(
                        kernel.contract(),
                        selected,
                        &args,
                        &[],
                        &Control,
                    )
                    .unwrap();
                    states
                        .prepare_update_batch(&[0], input, &Control)
                        .unwrap()
                        .run(&Control)
                        .unwrap();
                }
                AggregateKernelPhase::Final => {
                    let input = SelectedAggregateMergeInput::try_new(
                        kernel.contract(),
                        selected,
                        argument,
                        &Control,
                    )
                    .unwrap();
                    states
                        .prepare_merge_batch(&[0], input, &Control)
                        .unwrap()
                        .run(&Control)
                        .unwrap();
                }
                _ => unreachable!(),
            }
        }
        outputs.push(states.emit(&[0], 1, &Control).unwrap());
    }
    Chunk::try_new_with_columns(
        ChunkSchema::from_compiled_layout(node.output_layout()).unwrap(),
        outputs,
    )
    .unwrap()
}

#[test]
fn same_typed_sum_states_cross_the_gather_in_reverse_order() {
    let fields = [
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ];
    let source = sql_source_with_declared_fields_in(
        crate::fixtures::product_functions(),
        "SELECT sum(a), sum(b) FROM fixture.source",
        &fields,
    );
    let plan = source.plan();
    let packages = source_packages_with_declared_read_fields(&source, &fields);
    let phase_fragment = |phase| {
        plan.fragments()
            .values()
            .find(|fragment| {
                fragment.nodes().values().any(|node| {
                    let NodeKind::Aggregate { calls, .. } = &node.kind else {
                        return false;
                    };
                    calls.len() == 2 && calls.iter().all(|call| call.binding.phase == phase)
                })
            })
            .unwrap()
    };
    let partial = phase_fragment(AggregatePhase::Partial);
    let final_fragment = phase_fragment(AggregatePhase::Final);
    assert_ne!(partial.id(), final_fragment.id());
    let control = novarocks_functions::binding_test_control();
    let mut send = encode_fragment_package(&packages[&partial.id()], control).unwrap();
    let mut receive = encode_fragment_package(&packages[&final_fragment.id()], control).unwrap();
    reverse_gather(&mut send, &mut receive);
    let sender = compile(send);
    let receiver = compile(receive);

    let update = aggregate(&sender);
    assert_eq!(sender.graph().root(), update.local_id());
    let ProgramNodeKind::Aggregate { input, .. } = update.kind() else {
        unreachable!()
    };
    let input_layout = sender.graph().nodes()[input.index()].output_layout();
    let Some(StaticSinkProgram::DataStream { branch }) = sender.graph().sink() else {
        panic!("expected the partial stream");
    };
    let slots = update.output_layout().slots();
    assert_eq!(branch.output_columns(), &[slots[1], slots[0]]);
    let ProgramNodeKind::Aggregate { input, .. } = aggregate(&receiver).kind() else {
        unreachable!()
    };
    let inlet = &receiver.exchange_inputs()[input];
    assert_eq!(inlet.source_fragment, partial.id().get());
    assert_eq!(
        inlet.receiver_node,
        u32::try_from(branch.dest_node_id()).unwrap()
    );
    let local = receiver.graph().nodes()[input.index()].output_layout();
    assert_eq!(inlet.wire_layout.slots(), local.slots());
    let schema = inlet.wire_layout.schema();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).data_type(), schema.field(1).data_type());

    let rows = [[1_i64, 10], [2, 20]];
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, schema).unwrap();
    for row in rows {
        let columns = row
            .into_iter()
            .map(|n| Arc::new(Int64Array::from(vec![n])) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(input_layout.schema().clone(), columns).unwrap();
        let states = run_sums(&sender, &[batch], AggregateKernelPhase::Partial);
        let projected = branch
            .output_columns()
            .iter()
            .map(|slot| states.column_by_slot_id(*slot).unwrap())
            .collect();
        writer
            .write(&RecordBatch::try_new(schema.clone(), projected).unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    let batches = StreamReader::try_new(Cursor::new(bytes), None)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(batches.len(), rows.len());
    for (batch, [a, b]) in batches.iter().zip(rows) {
        for (column, expected) in batch.columns().iter().zip([b, a]) {
            let state = column.as_any().downcast_ref::<Decimal128Array>().unwrap();
            assert_eq!(
                state.iter().collect::<Vec<_>>(),
                [Some(i128::from(expected))]
            );
        }
    }
    // The wire fields have no local labels. Bind positions to the receiver's
    // actual output layout before evaluating the compiled Final expressions.
    let received = batches
        .into_iter()
        .map(|batch| {
            RecordBatch::try_new(local.schema().clone(), batch.columns().to_vec()).unwrap()
        })
        .collect::<Vec<_>>();
    let result = run_sums(&receiver, &received, AggregateKernelPhase::Final);
    assert_eq!(result.columns().len(), 2);
    for (column, expected) in result.columns().iter().zip([3, 30]) {
        let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(expected)]);
    }
}
