// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use arrow_schema::DataType;
use novarocks_functions::{FunctionKind, PureEngineFunctionCatalog};
use novarocks_local_compiler::FragmentCompileError;
use novarocks_local_compiler::testkit::table_function::*;
use novarocks_local_program::{
    LocalProgram, ProgramCallSite, ProgramChannelLayoutRole, ProgramChannelSite, ProgramNodeId,
    ProgramNodeKind, ProgramStateTemplate, TableFunctionOutputSlot,
};
use std::sync::Arc;

fn unnest_catalog() -> PureEngineFunctionCatalog {
    crate::catalogue::FUNCTIONS.relational(&[("unnest", FunctionKind::Table)])
}

fn compile(shape: &Shape) -> (LocalProgram, Fixture) {
    let catalog = unnest_catalog();
    let fixture = fixture(shape, &catalog);
    let program = try_compile(Arc::clone(&fixture.package), &catalog)
        .unwrap_or_else(|error| panic!("table function fragment compiles: {error}"));
    (program, fixture)
}

/// The argument Project and the TableFunction of a compiled fixture.
struct Lowered<'a> {
    project: ProgramNodeId,
    table: ProgramNodeId,
    project_kind: &'a ProgramNodeKind,
    table_kind: &'a ProgramNodeKind,
}
fn lowered(program: &LocalProgram) -> Lowered<'_> {
    let nodes = program.graph().nodes();
    let table = program.graph().root();
    let ProgramNodeKind::TableFunction { input, .. } = nodes[table.index()].kind() else {
        panic!("the table function is the root");
    };
    Lowered {
        project: *input,
        table,
        project_kind: nodes[input.index()].kind(),
        table_kind: nodes[table.index()].kind(),
    }
}

/// The slot a Project output root reads, when that root is a plain slot read.
fn root_slot(
    program: &LocalProgram,
    node: ProgramNodeId,
    expression: u32,
) -> Option<novarocks_local_program::SlotId> {
    let ProgramNodeKind::Project { input, exprs, .. } =
        program.graph().nodes()[node.index()].kind()
    else {
        return None;
    };
    let reference = exprs.get(expression as usize)?;
    let unit = program.unit(reference.unit)?;
    let root = unit.root(reference.root)?;
    if !matches!(
        unit.definitions().node(root.definition)?.kind(),
        novarocks_expression::StaticExprKind::Input
    ) {
        return None;
    }
    let binding = unit.input(root.use_id)?;
    program.graph().nodes()[input.index()]
        .output_layout()
        .slots()
        .get(binding.ordinal as usize)
        .copied()
}

#[test]
fn table_function_lowers_to_an_argument_project_and_a_local_table_function() {
    let (program, _) = compile(&Shape::inner(vec![Out::Key, Out::Result(0)]));
    let nodes = program.graph().nodes();
    assert_eq!(nodes.len(), 3);
    let lowered = lowered(&program);
    assert_eq!(lowered.project, ProgramNodeId::new(1));
    assert_eq!(lowered.table, ProgramNodeId::new(2));
    let ProgramNodeKind::Project {
        input,
        is_subordinate,
        exprs,
        ..
    } = lowered.project_kind
    else {
        panic!("argument Project");
    };
    assert_eq!(*input, ProgramNodeId::new(0));
    assert!(*is_subordinate);
    assert_eq!(exprs.len(), 2, "one pass-through read and one argument");
    let project_slots = nodes[1].output_layout().slots().to_vec();
    let values_slots = nodes[0].output_layout().slots().to_vec();
    let ProgramNodeKind::TableFunction {
        input,
        function_name,
        param_slots,
        outer_slots,
        fn_result_slots,
        fn_result_required,
        is_left_join,
        param_types,
        ret_types,
        output_slot_sources,
    } = lowered.table_kind
    else {
        panic!("local TableFunction");
    };
    assert_eq!(*input, lowered.project);
    assert_eq!(function_name.as_ref(), "builtin.table/unnest/v1");
    assert_eq!(param_slots, &project_slots[1..]);
    assert_eq!(outer_slots, &project_slots[..1]);
    assert_eq!(fn_result_slots.len(), 1);
    assert!(*fn_result_required);
    assert!(!*is_left_join);
    assert_eq!(param_types, &[list_type().data_type().clone()]);
    assert_eq!(ret_types, &[DataType::Int64]);
    assert_eq!(
        output_slot_sources,
        &[
            TableFunctionOutputSlot::Outer {
                slot: project_slots[0]
            },
            TableFunctionOutputSlot::Result { index: 0 },
        ]
    );
    // The pass-through read is a compiler-authored slot read of the outer
    // key; the argument root moved onto the Project reads the outer list.
    assert_eq!(
        root_slot(&program, lowered.project, 0),
        Some(values_slots[0])
    );
    assert_eq!(
        root_slot(&program, lowered.project, 1),
        Some(values_slots[1])
    );
    // Only the argument Project references scalar roots; the relation owns its expansion.
    assert!(program.units().iter().all(|unit| unit.calls().is_empty()));
    // The prepared call is the table function's own expansion.
    let Some(ProgramStateTemplate::TableExpansion { node, kernel }) =
        program.state_template(ProgramCallSite::Table {
            node: lowered.table,
        })
    else {
        panic!("prepared table expansion");
    };
    assert_eq!(node, lowered.table);
    assert_eq!(kernel.contract().argument_types().len(), 1);
    assert_eq!(kernel.contract().result_types(), &[int64(true)]);
    let channels = program.channels();
    assert_eq!(
        channels.channel_type(ProgramChannelSite::TableResult {
            node: lowered.table,
            result: 0
        }),
        Some(&int64(true))
    );
    assert_eq!(
        channels.channel_type(ProgramChannelSite::Layout {
            node: lowered.table,
            role: ProgramChannelLayoutRole::NodeOutput,
            ordinal: 0
        }),
        Some(&int64(false))
    );
    // The published result labels are the root's.
    let fields = nodes[2].output_layout().schema();
    assert_eq!(fields.field(0).name(), "c0");
    assert_eq!(fields.field(1).name(), "c1");
}

#[test]
fn left_outer_table_function_publishes_nullable_results_over_exact_relation_channels() {
    let shape = Shape {
        left_outer: true,
        ..Shape::inner(vec![Out::Result(0), Out::Key])
    };
    let (program, fixture) = compile(&shape);
    let lowered = lowered(&program);
    let ProgramNodeKind::TableFunction {
        is_left_join,
        output_slot_sources,
        outer_slots,
        ..
    } = lowered.table_kind
    else {
        panic!("local TableFunction");
    };
    assert!(*is_left_join);
    assert_eq!(
        output_slot_sources,
        &[
            TableFunctionOutputSlot::Result { index: 0 },
            TableFunctionOutputSlot::Outer {
                slot: outer_slots[0]
            },
        ]
    );
    let channels = program.channels();
    let output = |ordinal| {
        channels
            .channel_type(ProgramChannelSite::Layout {
                node: lowered.table,
                role: ProgramChannelLayoutRole::NodeOutput,
                ordinal,
            })
            .cloned()
    };
    assert_eq!(output(0), Some(int64(true)), "a NULL-extended result");
    assert_eq!(
        output(1),
        Some(int64(false)),
        "the outer key keeps its type"
    );
    assert_eq!(
        channels.channel_type(ProgramChannelSite::TableResult {
            node: lowered.table,
            result: 0
        }),
        Some(&int64(true))
    );
    let layout = program.graph().nodes()[lowered.table.index()].output_layout();
    assert!(layout.schema().field(0).is_nullable());
    assert_eq!(fixture.output.len(), 2);
}

#[test]
fn zipped_arguments_share_one_pass_through_read_and_map_reordered_results() {
    let shape = Shape {
        lists: 2,
        ..Shape::inner(vec![Out::Key, Out::Result(1), Out::Key, Out::Result(0)])
    };
    let (program, _) = compile(&shape);
    let lowered = lowered(&program);
    let ProgramNodeKind::Project { exprs, .. } = lowered.project_kind else {
        panic!("argument Project");
    };
    assert_eq!(
        exprs.len(),
        3,
        "one shared pass-through read and two arguments"
    );
    let ProgramNodeKind::TableFunction {
        param_slots,
        outer_slots,
        fn_result_slots,
        output_slot_sources,
        ..
    } = lowered.table_kind
    else {
        panic!("local TableFunction");
    };
    assert_eq!(param_slots.len(), 2);
    assert_eq!(outer_slots.len(), 1);
    assert_eq!(fn_result_slots.len(), 2, "every produced relation column");
    assert_eq!(
        output_slot_sources,
        &[
            TableFunctionOutputSlot::Outer {
                slot: outer_slots[0]
            },
            TableFunctionOutputSlot::Result { index: 1 },
            TableFunctionOutputSlot::Outer {
                slot: outer_slots[0]
            },
            TableFunctionOutputSlot::Result { index: 0 },
        ]
    );
    let layout = program.graph().nodes()[lowered.table.index()].output_layout();
    let mut slots = layout.slots().to_vec();
    slots.sort();
    slots.dedup();
    assert_eq!(
        slots.len(),
        4,
        "each published occurrence is its own channel"
    );
    let channels = program.channels();
    for result in 0..2 {
        assert_eq!(
            channels.channel_type(ProgramChannelSite::TableResult {
                node: lowered.table,
                result
            }),
            Some(&int64(true))
        );
    }
}

#[test]
fn standalone_table_function_without_an_outer_input_is_refused_by_name() {
    let shape = Shape {
        standalone: true,
        ..Shape::inner(vec![Out::Result(0)])
    };
    let fixture = fixture(&shape, &unnest_catalog());
    let error = try_compile(fixture.package, &unnest_catalog()).unwrap_err();
    assert!(
        matches!(
            error,
            FragmentCompileError::Unsupported {
                node: Some(TABLE),
                feature: "standalone table function without an outer input",
            }
        ),
        "{error}"
    );
}

#[test]
fn row_unnest_compiles_one_argument_and_two_fields_without_ordinality() {
    let catalog = unnest_catalog();
    let shape = Shape::inner(vec![Out::Result(1), Out::Result(0)]);
    let fixture = row_fixture(&shape, &catalog);
    let program = try_compile(fixture.package, &catalog).unwrap();
    let ProgramNodeKind::TableFunction {
        param_slots,
        fn_result_slots,
        ret_types,
        output_slot_sources,
        ..
    } = lowered(&program).table_kind
    else {
        panic!("table function")
    };
    assert_eq!(param_slots.len(), 1);
    assert_eq!(fn_result_slots.len(), 2);
    assert_eq!(ret_types, &[DataType::Int64, DataType::Int64]);
    assert_eq!(
        output_slot_sources,
        &[
            TableFunctionOutputSlot::Result { index: 1 },
            TableFunctionOutputSlot::Result { index: 0 }
        ]
    );
}
