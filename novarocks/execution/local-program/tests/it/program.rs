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

use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_local_program::testkit::{
    OriginalControl, causes,
    program::{profile, values},
};
use novarocks_local_program::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
};
use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::Arc,
};

mod stream;

fn read_units(layout: &StaticLayout) -> Vec<Arc<novarocks_expression::CompiledExprSet>> {
    novarocks_local_program::testkit::program::read_units(
        layout,
        &crate::fixtures::actual_rng_catalogue(),
        novarocks_expression::EvaluationEnvironment {
            constants: &novarocks_constant_types::ConstantPools::empty(),
            parameters: &novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        },
    )
}
#[test]
fn grouped_topn_shape_requires_a_complete_rank_permutation_even_at_zero_limit() {
    // The graph owner rejects an invalid rank mapping before an executor
    // can index group keys. This local input needs no external resource;
    // LocalProgram owns the small affected-node regression. Installed
    // call/type/root correspondence is covered by the compiler fixture.
    let make = |rank_group_ordinals| {
        let (values, layout) = values();
        let units = read_units(&layout);
        LocalProgramGraph::try_new(
            vec![
                ProgramNode::new_local(
                    ProgramNodeId::new(0),
                    vec![],
                    ProgramNodeKind::Values { values },
                    layout.clone(),
                ),
                ProgramNode::new_local(
                    ProgramNodeId::new(1),
                    vec![],
                    ProgramNodeKind::GroupedTopN {
                        input: ProgramNodeId::new(0),
                        group_by: vec![crate::fixtures::root(0, 0)],
                        order_by: vec![SortExpression {
                            expr: crate::fixtures::root(0, 0),
                            asc: true,
                            nulls_first: false,
                        }],
                        rank_group_ordinals,
                        limit: 0,
                        comparator:
                            novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
                        functions: vec![],
                    },
                    layout.clone(),
                ),
            ],
            ProgramNodeId::new(1),
            &units,
            profile(&layout),
            BindingRequirements::try_new(Vec::new()).unwrap(),
        )
    };
    assert!(make(vec![0]).is_ok());
    for permutation in [vec![], vec![1], vec![0, 0]] {
        assert!(matches!(
            make(permutation),
            Err(LocalProgramError::InvalidNodeShape)
        ));
    }
}

#[test]
fn table_finish_checks_scalar_constants_in_every_grouped_unpivot_mapping() {
    let make_program = |last_constant: UnpivotConstant| {
        let (values, layout) = values();
        let units = vec![crate::fixtures::constant_unit(
            &[crate::fixtures::integer(7)],
            &[(0, EvaluationDemand::Value)],
        )];
        let unpivot = WriterGroupedUnpivotPlan {
            grouping_input_slot_id: SlotId::new(1),
            grouping_output_slot_id: SlotId::new(2),
            passthrough_output_slot_id: SlotId::new(3),
            value_output_slot_id: SlotId::new(4),
            literal_output_slot_ids: vec![SlotId::new(5)],
            mappings: vec![
                WriterGroupedUnpivotMapping {
                    grouping_key: 0,
                    input_value_slot_id: SlotId::new(1),
                    constants: vec![UnpivotConstant::Int32List(vec![2])],
                },
                WriterGroupedUnpivotMapping {
                    grouping_key: 1,
                    input_value_slot_id: SlotId::new(1),
                    constants: vec![UnpivotConstant::Scalar {
                        expr_id: crate::fixtures::root(0, 0),
                        nullable: false,
                    }],
                },
                WriterGroupedUnpivotMapping {
                    grouping_key: 2,
                    input_value_slot_id: SlotId::new(1),
                    constants: vec![last_constant],
                },
            ],
            max_output_rows: 16,
            max_output_bytes: 1024,
        };
        LocalProgramGraph::try_new(
            vec![
                ProgramNode::new_local(
                    ProgramNodeId::new(0),
                    vec![],
                    ProgramNodeKind::Values { values },
                    layout.clone(),
                ),
                ProgramNode::new_local(
                    ProgramNodeId::new(1),
                    vec![],
                    ProgramNodeKind::TableFinish {
                        count_mode: novarocks_result_types::FinishCountMode::WriterReported,
                        input_roles: novarocks_result_types::FinishInputs {
                            writer_results: 0,
                            summaries: Default::default(),
                        },
                        summary_layouts: novarocks_result_types::PerKind::empty(),
                        inputs: vec![ProgramNodeId::new(0)],
                        expected_targets: vec![WriteTargetOrdinal::try_new(0).unwrap()],
                        writer_multiplex_layout: layout.clone(),
                        root_result_layout: layout.clone(),
                        final_aggregates: WriterFinalAggregatePlan {
                            prepared: None, // Explicit legacy fixture; no runtime preparation source.
                            calls: vec![],
                            unpivot: Some(unpivot),
                        },
                    },
                    layout.clone(),
                ),
            ],
            ProgramNodeId::new(1),
            &units,
            profile(&layout),
            BindingRequirements::try_new(vec![BindingRequirement::TableFinish {
                node: ProgramNodeId::new(1),
                layout,
            }])
            .unwrap(),
        )
    };
    assert!(
        make_program(UnpivotConstant::Scalar {
            expr_id: crate::fixtures::root(0, 0),
            nullable: false,
        })
        .is_ok()
    );
    assert!(make_program(UnpivotConstant::Utf8Map(vec![])).is_ok());
    for index in [1, usize::MAX] {
        assert!(matches!(
            make_program(UnpivotConstant::Scalar {
                expr_id: crate::fixtures::root(0, (index) as u32),
                nullable: false,
            }),
            Err(LocalProgramError::InvalidExpression)
        ));
    }
}

#[test]
fn partition_only_sort_requires_a_valid_partition_expression() {
    let make_program = |partition_exprs: Vec<SortExpression>, topn: bool| {
        let (values, layout) = values();
        let units = read_units(&layout);
        LocalProgramGraph::try_new(
            vec![
                ProgramNode::new_local(
                    ProgramNodeId::new(0),
                    vec![],
                    ProgramNodeKind::Values { values },
                    layout.clone(),
                ),
                ProgramNode::new_local(
                    ProgramNodeId::new(1),
                    vec![],
                    ProgramNodeKind::Sort {
                        input: ProgramNodeId::new(0),
                        order_by: vec![],
                        mode: if topn {
                            LocalSortMode::PartitionTopN {
                                partition_by: partition_exprs,
                                limit: NonZeroUsize::new(2).unwrap(),
                                rank: PartitionRank::RowNumber,
                            }
                        } else {
                            LocalSortMode::Partitioned {
                                partition_by: partition_exprs,
                            }
                        },
                    },
                    layout.clone(),
                ),
            ],
            ProgramNodeId::new(1),
            &units,
            profile(&layout),
            BindingRequirements::try_new(vec![BindingRequirement::ResultSink { layout }]).unwrap(),
        )
    };
    let partition = |index| SortExpression {
        expr: crate::fixtures::root(0, (index) as u32),
        asc: true,
        nulls_first: true,
    };
    for topn in [false, true] {
        assert!(make_program(vec![partition(0)], topn).is_ok());
        assert!(matches!(
            make_program(vec![], topn),
            Err(LocalProgramError::InvalidNodeShape)
        ));
        assert!(matches!(
            make_program(vec![partition(1)], topn),
            Err(LocalProgramError::InvalidExpression)
        ));
    }
}

#[test]
fn a_project_above_an_instance_limit_has_no_direct_root_bound() {
    let (values, layout) = values();
    let instance_limit = ProgramNodeId::new(1);
    let project = ProgramNodeId::new(2);
    let graph = LocalProgramGraph::try_new(
        vec![
            ProgramNode::new_local(
                ProgramNodeId::new(0),
                vec![],
                ProgramNodeKind::Values { values },
                layout.clone(),
            ),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::Limit {
                    input: ProgramNodeId::new(0),
                    limit: Some(15),
                    offset: 0,
                    scope: LimitScope::PerInstance,
                },
                layout.clone(),
            ),
            ProgramNode::new_local(
                ProgramNodeId::new(2),
                vec![],
                ProgramNodeKind::Project {
                    input: instance_limit,
                    is_subordinate: false,
                    validate_final_result_input: false,
                    exprs: vec![crate::fixtures::root(0, 0)],
                    expr_slot_ids: vec![SlotId::new(1)],
                    expr_slot_schemas: None,
                    output_indices: None,
                },
                layout.clone(),
            ),
        ],
        project,
        &read_units(&layout),
        profile(&layout),
        BindingRequirements::try_new(vec![]).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        graph.nodes()[graph.root().index()].kind(),
        ProgramNodeKind::Project { input, .. } if *input == instance_limit
    ));
    assert!(matches!(
        graph.nodes()[instance_limit.index()].kind(),
        ProgramNodeKind::Limit {
            scope: LimitScope::PerInstance,
            limit: Some(15),
            ..
        }
    ));
}

#[test]
fn rejects_cycle_before_any_runtime_binding() {
    let (values, layout) = values();
    let exprs = Vec::new();
    let nodes = vec![
        ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values { values },
            layout.clone(),
        ),
        ProgramNode::new_local(
            ProgramNodeId::new(1),
            vec![],
            ProgramNodeKind::Limit {
                input: ProgramNodeId::new(1),
                limit: Some(1),
                offset: 0,
                scope: novarocks_local_program::LimitScope::WholeInput,
            },
            layout.clone(),
        ),
    ];
    assert!(matches!(
        LocalProgramGraph::try_new(
            nodes,
            ProgramNodeId::new(1),
            &exprs,
            profile(&layout),
            BindingRequirements::try_new(vec![]).unwrap(),
        ),
        Err(LocalProgramError::InvalidChild)
    ));
}

#[test]
fn validates_profile_layout_identity() {
    let (values, layout) = values();
    let program = LocalProgramGraph::try_new(
        vec![ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values { values },
            layout.clone(),
        )],
        ProgramNodeId::new(0),
        &Vec::new(),
        CompileProfile::new(
            NonZeroUsize::new(1).unwrap(),
            None,
            LayoutIdentity::from_sha256([9; 32]),
            KernelAbiVersion::CURRENT,
        ),
        BindingRequirements::try_new(vec![]).unwrap(),
    );
    assert!(matches!(program, Err(LocalProgramError::LayoutMismatch)));
}

#[test]
fn ordinary_inputs_reject_a_second_consumer_at_the_offending_port() {
    let (values, layout) = values();
    let leaf = ProgramNode::new_local(
        ProgramNodeId::new(0),
        vec![],
        ProgramNodeKind::Values { values },
        layout.clone(),
    );
    let union = |index, inputs| {
        ProgramNode::new_local(
            ProgramNodeId::new(index),
            vec![],
            ProgramNodeKind::UnionAll { inputs },
            layout.clone(),
        )
    };
    let input = ProgramNodeId::new(0);
    let repeated = union(1, vec![input, input]);
    let parent = |index| {
        ProgramNode::new_local(
            ProgramNodeId::new(index),
            vec![],
            ProgramNodeKind::Limit {
                input,
                limit: Some(1),
                offset: 0,
                scope: novarocks_local_program::LimitScope::WholeInput,
            },
            layout.clone(),
        )
    };
    for nodes in [
        vec![leaf.clone(), repeated],
        vec![
            leaf,
            parent(1),
            parent(2),
            union(3, vec![ProgramNodeId::new(1), ProgramNodeId::new(2)]),
        ],
    ] {
        let root = ProgramNodeId::new(nodes.len() - 1);
        let program = LocalProgramGraph::try_new(
            nodes,
            root,
            &[],
            profile(&layout),
            BindingRequirements::try_new(vec![]).unwrap(),
        );
        assert_eq!(program.unwrap_err(), LocalProgramError::InvalidChild);
    }
}

#[test]
fn local_identity_matches_actual_dense_position_independently_of_sparse_source() {
    for id in [0usize, 1, usize::MAX] {
        let (values, layout) = values();
        let result = LocalProgramGraph::try_new(
            vec![ProgramNode::new_local(
                ProgramNodeId::new(id),
                vec![DiagnosticSourceNodeId::new(u32::MAX)],
                ProgramNodeKind::Values { values },
                layout.clone(),
            )],
            ProgramNodeId::new(0),
            &Vec::new(),
            profile(&layout),
            BindingRequirements::try_new(vec![]).unwrap(),
        );
        if id == 0 {
            let graph = result.unwrap();
            assert_eq!(graph.nodes()[0].local_id(), ProgramNodeId::new(0));
            assert_eq!(
                graph.nodes()[0].physical_sources(),
                &[DiagnosticSourceNodeId::new(u32::MAX)]
            );
        } else {
            assert_eq!(result.unwrap_err(), LocalProgramError::InvalidNodeShape);
        }
    }
}

#[test]
fn rejects_unreachable_nodes_and_unbound_exchange_source() {
    let (values, layout) = values();
    let empty_expressions = || Vec::new();
    let unreachable = LocalProgramGraph::try_new(
        vec![
            ProgramNode::new_local(
                ProgramNodeId::new(0),
                vec![],
                ProgramNodeKind::Values { values },
                layout.clone(),
            ),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::ExchangeSource {
                    runtime_filters: vec![].into(),
                    hash_partition_exprs: vec![],
                },
                layout.clone(),
            ),
        ],
        ProgramNodeId::new(0),
        &empty_expressions(),
        profile(&layout),
        BindingRequirements::try_new(vec![]).unwrap(),
    );
    assert!(matches!(
        unreachable,
        Err(LocalProgramError::UnreachableNode)
    ));

    let unbound = LocalProgramGraph::try_new(
        vec![ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::ExchangeSource {
                runtime_filters: vec![].into(),
                hash_partition_exprs: vec![],
            },
            layout.clone(),
        )],
        ProgramNodeId::new(0),
        &empty_expressions(),
        profile(&layout),
        BindingRequirements::try_new(vec![]).unwrap(),
    );
    assert!(matches!(
        unbound,
        Err(LocalProgramError::InvalidRequirement)
    ));
}

#[test]
fn linear_pipeline_steps_do_not_consume_recursive_depth() {
    let build = |recursive_steps| {
        let (values, layout) = values();
        let mut nodes = vec![ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values { values },
            layout.clone(),
        )];
        for _ in 0..recursive_steps {
            let ordinal = nodes.len();
            nodes.push(ProgramNode::new_local(
                ProgramNodeId::new(ordinal),
                vec![],
                ProgramNodeKind::Limit {
                    input: ProgramNodeId::new(ordinal - 1),
                    limit: Some(1),
                    offset: 0,
                    scope: novarocks_local_program::LimitScope::WholeInput,
                },
                layout.clone(),
            ));
        }
        for _ in 0..2 * MAX_RECURSIVE_PIPELINE_BUILD_DEPTH {
            let ordinal = nodes.len();
            nodes.push(ProgramNode::new_local(
                ProgramNodeId::new(ordinal),
                vec![],
                ProgramNodeKind::Project {
                    input: ProgramNodeId::new(ordinal - 1),
                    is_subordinate: false,
                    validate_final_result_input: false,
                    exprs: vec![crate::fixtures::root(0, 0)],
                    expr_slot_ids: vec![SlotId::new(1)],
                    expr_slot_schemas: None,
                    output_indices: None,
                },
                layout.clone(),
            ));
        }
        let root = ProgramNodeId::new(nodes.len() - 1);
        LocalProgramGraph::try_new(
            nodes,
            root,
            &read_units(&layout),
            profile(&layout),
            BindingRequirements::try_new(vec![]).unwrap(),
        )
    };

    assert!(build(MAX_RECURSIVE_PIPELINE_BUILD_DEPTH - 1).is_ok());
    assert!(matches!(
        build(MAX_RECURSIVE_PIPELINE_BUILD_DEPTH),
        Err(LocalProgramError::TooDeep)
    ));
}

#[test]
fn static_sink_rejects_missing_branch_binding() {
    let (values, layout) = values();
    let sink = StaticSinkProgram::try_data_stream(
        novarocks_local_program::StaticStreamBranch::try_new(
            7,
            novarocks_execution_types::DataStreamPartitionType::Random,
            vec![],
            vec![SlotId::new(1)],
            novarocks_local_program::StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role: novarocks_local_program::ProgramOutputRole::Relational,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                routing: novarocks_local_program::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap(),
        &[],
    )
    .unwrap();
    let result = LocalProgramGraph::try_new_with_sink(
        vec![ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values { values },
            layout.clone(),
        )],
        ProgramNodeId::new(0),
        &Vec::new(),
        profile(&layout),
        BindingRequirements::try_new(vec![]).unwrap(),
        Some(sink),
    );
    assert!(matches!(result, Err(LocalProgramError::InvalidSink)));
}

#[test]
fn local_program_rejects_the_pre_policy_kernel_abi() {
    let (_, layout) = values();
    let units = Vec::new();
    let requirements = BindingRequirements::try_new(vec![]).unwrap();
    let old = CompileProfile::new(
        NonZeroUsize::new(1).unwrap(),
        None,
        layout.identity().unwrap(),
        KernelAbiVersion::new(NonZeroU32::new(1).unwrap()),
    );
    assert!(matches!(
        LocalProgramGraph::try_new(
            vec![],
            ProgramNodeId::new(0),
            &units.clone(),
            old,
            requirements.clone()
        ),
        Err(LocalProgramError::UnsupportedKernelAbi)
    ));
    assert!(matches!(
        LocalProgramGraph::try_new(
            vec![],
            ProgramNodeId::new(0),
            &units,
            profile(&layout),
            requirements
        ),
        Err(LocalProgramError::Empty)
    ));
    assert_eq!(KernelAbiVersion::CURRENT.get(), 2);
}

struct GraphFixture {
    graph: LocalProgramGraph,
    units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
}
impl std::ops::Deref for GraphFixture {
    type Target = LocalProgramGraph;
    fn deref(&self) -> &Self::Target {
        &self.graph
    }
}
fn exchange_fixture(edges: usize, children: bool) -> GraphFixture {
    let (_, layout) = values();
    let units = read_units(&layout);
    let mut nodes = Vec::new();
    let mut requirements = Vec::new();
    // Ordinary inputs consume distinct nodes. Expression ports may reuse a root.
    let sources = if children { edges } else { 1 };
    for index in 0..sources {
        let node = ProgramNodeId::new(index);
        nodes.push(ProgramNode::new_local(
            node,
            vec![],
            ProgramNodeKind::ExchangeSource {
                runtime_filters: vec![].into(),
                hash_partition_exprs: if children {
                    vec![]
                } else {
                    vec![crate::fixtures::root(0, 0); edges]
                },
            },
            layout.clone(),
        ));
        requirements.push(BindingRequirement::ExchangeInput {
            order: ExchangeInputOrder::Unordered,
            role: ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            node,
            layout: layout.clone(),
        });
    }
    if children {
        nodes.push(ProgramNode::new_local(
            ProgramNodeId::new(sources),
            vec![],
            ProgramNodeKind::UnionAll {
                inputs: (0..sources).map(ProgramNodeId::new).collect(),
            },
            layout.clone(),
        ));
    }
    let root = ProgramNodeId::new(nodes.len() - 1);
    let profile = profile(&layout);
    requirements.push(BindingRequirement::ResultSink { layout });
    let graph = LocalProgramGraph::try_new_with_sink(
        nodes,
        root,
        &units,
        profile,
        BindingRequirements::try_new(requirements).unwrap(),
        Some(StaticSinkProgram::Result),
    )
    .unwrap();
    GraphFixture { graph, units }
}
fn compile_fixture(
    source: &GraphFixture,
    control: &dyn PureCompileControl,
) -> Result<LocalProgramGraph, ProgramCompileError> {
    LocalProgramGraph::try_new_with_sink_for_compile(
        source.nodes().to_vec(),
        source.root(),
        &source.units,
        source.profile(),
        source.requirements().clone(),
        source.sink().cloned(),
        control,
    )
}

#[test]
fn compile_program_preserves_real_child_and_expression_edges_and_owned_backing() {
    for children in [false, true] {
        let source = exchange_fixture(320, children);
        let control = OriginalControl::default();
        let actual = compile_fixture(&source, &control).unwrap();
        assert_eq!(actual.root(), source.root());
        assert_eq!(actual.nodes().len(), source.nodes().len());
        assert_eq!(actual.profile(), source.profile());
        assert_eq!(source.units.len(), 1);
        assert!(Arc::ptr_eq(&source.units[0], &source.units[0].clone()));
        assert_eq!(
            actual.nodes()[actual.root().index()]
                .output_layout()
                .identity()
                .unwrap(),
            source.profile().layout()
        );
        if children {
            let ProgramNodeKind::UnionAll { inputs } = actual.nodes()[actual.root().index()].kind()
            else {
                panic!("expected exact union graph");
            };
            assert_eq!(inputs.len(), 320);
            for (ordinal, input) in inputs.iter().enumerate() {
                assert_eq!(input.index(), ordinal);
            }
        } else {
            let ProgramNodeKind::ExchangeSource {
                hash_partition_exprs,
                ..
            } = actual.nodes()[0].kind()
            else {
                panic!("expected exact exchange graph");
            };
            assert_eq!(
                hash_partition_exprs,
                &vec![crate::fixtures::root(0, 0); 320]
            );
        }
        let trace = control.trace.lock().unwrap();
        assert!(trace.iter().any(|(_, units)| *units == 256));
        assert!(
            trace
                .iter()
                .all(|(phase, units)| *phase == CompilePhase::LowerProgram && *units <= 256)
        );
    }
}

#[test]
fn compile_program_original_control_refuses_entry_quantum_delegate_and_final_tail() {
    for children in [false, true] {
        let source = exchange_fixture(320, children);
        let baseline = OriginalControl::default();
        compile_fixture(&source, &baseline).unwrap();
        let trace = baseline.trace.lock().unwrap().clone();
        let quantum = trace.iter().position(|(_, units)| *units == 256).unwrap();
        let delegate = trace
            .iter()
            .enumerate()
            .skip(quantum + 1)
            .find(|(_, (_, units))| *units == 0)
            .unwrap()
            .0;
        for cause in causes() {
            for at in [0, quantum, delegate, trace.len() - 1] {
                let control = OriginalControl {
                    trace: Default::default(),
                    stop: Some((at, cause.clone())),
                };
                assert!(
                    matches!(compile_fixture(&source, &control), Err(ProgramCompileError::Control(actual)) if actual == cause)
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn compile_program_empty_error_observes_tail_and_keeps_typed_cause() {
    use std::error::Error;
    let source = exchange_fixture(0, false);
    let baseline = OriginalControl::default();
    let run = |control: &dyn PureCompileControl| {
        LocalProgramGraph::try_new_for_compile(
            vec![],
            ProgramNodeId::new(0),
            &source.units,
            source.profile(),
            BindingRequirements::try_new(vec![]).unwrap(),
            control,
        )
    };
    assert!(matches!(
        run(&baseline),
        Err(ProgramCompileError::Program(LocalProgramError::Empty))
    ));
    let trace = baseline.trace.lock().unwrap().clone();
    assert_eq!(
        trace,
        vec![
            (CompilePhase::LowerProgram, 0),
            (CompilePhase::LowerProgram, 2)
        ]
    );
    for cause in causes() {
        let control = OriginalControl {
            trace: Default::default(),
            stop: Some((1, cause.clone())),
        };
        let error = run(&control).unwrap_err();
        assert_eq!(error, ProgramCompileError::Control(cause.clone()));
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<CompileControlError>(),
            Some(&cause)
        );
        assert_eq!(*control.trace.lock().unwrap(), trace);
    }
}

#[test]
fn compile_program_preserves_shape_layout_requirement_and_reference_error_order() {
    let source = exchange_fixture(0, false);
    let layout = source.nodes()[0].output_layout().clone();
    for (kind, expected) in [
        (
            ProgramNodeKind::Filter {
                input: ProgramNodeId::new(1),
                predicates: vec![crate::fixtures::root(0, 999)].into_boxed_slice(),
            },
            LocalProgramError::InvalidChild,
        ),
        (
            ProgramNodeKind::Filter {
                input: ProgramNodeId::new(0),
                predicates: vec![crate::fixtures::root(0, 999)].into_boxed_slice(),
            },
            LocalProgramError::InvalidExpression,
        ),
        (
            ProgramNodeKind::Project {
                input: ProgramNodeId::new(0),
                is_subordinate: false,
                validate_final_result_input: false,
                exprs: vec![crate::fixtures::root(0, 0)],
                expr_slot_ids: vec![],
                expr_slot_schemas: None,
                output_indices: None,
            },
            LocalProgramError::InvalidNodeShape,
        ),
    ] {
        let nodes = vec![
            source.nodes()[0].clone(),
            ProgramNode::new_local(ProgramNodeId::new(1), vec![], kind, layout.clone()),
        ];
        assert!(
            matches!(LocalProgramGraph::try_new(nodes.clone(), ProgramNodeId::new(1), &source.units, source.profile(), source.requirements().clone()), Err(actual) if actual == expected)
        );
        let control = OriginalControl::default();
        assert!(
            matches!(LocalProgramGraph::try_new_for_compile(nodes, ProgramNodeId::new(1), &source.units, source.profile(), source.requirements().clone(), &control), Err(ProgramCompileError::Program(actual)) if actual == expected)
        );
    }
    let bad_profile = CompileProfile::new(
        NonZeroUsize::new(1).unwrap(),
        None,
        LayoutIdentity::from_sha256([9; 32]),
        KernelAbiVersion::CURRENT,
    );
    assert!(matches!(
        LocalProgramGraph::try_new_for_compile(
            source.nodes().to_vec(),
            source.root(),
            &source.units,
            bad_profile,
            BindingRequirements::try_new(vec![]).unwrap(),
            &OriginalControl::default()
        ),
        Err(ProgramCompileError::Program(
            LocalProgramError::LayoutMismatch
        ))
    ));
    assert!(matches!(
        LocalProgramGraph::try_new_for_compile(
            source.nodes().to_vec(),
            source.root(),
            &source.units,
            source.profile(),
            BindingRequirements::try_new(vec![]).unwrap(),
            &OriginalControl::default()
        ),
        Err(ProgramCompileError::Program(
            LocalProgramError::InvalidRequirement
        ))
    ));
}

#[test]
fn compile_program_stream_sink_uses_same_control_and_exact_projected_layout() {
    let source = exchange_fixture(0, false);
    let layout = source.nodes()[0].output_layout().clone();
    let sink = StaticSinkProgram::try_data_stream(
        novarocks_local_program::StaticStreamBranch::try_new(
            9,
            novarocks_execution_types::DataStreamPartitionType::Random,
            vec![],
            vec![SlotId::new(1)],
            novarocks_local_program::StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role: novarocks_local_program::ProgramOutputRole::Relational,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                routing: novarocks_local_program::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap(),
        &source.units,
    )
    .unwrap();
    let requirements = BindingRequirements::try_new(vec![
        BindingRequirement::ExchangeInput {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            node: ProgramNodeId::new(0),
            layout: layout.clone(),
        },
        BindingRequirement::ExchangeOutput {
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            branch: 0,
            layout,
        },
    ])
    .unwrap();
    let control = OriginalControl::default();
    let actual = LocalProgramGraph::try_new_with_sink_for_compile(
        source.nodes().to_vec(),
        source.root(),
        &source.units,
        source.profile(),
        requirements.clone(),
        Some(sink.clone()),
        &control,
    )
    .unwrap();
    assert_eq!(
        actual.sink().unwrap().branches()[0].output_columns(),
        &[SlotId::new(1)]
    );
    LocalProgramGraph::try_new_with_sink(
        source.nodes().to_vec(),
        source.root(),
        &source.units,
        source.profile(),
        requirements,
        Some(sink.clone()),
    )
    .unwrap();
    let run = |control: &dyn PureCompileControl| {
        LocalProgramGraph::try_new_with_sink_for_compile(
            source.nodes().to_vec(),
            source.root(),
            &source.units,
            source.profile(),
            BindingRequirements::try_new(vec![BindingRequirement::ExchangeInput {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role: novarocks_local_program::ProgramOutputRole::Relational,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                node: ProgramNodeId::new(0),
                layout: source.nodes()[0].output_layout().clone(),
            }])
            .unwrap(),
            Some(sink.clone()),
            control,
        )
    };
    let ordinary = OriginalControl::default();
    assert!(matches!(
        run(&ordinary),
        Err(ProgramCompileError::Program(LocalProgramError::InvalidSink))
    ));
    let trace = ordinary.trace.lock().unwrap().clone();
    for cause in causes() {
        let control = OriginalControl {
            trace: Default::default(),
            stop: Some((trace.len() - 1, cause.clone())),
        };
        assert!(
            matches!(run(&control), Err(ProgramCompileError::Control(actual)) if actual == cause)
        );
        assert_eq!(*control.trace.lock().unwrap(), trace);
    }
}
