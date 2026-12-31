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

//! Observe the private root visitor with unpublished call tables and exact node field order.

//! Raw field-purpose projection at its actual owner. These cases do not
//! claim complete relational admission or installed function/connector capability.
use super::*;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::*;
use novarocks_expression_types::BoundFunction;
use novarocks_scalar_types::{
    AggregateStateArgumentContract, AggregateStateFormatId, FunctionId, FunctionKind,
    FunctionOverloadId, OrderedComparisonAlgorithm, TypedFactSlice,
};
use std::collections::BTreeMap;
fn r(n: u32) -> RootOrdinal {
    RootOrdinal::new(n)
}
fn v(n: u32) -> ValueId {
    ValueId::new(n)
}
fn id() -> NodeId {
    NodeId::new(91)
}
fn ty() -> ValueType {
    ValueType::new(DataType::Boolean, false)
}
fn properties() -> PhysicalProperties {
    PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}
fn source(kind: NodeKind, inputs: usize, values: BTreeMap<ValueId, ValueDef>) -> Fragment {
    let fragment = FragmentId::new(19);
    Fragment::from(crate::plan::FragmentParts {
        id: fragment,
        root: id(),
        values,
        nodes: BTreeMap::from([(
            id(),
            PhysicalNode {
                id: id(),
                inputs: (0..inputs).map(|n| NodeId::new(n as u32)).collect(),
                required_inputs: vec![properties(); inputs].into(),
                output_properties: properties(),
                output: OutputPort {
                    node: id(),
                    columns: Box::default(),
                },
                kind,
                expressions: None,
            },
        )]),
        sink: FragmentSink::Noop,
        summaries: Box::default(),
        dop_domain: PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        stage_placement: StagePlacementPolicy::Singleton,
        input_completion: crate::FragmentInputCompletion::MayShortCircuit,
        runtime_filters: Box::default(),
        call_requests: FragmentCallRequests::unpublished_empty(fragment),
        calls: FrozenFragmentCalls::unpublished_empty(fragment),
    })
}
type Projection = (RootOrdinal, EvaluationDemand, RootScope);
fn projected(fragment: &Fragment) -> Result<Vec<Projection>, CompileControlError> {
    let mut actual = Vec::new();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &Control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    visit_node_roots(&fragment.nodes()[&id()], &mut work, |root, _work| {
        actual.push((root.root, root.demand, root.scope));
        Ok(())
    })?;
    work.finish()?;
    Ok(actual)
}
fn check(kind: NodeKind, inputs: usize, expected: &[(u32, EvaluationDemand, RootScope)]) {
    let source = source(kind, inputs, BTreeMap::new());
    assert_eq!(
        projected(&source).unwrap(),
        expected
            .iter()
            .map(|(root, demand, scope)| (r(*root), *demand, *scope))
            .collect::<Vec<_>>()
    );
}
fn key(root: u32) -> SortExpr {
    SortExpr {
        expr: r(root),
        direction: SortDirection::Descending,
        null_ordering: NullOrdering::Last,
    }
}
fn function(kind: FunctionKind) -> BoundFunction {
    BoundFunction::from_exact_signature(
        FunctionId::try_new("fixture/node-root/signature").unwrap(),
        FunctionOverloadId::try_new("fixture/node-root/overload").unwrap(),
        kind,
        TypedFactSlice::from_pure_boxed(Box::default()),
        ty(),
    )
}
fn aggregate() -> AggregateCall {
    AggregateCall {
        filter_root: None,
        id: AggregateCallId::new(0),
        binding: AggregateBinding {
            function: function(FunctionKind::Aggregate),
            phase: AggregatePhase::Single,
            logical_argument_count: 0,
            merge_state: Some(crate::AggregateMergeBinding {
                state_interpretation: None,
                state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                intermediate_type: ty(),
                state_format: AggregateStateFormatId::try_new("fixture/node-root/state").unwrap(),
            }),
        },
        arguments: Box::new([r(2), r(3)]),
        distinct: false,
        order_by: Box::new([key(4), key(5)]),
        output: v(0),
    }
}
#[test]
fn filter_and_project_fields_preserve_order_and_repeated_root_references() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        NodeKind::Filter {
            predicates: Box::new([r(9), r(9), r(2)]),
        },
        1,
        &[
            (9, TruthOnly, Port(0)),
            (9, TruthOnly, Port(0)),
            (2, TruthOnly, Port(0)),
        ],
    );
    check(
        NodeKind::Project {
            expressions: Box::new([(r(8), v(0)), (r(2), v(1))]),
        },
        1,
        &[(8, Value, Port(0)), (2, Value, Port(0))],
    );
}
#[test]
fn aggregate_and_grouped_topn_keep_group_argument_and_order_fields() {
    use EvaluationDemand::*;
    use RootScope::*;
    let expected = [
        (0, Value, Port(0)),
        (1, Value, Port(0)),
        (2, Value, Port(0)),
        (3, Value, Port(0)),
        (4, Value, Port(0)),
        (5, Value, Port(0)),
    ];
    check(
        NodeKind::Aggregate {
            group_by: Box::new([(r(0), v(0)), (r(1), v(1))]),
            calls: Box::new([aggregate()]),
            grouping: AggregateGrouping::Complete,
            empty_groups: Box::new([]),
        },
        1,
        &expected,
    );
    let mut top = vec![(7, Value, Port(0)), (8, Value, Port(0))];
    top.extend(expected);
    check(
        NodeKind::TopN {
            order_by: Box::new([key(7), key(8)]),
            limit: 2,
            offset: 1,
            phase: TopNPhase::Single,
            reduction: TopNReduction::GroupedStates {
                group_by: Box::new([(r(0), v(0)), (r(1), v(1))]),
                calls: Box::new([aggregate()]),
                comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
            },
        },
        1,
        &top,
    );
    check(
        NodeKind::TopN {
            order_by: Box::new([key(8)]),
            limit: 2,
            offset: 0,
            phase: TopNPhase::Single,
            reduction: TopNReduction::Rows,
        },
        1,
        &[(8, Value, Port(0))],
    );
}
fn hash(condition: HashJoinCondition<Box<[JoinKey]>, RootOrdinal>, kind: JoinKind) -> NodeKind {
    NodeKind::HashJoin {
        kind,
        condition,
        build_side: JoinSide::Right,
        distribution: JoinDistribution::BroadcastBuild,
        null_extended: Box::default(),
    }
}
#[test]
fn ordinary_hash_join_keys_keep_each_side_and_residual_truth_scope() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        hash(
            HashJoinCondition::Ordinary {
                keys: Box::new([
                    JoinKey {
                        left: r(9),
                        right: r(3),
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    },
                    JoinKey {
                        left: r(2),
                        right: r(8),
                        null_safe: true,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    },
                ]),
                residual: Some(r(5)),
            },
            JoinKind::Inner,
        ),
        2,
        &[
            (9, Value, Port(0)),
            (3, Value, Port(1)),
            (2, Value, Port(0)),
            (8, Value, Port(1)),
            (5, TruthOnly, AllPorts),
        ],
    );
    check(
        hash(
            HashJoinCondition::Ordinary {
                keys: Box::default(),
                residual: None,
            },
            JoinKind::Inner,
        ),
        2,
        &[],
    );
}
#[test]
fn membership_and_scope_use_values_but_eligibility_only_needs_truth() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        hash(
            HashJoinCondition::NullAwareEqual {
                member_relation: novarocks_scalar_types::KeyRelation::Equal,
                value_equal_keys: Box::new([JoinKey {
                    left: r(9),
                    right: r(2),
                    null_safe: false,
                    match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                }]),
                scope_keys: Box::new([JoinKey {
                    left: r(7),
                    right: r(3),
                    null_safe: true,
                    match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                }]),
                eligibility: Some(r(5)),
            },
            JoinKind::NullAwareLeftAnti,
        ),
        2,
        &[
            (9, Value, Port(0)),
            (2, Value, Port(1)),
            (7, Value, Port(0)),
            (3, Value, Port(1)),
            (5, TruthOnly, AllPorts),
        ],
    );
}
#[test]
fn nested_loop_members_read_separate_ports_and_eligibility_reads_both() {
    use EvaluationDemand::*;
    use RootScope::*;
    for kind in [JoinKind::LeftMark, JoinKind::NullAwareLeftAnti] {
        check(
            NodeKind::NestLoopJoin {
                member: Some(crate::NestLoopMember {
                    probe: r(7),
                    build: r(2),
                    member_relation: novarocks_scalar_types::KeyRelation::Identical,
                }),
                kind,
                distribution: NestLoopJoinDistribution::Singleton,
                predicate: Some(r(3)),
                null_extended: Box::default(),
            },
            2,
            &[
                (7, Value, Port(0)),
                (2, Value, Port(1)),
                (3, TruthOnly, AllPorts),
            ],
        );
    }
    for kind in [JoinKind::Inner, JoinKind::LeftOuter, JoinKind::LeftMark] {
        check(
            NodeKind::NestLoopJoin {
                member: None,
                kind,
                distribution: NestLoopJoinDistribution::Singleton,
                predicate: Some(r(3)),
                null_extended: Box::default(),
            },
            2,
            &[(3, TruthOnly, AllPorts)],
        );
    }
    check(
        NodeKind::NestLoopJoin {
            member: None,
            kind: JoinKind::LeftMark,
            distribution: NestLoopJoinDistribution::Singleton,
            predicate: None,
            null_extended: Box::default(),
        },
        2,
        &[],
    );
}
#[test]
fn sort_order_and_both_partition_modes_keep_original_port_and_field_order() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        NodeKind::Sort {
            order_by: Box::new([key(9), key(3)]),
            mode: SortMode::Global,
        },
        1,
        &[(9, Value, Port(0)), (3, Value, Port(0))],
    );
    for mode in [
        SortMode::Analytic {
            known_prefix: 0,
            partition_by: Box::new([key(2), key(7)]),
        },
        SortMode::PartitionTopN {
            partition_by: Box::new([key(2), key(7)]),
            limit: 5,
            kind: PartitionTopNType::Rank,
        },
    ] {
        check(
            NodeKind::Sort {
                order_by: Box::new([key(9), key(3)]),
                mode,
            },
            1,
            &[
                (9, Value, Port(0)),
                (3, Value, Port(0)),
                (2, Value, Port(0)),
                (7, Value, Port(0)),
            ],
        );
    }
}
#[test]
fn window_frame_roots_follow_each_calls_arguments_and_internal_order() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        NodeKind::Window(WindowSpec {
            partition_by: Box::new([key(9)]),
            order_by: Box::new([key(3)]),
            calls: Box::new([
                WindowCallSpec {
                    binding: function(FunctionKind::Window),
                    distinct: false,
                    arguments: Box::default(),
                    order_by: Box::default(),
                    frame: Some(WindowFrame {
                        units: WindowFrameUnits::Groups,
                        start: WindowBound::CurrentRow,
                        end: WindowBound::Following(WindowFrameOffset::Count(r(11))),
                        exclusion: WindowFrameExclusion::Ties,
                    }),
                    ignore_nulls: false,
                    aggregate_binding: None,
                    output: v(0),
                },
                WindowCallSpec {
                    binding: function(FunctionKind::Window),
                    distinct: false,
                    arguments: Box::new([r(2), r(7)]),
                    order_by: Box::new([key(5), key(8)]),
                    frame: Some(WindowFrame {
                        units: WindowFrameUnits::Range,
                        start: WindowBound::Preceding(WindowFrameOffset::Range {
                            boundary: r(13),
                            comparison_key: r(10),
                        }),
                        end: WindowBound::Following(WindowFrameOffset::Range {
                            boundary: r(12),
                            comparison_key: r(4),
                        }),
                        exclusion: WindowFrameExclusion::NoOthers,
                    }),
                    ignore_nulls: false,
                    aggregate_binding: None,
                    output: v(1),
                },
            ]),
        }),
        1,
        &[
            (9, Value, Port(0)),
            (3, Value, Port(0)),
            (11, Value, Port(0)),
            (2, Value, Port(0)),
            (7, Value, Port(0)),
            (5, Value, Port(0)),
            (8, Value, Port(0)),
            (13, Value, Port(0)),
            (10, Value, Port(0)),
            (12, Value, Port(0)),
            (4, Value, Port(0)),
        ],
    );
}
#[test]
fn window_frame_root_walk_preserves_each_control_refusal() {
    use crate::testkit::call_requests::{
        CAUSES, Control as WalkControl, PHASE, ordered_window_fragment,
    };
    let fragment = ordered_window_fragment();
    let node = &fragment.nodes()[&fragment.root()];
    let run = |control: &WalkControl| {
        let mut work = CompileCheckpoints::try_new(control, PHASE)?;
        let mut roots = Vec::new();
        visit_node_roots(node, &mut work, |requirement, work| {
            roots.push(requirement.root);
            work.flush()
        })?;
        work.finish()?;
        Ok::<_, CompileControlError>(roots)
    };
    let success = WalkControl::default();
    assert_eq!(run(&success).unwrap(), [r(0), r(1), r(2), r(3)]);
    let trace = success.trace.lock().unwrap().clone();
    for cause in CAUSES {
        for at in 1..=trace.len() {
            let control = WalkControl {
                stop: Some((at, cause.clone())),
                ..WalkControl::default()
            };
            assert_eq!(run(&control), Err(cause.clone()));
            assert_eq!(*control.trace.lock().unwrap(), trace[..at]);
        }
    }
}
#[test]
fn values_keep_actual_row_and_cell_order_including_empty_outer_rows() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        NodeKind::Values {
            rows: Box::new([
                Box::default(),
                Box::new([r(9), r(3)]),
                Box::default(),
                Box::new([r(2)]),
            ]),
        },
        0,
        &[
            (9, Value, AllPorts),
            (3, Value, AllPorts),
            (2, Value, AllPorts),
        ],
    );
}
#[test]
fn series_start_stop_and_optional_step_keep_order_without_input_ports() {
    use EvaluationDemand::*;
    use RootScope::*;
    for step in [None, Some(r(7))] {
        let mut expected = vec![(9, Value, AllPorts), (3, Value, AllPorts)];
        if step.is_some() {
            expected.push((7, Value, AllPorts));
        }
        check(
            NodeKind::GenerateSeries {
                start: r(9),
                stop: r(3),
                step,
            },
            0,
            &expected,
        );
    }
}
#[test]
fn table_function_arguments_keep_zero_port_and_one_port_scopes() {
    use EvaluationDemand::*;
    use RootScope::*;
    for inputs in [0, 1] {
        let function = BoundTableFunction::from_exact_signature(
            FunctionId::try_new("fixture/node-root/table").unwrap(),
            FunctionOverloadId::try_new("fixture/node-root/table/zero").unwrap(),
            TypedFactSlice::from_pure_boxed(Box::default()),
            TypedFactSlice::from_pure_boxed(Box::default()),
        );
        let scope = if inputs == 0 { AllPorts } else { Port(0) };
        check(
            NodeKind::TableFunction {
                function,
                arguments: Box::new([r(9), r(3)]),
                outputs: Box::default(),
                left_outer: false,
            },
            inputs,
            &[(9, Value, scope), (3, Value, scope)],
        );
    }
}

#[test]
fn change_events_keep_optional_predicates_and_assignment_holes_in_actual_order() {
    use EvaluationDemand::*;
    use RootScope::*;
    check(
        NodeKind::ChangeEventExpand {
            effect_output: v(9),
            events: Box::new([
                ChangeEventSpec {
                    predicate: None,
                    effect: ConnectorRowMutationEffect::Insert,
                    assignments: Box::new([
                        ChangeAssignment::exact(v(0), None),
                        ChangeAssignment::exact(v(1), Some(r(9))),
                    ]),
                },
                ChangeEventSpec {
                    predicate: Some(r(3)),
                    effect: ConnectorRowMutationEffect::Delete,
                    assignments: Box::new([
                        ChangeAssignment::exact(v(2), Some(r(7))),
                        ChangeAssignment::exact(v(3), None),
                    ]),
                },
            ]),
        },
        1,
        &[
            (9, Value, Port(0)),
            (3, TruthOnly, Port(0)),
            (7, Value, Port(0)),
        ],
    );
}
fn scan_relation() -> (Relation, ConnectorColumnReference) {
    let selected_catalog_name = CatalogName::parse("node-roots").unwrap();
    let binding = ConnectorReadBinding::new(
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([3; 32])),
        ConnectorName::parse("iceberg").unwrap(),
    );
    let payload = |category, byte| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.connector_name().clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            vec![byte].into(),
        )
    };
    let column = ConnectorColumnReference {
        column_payload: payload(ConnectorCodecCategory::ReadColumn, 33),
    };
    let relation = Relation::Data(DataRelation {
        read: ConnectorReadReference {
            binding: binding.clone(),
            input_version: ExactInputVersion::try_new(vec![9]).unwrap(),
            relation: ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::Table,
                payload(ConnectorCodecCategory::ReadTable, 1),
                payload(ConnectorCodecCategory::ReadView, 2),
            ),
        },
        selection_digest: [8; 32],
        schema: Box::new([RelationField {
            column: column.clone(),
            ty: ty(),
        }]),
        provided_properties: properties(),
    });
    (relation, column)
}
fn scan() -> Fragment {
    let (relation, column) = scan_relation();
    source(
        NodeKind::Scan {
            occurrence: ConnectorReadOccurrenceId::new(1),
            relation: Box::new(relation),
            connector_outputs: Box::new([(column, v(0))]),
            residuals: Box::new([r(9)]),
        },
        0,
        BTreeMap::new(),
    )
}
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
#[test]
fn actual_scan_unit_checks_residual_occurrence_and_ordinal() {
    use novarocks_expression_types::{BoundExprSetBuilder, ExprKind, ExprPort};
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut parts = scan().into_parts();
    let node = parts.nodes.get_mut(&id()).unwrap();
    let NodeKind::Scan {
        connector_outputs,
        residuals,
        ..
    } = &mut node.kind
    else {
        unreachable!()
    };
    *residuals = Box::new([r(0)]);
    parts.values.insert(
        v(0),
        ValueDef {
            id: v(0),
            ty: ty(),
            origin: ValueOrigin::ConnectorField {
                scan_node: id(),
                field: connector_outputs[0].0.clone(),
            },
        },
    );
    node.output.columns = Box::new([v(0)]);
    let mut builder = BoundExprSetBuilder::new();
    let definition = builder.add(None, ty(), ExprKind::input(v(0))).unwrap();
    assert_eq!(
        builder
            .root(definition, EvaluationDemand::TruthOnly, RootScope::Port(0))
            .unwrap(),
        r(0)
    );
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = builder
        .seal(
            vec![ExprPort {
                values: Box::new([(v(0), ty())]),
            }],
            &mut work,
        )
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    node.expressions = Some(std::sync::Arc::new(unit));
    let fragment = Fragment::from(parts);
    crate::validation::validate_fragment_definition(&fragment).unwrap();
    // Raw field extraction preserves repeated references. Actual node/unit
    // admission separately refuses two fields reusing one ordinal.
    let mut duplicate = fragment.clone().into_parts();
    let NodeKind::Scan { residuals, .. } = &mut duplicate.nodes.get_mut(&id()).unwrap().kind else {
        unreachable!()
    };
    *residuals = Box::new([r(0), r(0)]);
    let error =
        crate::validation::validate_fragment_definition(&Fragment::from(duplicate)).unwrap_err();
    assert!(error.errors().iter().any(|error| error.category()
        == ValidationErrorCategory::StructuralInvariant
        && error.message()
            == "two node fields share one root ordinal; preserve each ordered occurrence"));
    let mut parts = fragment.into_parts();
    let NodeKind::Scan { residuals, .. } = &mut parts.nodes.get_mut(&id()).unwrap().kind else {
        unreachable!()
    };
    *residuals = Box::new([r(99)]);
    let error =
        crate::validation::validate_fragment_definition(&Fragment::from(parts)).unwrap_err();
    assert!(error.errors().iter().any(|error| error.category()
        == ValidationErrorCategory::StructuralInvariant
        && error.message() == "node references an absent unit root"));
}
