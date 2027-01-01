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

use crate::column_value_type::ColumnValueType;
mod insert_io;
mod keyed;

#[test]
fn structural_wait_cycle_keeps_its_nominal_source_through_dml_lowering() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let cause = crate::compiler::StructuralWaitCycle::new(
        "structural wait cycle requires decoupled retained output (B4)".into(),
    );
    let expected = cause.failure_fact();
    let error = super::final_lowering_error(
        crate::planner::distributed::build::ContractLoweringError::UnsupportedWaitCycle(
            cause.clone(),
        ),
    );
    let crate::compiler::SqlCompileError::CompilationSource(source) = error else {
        panic!("DML must preserve the authored capability source");
    };
    assert_eq!(
        source.downcast_ref::<crate::compiler::StructuralWaitCycle>(),
        Some(&cause)
    );
    assert_eq!(source.failure_fact(), expected);
    assert_eq!(expected.class(), FailureClass::Unsupported);
}

use super::{
    DmlChangeStreamRoute, DmlChangeStreamStatisticsTarget, DmlStatisticsSnapshot,
    DmlWritePlanInput, dml_change_stream_optimizer_settings, evidence_to_base_statistics,
    plan_change_stream_writer_statistics,
};
use crate::compiler::SessionOptimizerSettings;
use crate::optimizer::statistics::Confidence;
use crate::optimizer::stats_input::StatsSource;
use novarocks_connector_types::{
    StatisticsDataVersion, StatisticsEvidence, StatisticsEvidenceRevision, StatisticsMetric,
    StatisticsMetricObservation, StatisticsMetricSource, StatisticsMetricState,
    StatisticsMetricValue, StatisticsNumericNature, StatisticsRowCoverage,
};

fn merge_clauses(update: Option<usize>, delete: bool, insert: bool) -> Vec<super::DmlMergeClause> {
    use novarocks_connector_types::ConnectorRowMutationEffect as Effect;
    let mut clauses = vec![];
    if let Some(value) = update {
        clauses.push(super::DmlMergeClause {
            effect: Effect::Replace,
            values: vec![(0, value)],
        });
    }
    if delete {
        clauses.push(super::DmlMergeClause {
            effect: Effect::Delete,
            values: vec![],
        });
    }
    if insert {
        clauses.push(super::DmlMergeClause {
            effect: Effect::Insert,
            values: vec![(0, 6)],
        });
    }
    clauses
}
fn mor_test_layout() -> super::DmlMatchLayout {
    super::DmlMatchLayout {
        file: 0,
        position: 1,
        row_id: Some(2),
        file_metadata: None,
        action: Some(3),
        columns: vec![super::DmlMatchColumn {
            before: 4,
            update: Some(5),
            insert: Some(6),
        }],
    }
}

fn mor_match_producer() -> crate::optimizer::OptimizedOperatorNode {
    use crate::optimizer::operator::{Operator, ValuesOp};
    use arrow::datatypes::DataType;
    let output_columns = [
        ("__nr_file", DataType::Utf8),
        ("__nr_pos", DataType::Int64),
        ("__nr_row_id", DataType::Int64),
        ("__nr_merge_action", DataType::Int64),
        ("id", DataType::Int64),
        ("__nr_new_id", DataType::Int64),
        ("__nr_ins_id", DataType::Int64),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, (name, data_type))| crate::analysis::OutputColumn {
        column_id: crate::column_id::ColumnId(index as u32 + 1),
        name: name.into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, true),
        is_internal: true,
    })
    .collect::<Vec<_>>();
    crate::optimizer::OptimizedOperatorNode {
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: output_columns.clone(),
        }),
        children: vec![],
        stats: Default::default(),
        explain_stats: Default::default(),
        output_columns,
        execution_props: crate::optimizer::optimized_tree::PlanExecutionProps {
            scalar_arena: Some(std::sync::Arc::new(
                crate::optimizer::scalar::ScalarArena::new(),
            )),
            ..Default::default()
        },
    }
}

#[test]
fn plain_delete_emits_exactly_one_event_per_selected_row() {
    use crate::optimizer::operator::{Operator, ValuesOp};
    use arrow::datatypes::{DataType, Fields};
    use novarocks_connector_types::ConnectorRowMutationEffect;
    let mut producer = mor_match_producer();
    producer.output_columns = [
        ("file_slot", DataType::Utf8, false),
        ("position_slot", DataType::Int64, false),
        ("historical_spec_slot", DataType::Int32, false),
        (
            "historical_partition_slot",
            DataType::Struct(Fields::empty()),
            true,
        ),
    ]
    .into_iter()
    .enumerate()
    .map(
        |(index, (name, ty, nullable))| crate::analysis::OutputColumn {
            column_id: crate::column_id::ColumnId(index as u32 + 1),
            name: name.to_owned(),
            value_type: novarocks_scalar_types::FunctionValueType::new(ty, nullable),
            is_internal: true,
        },
    )
    .collect();
    producer.op = Operator::PhysicalValues(ValuesOp {
        rows: vec![],
        columns: producer.output_columns.clone(),
    });
    let expanded = super::build_delete_change_event_expand(
        producer.clone(),
        [0, 1, 2, 3],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let Operator::PhysicalChangeEventExpand(expand) = expanded.op else {
        panic!("expected change events")
    };
    assert_eq!(expand.events.len(), 1);
    let event = &expand.events[0];
    assert_eq!(event.effect, ConnectorRowMutationEffect::Delete);
    assert!(event.predicate.is_none());
    assert_eq!(event.assignments.len(), 4);
    assert_eq!(expanded.output_columns[2].name, "_spec_id");
    assert!(!expanded.output_columns[2].value_type.nullable());
    assert_eq!(expanded.output_columns[3].name, "_partition");
    assert!(expanded.output_columns[3].value_type.nullable());
    assert!(
        super::build_delete_change_event_expand(
            producer,
            [0, 2, 1, 3],
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .is_err()
    );
}

#[test]
fn mor_update_and_merge_carry_old_file_slots_only_on_deletion() {
    use crate::optimizer::operator::Operator;
    use arrow::datatypes::{DataType, Fields};
    use novarocks_connector_types::ConnectorRowMutationEffect;
    let mut producer = mor_match_producer();
    let first = producer.output_columns.len();
    for (index, ty) in [DataType::Int32, DataType::Struct(Fields::empty())]
        .into_iter()
        .enumerate()
    {
        let column = crate::analysis::OutputColumn {
            column_id: crate::column_id::ColumnId((first + index + 1) as u32),
            name: format!("old_file_slot_{index}"),
            value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
            is_internal: true,
        };
        producer.output_columns.push(column.clone());
        let Operator::PhysicalValues(values) = &mut producer.op else {
            unreachable!()
        };
        values.columns.push(column);
    }
    let control = crate::compiler::SqlCompileControl::unbounded();
    let targets = [column("id")];
    let file_metadata = Some([first, first + 1]);
    let update = super::build_update_change_event_expand(
        producer.clone(),
        &targets,
        &control,
        super::DmlMatchLayout {
            file_metadata,
            ..mor_test_layout()
        },
    )
    .unwrap();
    let (merge, _) = super::build_merge_change_event_expand(
        producer,
        &targets,
        merge_clauses(Some(5), true, true),
        None,
        &control,
        super::DmlMatchLayout {
            file_metadata,
            ..mor_test_layout()
        },
        sql_catalog![Value],
    )
    .unwrap();
    for expanded in [update, merge] {
        let Operator::PhysicalChangeEventExpand(expand) = expanded.op else {
            panic!("expected change events")
        };
        let outputs = &expanded.output_columns;
        let specs = &outputs[outputs.len() - 3];
        let partition = &outputs[outputs.len() - 2];
        assert_eq!(
            (specs.name.as_str(), partition.name.as_str()),
            ("_spec_id", "_partition")
        );
        for event in expand.events {
            let retained = event
                .assignments
                .iter()
                .filter(|assignment| {
                    [specs.column_id, partition.column_id].contains(&assignment.output_column_id)
                })
                .count();
            assert_eq!(
                retained,
                if event.effect == ConnectorRowMutationEffect::Insert {
                    0
                } else {
                    2
                }
            );
        }
    }
}

fn assert_replace_inherits_sequence_and_preserves_row_id(
    producer: &crate::optimizer::OptimizedOperatorNode,
) {
    use crate::optimizer::operator::Operator;
    use novarocks_connector_types::ConnectorRowMutationEffect;
    let Operator::PhysicalChangeEventExpand(expand) = &producer.op else {
        panic!("expected change-event expand");
    };
    let sequence = producer
        .output_columns
        .iter()
        .find(|output| output.name == super::ICEBERG_LAST_UPDATED_SEQUENCE_COLUMN)
        .expect("sequence output");
    assert!(sequence.value_type.nullable());
    let row_id = producer
        .output_columns
        .iter()
        .find(|output| output.name == super::ICEBERG_ROW_ID_COLUMN)
        .expect("row ID output");
    let replaced = expand
        .events
        .iter()
        .find(|event| event.effect == ConnectorRowMutationEffect::Replace)
        .expect("Replace event");
    assert!(
        !replaced
            .assignments
            .iter()
            .any(|assignment| assignment.output_column_id == sequence.column_id),
        "Replace must inherit its sequence rather than stamp an admission-time value"
    );
    let row_id_expr = replaced
        .assignments
        .iter()
        .find(|assignment| assignment.output_column_id == row_id.column_id)
        .and_then(|assignment| assignment.expr)
        .expect("Replace must retain row ID");
    assert!(
        matches!(producer.execution_props.scalar_arena.as_ref().unwrap().node(row_id_expr),
        crate::optimizer::scalar::ScalarNode::ColumnRef(id) if *id == crate::column_id::ColumnId(3))
    );
}

#[test]
fn mor_replacement_binds_new_partition_value_and_old_row_identity_once() {
    use crate::optimizer::operator::Operator;
    use arrow::datatypes::DataType;
    use novarocks_catalog_types::schema::ColumnDef;
    let columns = [ColumnDef {
        name: "p".into(),
        data_type: DataType::Int64,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];
    for merge in [false, true] {
        let mut input = mor_match_producer();
        for (id, name) in [(8, "p"), (9, "__nr_new_p")] {
            let column = crate::analysis::OutputColumn {
                column_id: crate::column_id::ColumnId(id),
                name: name.into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
                is_internal: false,
            };
            input.output_columns.push(column.clone());
            let Operator::PhysicalValues(values) = &mut input.op else {
                unreachable!()
            };
            values.columns.push(column);
        }
        let expanded = if merge {
            super::build_merge_change_event_expand(
                input,
                &columns,
                merge_clauses(Some(8), false, false),
                None,
                &crate::compiler::SqlCompileControl::unbounded(),
                super::DmlMatchLayout {
                    columns: vec![super::DmlMatchColumn {
                        before: 7,
                        update: Some(8),
                        insert: None,
                    }],
                    ..mor_test_layout()
                },
                sql_catalog![Value],
            )
            .unwrap()
            .0
        } else {
            super::build_update_change_event_expand(
                input,
                &columns,
                &crate::compiler::SqlCompileControl::unbounded(),
                super::DmlMatchLayout {
                    columns: vec![super::DmlMatchColumn {
                        before: 7,
                        update: Some(8),
                        insert: None,
                    }],
                    ..mor_test_layout()
                },
            )
            .unwrap()
        };
        assert_replace_inherits_sequence_and_preserves_row_id(&expanded);
        let Operator::PhysicalChangeEventExpand(expand) = &expanded.op else {
            unreachable!()
        };
        assert_eq!(
            expand.events.len(),
            1,
            "one logical Replace must not become two actions"
        );
        let output = expanded
            .output_columns
            .iter()
            .find(|output| output.name == "p")
            .unwrap();
        assert!(
            output.value_type.nullable(),
            "nullable after-image keeps the signed null domain"
        );
        let event = &expand.events[0];
        let expr = event
            .assignments
            .iter()
            .find(|assignment| assignment.output_column_id == output.column_id)
            .and_then(|assignment| assignment.expr)
            .unwrap();
        let arena = expanded.execution_props.scalar_arena.as_deref().unwrap();
        assert!(
            matches!(arena.node(expr), crate::optimizer::scalar::ScalarNode::ColumnRef(id) if *id == crate::column_id::ColumnId(9)),
            "partition output must use new p, never before-image p"
        );
        let file = expanded
            .output_columns
            .iter()
            .find(|output| output.name == super::ICEBERG_FILE_PATH_COLUMN)
            .unwrap();
        let expr = event
            .assignments
            .iter()
            .find(|assignment| assignment.output_column_id == file.column_id)
            .and_then(|assignment| assignment.expr)
            .unwrap();
        assert!(
            matches!(arena.node(expr), crate::optimizer::scalar::ScalarNode::ColumnRef(id) if *id == crate::column_id::ColumnId(1)),
            "old data file identity must not change with new p"
        );
    }
}

#[test]
fn mor_update_replace_inherits_actual_commit_sequence() {
    let columns = [novarocks_catalog_types::schema::ColumnDef {
        name: "id".into(),
        data_type: arrow::datatypes::DataType::Int64,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];
    let producer = super::build_update_change_event_expand(
        mor_match_producer(),
        &columns,
        &crate::compiler::SqlCompileControl::unbounded(),
        mor_test_layout(),
    )
    .unwrap();
    assert_replace_inherits_sequence_and_preserves_row_id(&producer);
}

#[test]
fn mor_merge_replace_inherits_actual_commit_sequence() {
    let columns = [novarocks_catalog_types::schema::ColumnDef {
        name: "id".into(),
        data_type: arrow::datatypes::DataType::Int64,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];
    let (producer, applicability_ordinal) = super::build_merge_change_event_expand(
        mor_match_producer(),
        &columns,
        merge_clauses(Some(5), true, true),
        None,
        &crate::compiler::SqlCompileControl::unbounded(),
        mor_test_layout(),
        sql_catalog![Value],
    )
    .unwrap();
    assert_replace_inherits_sequence_and_preserves_row_id(&producer);
    let child = &producer.children[0];
    assert_eq!(applicability_ordinal, 7);
    assert_eq!(
        child.output_columns[applicability_ordinal]
            .value_type
            .data_type(),
        &arrow::datatypes::DataType::Boolean
    );
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
    else {
        unreachable!()
    };
    assert_eq!(expand.events.len(), 3);
    let arena = producer.execution_props.scalar_arena.as_deref().unwrap();
    let crate::optimizer::operator::Operator::PhysicalProject(project) = &child.op else {
        panic!("expected selected-action applicability projection")
    };
    let selected_action = crate::column_id::ColumnId(4);
    let expected = std::collections::HashSet::from([crate::column_id::ColumnId(1)]);
    assert_eq!(
        crate::optimizer::scalar_expr::collect_column_ids_strict(
            arena,
            project.items[applicability_ordinal].expr,
        )
        .unwrap(),
        expected,
        "all matched targets participate regardless of selected action or row lineage"
    );
    for event in &expand.events {
        assert_eq!(
            crate::optimizer::scalar_expr::collect_column_ids_strict(
                arena,
                event
                    .predicate
                    .expect("each MERGE effect reads selected action"),
            )
            .unwrap(),
            std::collections::HashSet::from([selected_action]),
        );
    }
}

#[test]
fn mor_update_assertion_uses_physical_position_and_file_colocation() {
    use crate::planner::physical::{PhysicalPlanKind, PreExpandKeyedAssertSpec, RedistributeMode};
    let control = crate::compiler::SqlCompileControl::unbounded();
    let columns = [column("id")];
    for renamed_child_outputs in [false, true] {
        let producer = super::build_update_change_event_expand(
            mor_match_producer(),
            &columns,
            &control,
            mor_test_layout(),
        )
        .unwrap();
        let mut physical = crate::planner::optimizer_bridge::to_physical_plan(
            &producer,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        if renamed_child_outputs {
            // The optimizer may rename an output while preserving the
            // exact assignment identity used by ChangeEventExpand.
            for column in &mut physical.children[0].output_columns {
                column.name = format!("carrier_{}", column.column_id.0);
            }
        }
        crate::planner::pipeline::insert_pre_expand_keyed_assert(
            &mut physical,
            &PreExpandKeyedAssertSpec {
                partition_key_count: None,
                declared_violation: None,
                applicability_output_ordinal: None,
                key_columns: vec![(0, "_file".into()), (1, "_pos".into())],
                message_prefix: "duplicate UPDATE target".into(),
            },
        )
        .unwrap();
        let assertion_node = &physical.children[0];
        let PhysicalPlanKind::AssertOneRow(assertion) = &assertion_node.kind else {
            panic!("position assertion precedes event expansion")
        };
        assert_eq!(
            assertion.group_key_column_ids,
            [crate::column_id::ColumnId(1), crate::column_id::ColumnId(2)]
        );
        assert!(assertion.applicability_column_id.is_none());
        let PhysicalPlanKind::Redistribute(distribution) = &assertion_node.children[0].kind else {
            panic!("UPDATE input is colocated by its old file")
        };
        assert!(matches!(
            &distribution.mode,
            RedistributeMode::Hash { cols, .. } if cols == &[crate::column_id::ColumnId(1)]
        ));
    }
}

#[test]
fn mor_merge_assertion_checks_no_action_rows_before_event_selection() {
    use crate::optimizer::{operator::Operator, scalar::ScalarNode};
    use crate::planner::physical::{PhysicalPlanKind, PreExpandKeyedAssertSpec};
    let control = crate::compiler::SqlCompileControl::unbounded();
    for (matched_update, matched_delete, expected_actions) in [
        (true, false, vec![1, 2]),
        (false, true, vec![1, 2]),
        (false, false, vec![1]),
    ] {
        let (producer, applicability_ordinal) = super::build_merge_change_event_expand(
            mor_match_producer(),
            &[column("id")],
            merge_clauses(matched_update.then_some(5), matched_delete, true),
            None,
            &control,
            mor_test_layout(),
            sql_catalog![Value],
        )
        .unwrap();
        let Operator::PhysicalProject(project) = &producer.children[0].op else {
            panic!("matched-target scope is materialized before the assertion")
        };
        assert!(
            matches!(
                producer.children[0].children[0].op,
                Operator::PhysicalValues(_)
            ),
            "no action filter may remove matched rows before their assertion"
        );
        let arena = producer.execution_props.scalar_arena.as_deref().unwrap();
        let ScalarNode::IsNull {
            child,
            negated: true,
        } = arena.node(project.items[applicability_ordinal].expr)
        else {
            panic!("only NULL target files bypass duplicate checking")
        };
        assert!(matches!(
            arena.node(*child),
            ScalarNode::ColumnRef(crate::column_id::ColumnId(1))
        ));
        let Operator::PhysicalChangeEventExpand(expand) = &producer.op else {
            unreachable!()
        };
        let actual_actions = expand
            .events
            .iter()
            .map(|event| {
                let Some((crate::common::BinOp::Eq, [left, right])) =
                    crate::common::binary_operator::scalar_comparison(
                        arena,
                        event.predicate.unwrap(),
                    )
                else {
                    panic!("each event consumes the original selected action")
                };
                assert!(matches!(
                    arena.node(left),
                    ScalarNode::ColumnRef(crate::column_id::ColumnId(4))
                ));
                let ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
                    crate::analysis::LiteralValue::Int(action),
                )) = arena.node(right)
                else {
                    panic!("each event has its exact selected action")
                };
                *action
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual_actions, expected_actions,
            "NoAction is filtered by event selection after duplicate checking"
        );

        let mut physical = crate::planner::optimizer_bridge::to_physical_plan(
            &producer,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        crate::planner::pipeline::insert_pre_expand_keyed_assert(
            &mut physical,
            &PreExpandKeyedAssertSpec {
                partition_key_count: None,
                declared_violation: None,
                applicability_output_ordinal: Some(applicability_ordinal),
                key_columns: vec![
                    (0, "_file".into()),
                    (1, "_pos".into()),
                    (3, "__nr_merge_action".into()),
                ],
                message_prefix: "duplicate MERGE target".into(),
            },
        )
        .unwrap();
        let PhysicalPlanKind::AssertOneRow(assertion) = &physical.children[0].kind else {
            panic!("all MERGE clause combinations install the target assertion")
        };
        assert_eq!(
            assertion.group_key_column_ids,
            [1, 2, 4].map(crate::column_id::ColumnId)
        );
        assert!(assertion.applicability_column_id.is_some());
        // Same file/position with different selected clauses is distinct;
        // two NoAction rows share the zero group. NULL files bypass both,
        // retaining independent unmatched INSERT source rows.
    }
}

#[test]
fn mor_merge_id_update_keeps_unchanged_variant_declaration_and_writer_null_obligation() {
    use arrow::datatypes::DataType;
    use novarocks_catalog_types::schema::{ColumnDef, SqlType};
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let required = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let padded = required.with_nullable(true).unwrap();
    let columns = [
        ColumnDef {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: true,
            write_default: None,
            logical_type: Some(SqlType::BigInt),
        },
        ColumnDef::from_value_type("v".into(), required.clone(), None).unwrap(),
    ];
    let mut producer = mor_match_producer();
    // The original query updates id=s.new_id, with no __nr_new_v. The
    // admitted match relation therefore supplies the existing Variant v.
    let original = crate::analysis::OutputColumn {
        column_id: crate::column_id::ColumnId(9),
        name: "v".into(),
        value_type: padded.clone(),
        is_internal: false,
    };
    producer.output_columns.push(original.clone());
    let crate::optimizer::operator::Operator::PhysicalValues(values) = &mut producer.op else {
        unreachable!()
    };
    values.columns.push(original.clone());
    let (expanded, _) = super::build_merge_change_event_expand(
        producer,
        &columns,
        merge_clauses(Some(5), false, false),
        None,
        &crate::compiler::SqlCompileControl::unbounded(),
        super::DmlMatchLayout {
            columns: vec![
                mor_test_layout().columns.remove(0),
                super::DmlMatchColumn {
                    before: 7,
                    update: None,
                    insert: None,
                },
            ],
            ..mor_test_layout()
        },
        sql_catalog![Value],
    )
    .unwrap();
    assert_replace_inherits_sequence_and_preserves_row_id(&expanded);
    let output = expanded
        .output_columns
        .iter()
        .find(|column| column.name == "v")
        .unwrap();
    assert_eq!(output.value_type, padded);
    assert!(
        !columns[1].nullable,
        "connector obligation is not widened by event padding"
    );
    assert_eq!(columns[1].declared_value_type().unwrap(), required);
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &expanded.op
    else {
        unreachable!()
    };
    assert_eq!(
        expand.events.len(),
        1,
        "original matched-update-only MERGE keeps its Replace event"
    );
    let arena = expanded.execution_props.scalar_arena.as_ref().unwrap();
    for event in &expand.events {
        let value = event
            .assignments
            .iter()
            .find(|assignment| assignment.output_column_id == output.column_id)
            .and_then(|assignment| assignment.expr)
            .expect("old/new v remains assigned");
        assert_eq!(arena.value_type(value), &padded);
        assert!(
            matches!(arena.node(value), crate::optimizer::scalar::ScalarNode::ColumnRef(id) if *id == original.column_id)
        );
    }
    assert!(
        novarocks_functions::value_conversion::conversion_intermediate_type(
            &FunctionValueType::new(DataType::LargeBinary, true),
            &padded,
        )
        .is_err(),
        "ordinary bytes still cannot acquire Variant identity"
    );
}

#[test]
fn observed_plan_publication_preserves_control_and_ordinary_diagnostics() {
    use novarocks_physical_plan::{ConstantReferenceError, PlanConstructionError};
    use novarocks_scalar_types::CompileControlError;
    for (cause, expected) in [
        (
            CompileControlError::Cancelled,
            crate::compiler::SqlCompileError::Cancelled,
        ),
        (
            CompileControlError::DeadlineExceeded,
            crate::compiler::SqlCompileError::DeadlineExceeded,
        ),
        (
            CompileControlError::ResourceExhausted,
            crate::compiler::SqlCompileError::ResourceExhausted,
        ),
    ] {
        assert_eq!(
            super::final_plan_construction_error(PlanConstructionError::Constants(
                ConstantReferenceError::Control(cause),
            )),
            expected,
        );
    }
    let ordinary = PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
        "cancelled is only diagnostic text",
    ));
    let expected = ordinary.to_string();
    assert_eq!(
        super::final_plan_construction_error(ordinary),
        crate::compiler::SqlCompileError::Compilation(expected),
    );
}

fn statistics_scan_with_type(
    value_type: novarocks_scalar_types::FunctionValueType,
) -> super::StatisticsConnectorScan {
    super::StatisticsConnectorScan {
        binding: crate::binding::SqlTableBindingId::new_for_test(1),
        catalog: "iceberg".into(),
        namespace: "db".into(),
        table: "t".into(),
        version_ordinal: 42,
        schema_id: 3,
        columns: vec![
            novarocks_connector_types::StatisticsScanColumn::try_new(0, "u", value_type).unwrap(),
        ],
    }
}

#[test]
fn statistics_connector_need_preserves_uuid_and_physical_fixed16_identity() {
    use novarocks_connector_types::ConnectorValueType;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    for (value_type, connector_type) in [
        (
            FunctionValueType::new(arrow::datatypes::DataType::FixedSizeBinary(16), true),
            ConnectorValueType::Fixed { length: 16 },
        ),
        (
            FunctionValueType::try_with_logical_type(
                arrow::datatypes::DataType::FixedSizeBinary(16),
                true,
                ValueLogicalType::Uuid,
            )
            .unwrap(),
            ConnectorValueType::Uuid,
        ),
    ] {
        let scan = statistics_scan_with_type(value_type.clone());
        let need = super::statistics_connector_read_need(&scan).unwrap();
        assert_eq!(need.columns()[0].engine_type(), &value_type);
        assert_eq!(need.columns()[0].connector_type(), connector_type);
    }
}

/// A schema change creates no snapshot, so the snapshot alone does not name the
/// columns the collection selected.
#[test]
fn statistics_connector_need_names_the_selected_schema() {
    use crate::compiler::{ConnectorReadRelationNeed, ConnectorReadVersionNeed};
    let scan = statistics_scan_with_type(novarocks_scalar_types::FunctionValueType::new(
        arrow::datatypes::DataType::Int64,
        true,
    ));
    let need = super::statistics_connector_read_need(&scan).unwrap();
    let ConnectorReadRelationNeed::Data { version, .. } = need.relation() else {
        panic!("a statistics scan reads table data");
    };
    assert_eq!(
        *version,
        ConnectorReadVersionNeed::SnapshotInSchema {
            snapshot_id: 42,
            schema_id: 3,
        }
    );
}

#[test]
fn statistics_pinned_scan_rejects_equal_carrier_with_different_root_domain() {
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::StatisticsScanColumn;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let source = FunctionValueType::try_with_logical_type(
        arrow::datatypes::DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::Uuid,
    )
    .unwrap();
    let scan = statistics_scan_with_type(source);
    let requirement = StatisticsRequiredAggregation::try_new(
        StatisticsScanColumn::try_new(
            0,
            "u",
            FunctionValueType::new(arrow::datatypes::DataType::FixedSizeBinary(16), true),
        )
        .unwrap(),
        "$test",
        StatisticsArtifactIdentity::try_new(vec![7], "test/blob").unwrap(),
    )
    .unwrap();
    let functions = test_metadata![Identity].clone();
    let error = super::build_statistics_connector_physical(
        scan,
        &[requirement],
        &functions,
        novarocks_physical_plan::ConnectorReadOccurrenceId::new(37),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not match its pinned scan type"),
        "{error}"
    );
}

pub(super) fn statistics_final_context() -> super::DmlFinalPlanContext {
    use novarocks_connector_types::ConnectorReadBinding;
    use novarocks_connector_types::ConnectorValueType;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
        ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName,
        ConnectorReadRelationPayload,
    };
    use novarocks_physical_plan::{
        ConnectorColumnReference, ConnectorReadReference, ExactInputVersion, PipelineDopDomain,
        PlanVersionId, ValueType,
    };

    let sql_binding = crate::binding::SqlTableBindingId::new_for_test(1);
    let need = crate::compiler::ConnectorReadNeed::exact_projection_for_test(
        sql_binding,
        crate::compiler::ConnectorReadRelationNeed::Data {
            relation: novarocks_catalog_types::naming::TableIdentity::new("iceberg", "db", "t"),
            version: crate::compiler::ConnectorReadVersionNeed::SnapshotInSchema {
                snapshot_id: 42,
                schema_id: 3,
            },
        },
        Box::from([crate::compiler::ConnectorReadColumnNeed::for_test(
            0,
            "id",
            ValueType::new(arrow::datatypes::DataType::Int64, true),
            ConnectorValueType::BigInt,
        )]),
    );
    let connector_name = ConnectorName::parse("iceberg").expect("connector name");
    let catalog_name = CatalogName::parse("statistics").expect("catalog name");
    let binding = ConnectorReadBinding::new(
        CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([3; 32])),
        connector_name,
    );
    let encoded = |category| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.connector_name().clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            vec![category as u8 + 1].into(),
        )
    };
    let contract = crate::compiler::ConnectorReadStaticContract {
        sql_binding,
        request: crate::compiler::ConnectorReadRequestBinding::from_need(&need),
        read: ConnectorReadReference {
            binding: binding.clone(),
            input_version: ExactInputVersion::try_new([9]).expect("input version"),
            relation: ConnectorReadRelationPayload::new(
                need.relation().relation_kind(),
                encoded(ConnectorCodecCategory::ReadTable),
                encoded(ConnectorCodecCategory::ReadView),
            ),
        },
        metadata_kind: matches!(
            need.relation(),
            crate::compiler::ConnectorReadRelationNeed::Metadata { .. }
        )
        .then(|| {
            novarocks_connector_types::ConnectorReadMetadataKind::try_new("$fixture-metadata")
                .expect("fixture metadata kind")
        }),
        selection_digest: [8; 32],
        schema: Box::from([crate::compiler::ConnectorReadColumnFact::new(
            0,
            ConnectorColumnReference {
                column_payload: encoded(ConnectorCodecCategory::ReadColumn),
            },
            need.columns()[0].engine_type().clone(),
        )]),
        predicates: Box::default(),
        limit: crate::compiler::ConnectorReadLimitFact::NotRequested,
        provided_properties: crate::compiler::ProjectedReadProperties::unconstrained(),
        coverage_evidence: Box::default(),
    };
    super::DmlFinalPlanContext::new(
        PlanVersionId::try_new([31; 16]).expect("plan version"),
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
        super::DmlFinalizedConnectorReadSet(
            crate::compiler::FinalizedConnectorReadSet::single_for_test(
                sql_binding,
                novarocks_physical_plan::ConnectorReadOccurrenceId::new(37),
                contract,
            ),
        ),
    )
}

#[test]
fn frozen_cohort_gathers_distributed_scans_into_one_streaming_writer() {
    let installation = installation![Identity];

    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
        ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName, ConnectorWriteFieldToken,
    };
    use novarocks_physical_plan::{Distribution, NodeKind, StagePlacementPolicy};
    use std::sync::Arc;
    let binding = crate::binding::SqlTableBindingId::new_for_test(1);
    let source = crate::planning::query_execution::build_frozen_connector_scan_plan(
        &crate::planning::query_execution::FrozenConnectorScanIdentity::new("iceberg", "db", "t"),
        &Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        binding,
    );
    let column = novarocks_catalog_types::schema::ColumnDef {
        name: "id".into(),
        data_type: DataType::Int64,
        nullable: true,
        write_default: None,
        logical_type: None,
    };
    let sink = DmlWritePlanInput::try_new(
        DmlWriteSinkMode::Data,
        DmlWriteTarget {
            binding: crate::binding::SqlTableBindingId::new_for_test(2),
            catalog: "iceberg".into(),
            namespace: "db".into(),
            table: "t".into(),
            fields: vec![DmlWriteTargetField {
                storage_type: None,
                token: ConnectorWriteFieldToken::from_bytes([4; 32]),
                column: column.clone(),
                is_hidden: false,
            }],
        },
        vec![column],
        ConnectorWriteInputBinding::RootOutputByOrdinal,
    )
    .unwrap();
    let ordinal = novarocks_connector_types::WriteTargetOrdinal::try_new(0).unwrap();
    let handle = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogHandle::new(
                CatalogName::parse("statistics").unwrap(),
                CatalogVersion::from_bytes([3; 32]),
            ),
            ConnectorCodecCategory::WriteHandle,
        ),
        vec![7].into(),
    );
    let control = crate::compiler::SqlCompileControl::unbounded();
    let authored = build_final_frozen_connector_write_plan(
        source,
        sink,
        ordinal,
        &[],
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        &SessionOptimizerSettings::default(),
        DmlFinalWritePlanContext::new(
            statistics_final_context(),
            DmlFinalizedWriteTargetSet::try_new([DmlFinalizedWriteTarget {
                ordinal,
                handle: handle.into(),
            }])
            .unwrap(),
        ),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap();
    let plan = authored.plan();
    let scan = plan
        .fragments()
        .values()
        .find(|fragment| {
            fragment
                .nodes()
                .values()
                .any(|node| matches!(node.kind, NodeKind::Scan { .. }))
        })
        .unwrap();
    let writer = plan
        .fragments()
        .values()
        .find(|fragment| {
            fragment
                .nodes()
                .values()
                .any(|node| matches!(node.kind, NodeKind::TableWriter { .. }))
        })
        .unwrap();
    assert_eq!(scan.stage_placement(), &StagePlacementPolicy::ScanWork);
    assert_ne!(scan.id(), writer.id());
    assert_eq!(writer.stage_placement(), &StagePlacementPolicy::Singleton);
    assert_eq!((writer.dop_domain().min, writer.dop_domain().max), (1, 1));
    let edge = plan
        .edges()
        .values()
        .find(|edge| edge.source.fragment == scan.id() && edge.destination.fragment == writer.id())
        .unwrap();
    assert_eq!(edge.partitioning.destination, Distribution::Singleton);
    assert!(scan.nodes().values().any(|node| matches!(node.kind, NodeKind::Scan { occurrence, .. } if occurrence == novarocks_physical_plan::ConnectorReadOccurrenceId::new(37))));
}

#[test]
fn analyze_root_preserves_manifest_order_independent_of_field_ids_and_scan_ordinals() {
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::StatisticsScanColumn;

    let columns = ["a", "b", "c"]
        .into_iter()
        .enumerate()
        .map(|(i, name)| {
            StatisticsScanColumn::try_new(
                i,
                name,
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let requirements = [(2, 17), (0, 3), (1, 8)].map(|(index, id)| {
        StatisticsRequiredAggregation::try_new(
            columns[index].clone(),
            novarocks_iceberg_functions::ICEBERG_THETA_AGGREGATE_NAME,
            StatisticsArtifactIdentity::try_new(vec![id], "theta").unwrap(),
        )
        .unwrap()
    });
    let scan = super::StatisticsConnectorScan {
        binding: crate::binding::SqlTableBindingId::new_for_test(1),
        catalog: "iceberg".into(),
        namespace: "db".into(),
        table: "t".into(),
        version_ordinal: 42,
        schema_id: 3,
        columns,
    };
    let physical = super::build_statistics_connector_physical(
        scan,
        &requirements,
        &crate::functions::test_installed_blob_aggregate_catalog(),
        novarocks_physical_plan::ConnectorReadOccurrenceId::new(37),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let crate::planner::physical::PhysicalPlanKind::HashAggregate(global) = &physical.kind else {
        panic!("expected global aggregate")
    };
    assert_eq!(global.aggregates.len(), 3);
    assert_eq!(physical.output_columns.len(), 3);
    for (ordinal, (call, expected)) in global.aggregates.iter().zip(&requirements).enumerate() {
        let output = &physical.output_columns[ordinal];
        assert_eq!(call.output_column_id, output.column_id);
        assert_eq!(output.name, format!("analyze_body_{ordinal}"));
        assert_eq!(
            output.value_type.data_type(),
            &arrow::datatypes::DataType::Binary
        );
        let (args, _, _) = call.source.logical_parts().unwrap();
        let crate::analysis::ExprKind::ColumnRef { column, .. } = &args[0].kind else {
            panic!("expected scan input")
        };
        assert_eq!(column, expected.input().name());
    }
}

#[test]
fn analyze_statistics_uses_two_phase_aggregation_directly_at_the_result_sink() {
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::StatisticsScanColumn;
    use novarocks_physical_plan::{AggregatePhase, FragmentSink, NodeKind};

    let functions = crate::functions::test_installed_blob_aggregate_catalog();
    let requirement = StatisticsRequiredAggregation::try_new(
        StatisticsScanColumn::try_new(
            0,
            "id",
            novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
        )
        .expect("scan column"),
        novarocks_iceberg_functions::ICEBERG_THETA_AGGREGATE_NAME,
        StatisticsArtifactIdentity::try_new(vec![7], "test-blob-v1").expect("artifact identity"),
    )
    .expect("requirement");

    let scan_source = super::StatisticsConnectorScan {
        binding: crate::binding::SqlTableBindingId::new_for_test(1),
        catalog: "iceberg".into(),
        namespace: "db".into(),
        table: "t".into(),
        version_ordinal: 42,
        schema_id: 3,
        columns: vec![
            StatisticsScanColumn::try_new(
                0,
                "id",
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
            )
            .expect("scan column"),
        ],
    };
    let physical = super::build_statistics_connector_physical(
        scan_source.clone(),
        std::slice::from_ref(&requirement),
        &functions,
        novarocks_physical_plan::ConnectorReadOccurrenceId::new(37),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("ANALYZE physical source");
    let global_node = &physical;
    assert_eq!(global_node.children.len(), 1);
    let gather_node = &global_node.children[0];
    let crate::planner::physical::PhysicalPlanKind::Redistribute(gather) = &gather_node.kind else {
        panic!("expected Gather between aggregate phases");
    };
    assert_eq!(
        gather.mode,
        crate::planner::physical::RedistributeMode::Gather
    );
    assert_eq!(gather_node.children.len(), 1);
    let local_node = &gather_node.children[0];
    assert_eq!(local_node.children.len(), 1);
    assert!(matches!(
        &local_node.children[0].kind,
        crate::planner::physical::PhysicalPlanKind::Scan(_)
    ));
    let crate::planner::physical::PhysicalPlanKind::HashAggregate(global_source) =
        &global_node.kind
    else {
        panic!("expected Global aggregate");
    };
    let crate::planner::physical::PhysicalPlanKind::HashAggregate(local_source) = &local_node.kind
    else {
        panic!("expected Local aggregate");
    };
    assert_eq!(
        global_source.mode,
        crate::planner::physical::AggMode::Global
    );
    assert_eq!(local_source.mode, crate::planner::physical::AggMode::Local);
    assert_eq!(
        global_source.state_inputs,
        [Some(local_source.aggregates[0].output_column_id)]
    );
    assert_eq!(local_source.state_inputs, [None]);
    let local_call = &local_source.aggregates[0];
    let global_call = &global_source.aggregates[0];
    let (local_args, local_order, local_binding) = local_call
        .source
        .logical_parts()
        .expect("Local authors a certified logical update");
    let (global_args, global_order, global_binding) = global_call
        .source
        .logical_parts()
        .expect("Global transfers the certified update source");
    assert!(std::ptr::eq(
        local_binding.resolved(),
        global_binding.resolved()
    ));
    assert_eq!(
        local_binding.decimal_overflow_policy(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull
    );
    assert!(local_order.is_empty() && global_order.is_empty());
    assert_eq!(local_args.len(), 1);
    assert_eq!(global_args.len(), 1);
    let scan_input = &local_node.children[0].output_columns[0];
    for argument in [&local_args[0], &global_args[0]] {
        assert_eq!(argument.value_type, scan_input.value_type);
        assert_eq!(
            argument.value_type,
            requirement.input().value_type().clone()
        );
        let crate::analysis::ExprKind::ColumnRef {
            column_id, column, ..
        } = &argument.kind
        else {
            panic!("logical update must read the original scan column");
        };
        assert_eq!(*column_id, scan_input.column_id);
        assert_eq!(column, "id");
        assert_ne!(*column_id, local_call.output_column_id);
    }
    assert_eq!(
        local_node.output_columns[0].value_type.data_type().clone(),
        arrow::datatypes::DataType::Binary
    );
    assert_eq!(
        global_call.result_type.data_type().clone(),
        arrow::datatypes::DataType::Binary
    );

    let authored = super::build_final_statistics_connector_plan(
        scan_source,
        std::slice::from_ref(&requirement),
        &functions,
        crate::functions::test_installed_blob_aggregate_seal(),
        &SessionOptimizerSettings::default(),
        statistics_final_context(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("ANALYZE plan");
    let plan = authored.plan();

    assert_eq!(plan.fragments().len(), 2);
    assert!(matches!(
        plan.fragments()
            .get(&plan.result_port().expect("result port").fragment)
            .expect("result fragment")
            .sink(),
        FragmentSink::Result
    ));
    let mut scan = 0;
    let mut local = 0;
    let mut exchange = 0;
    let mut global = 0;
    let result_fragment = plan
        .fragments()
        .get(&plan.result_port().expect("result port").fragment)
        .expect("result fragment");
    assert!(
        matches!(
            result_fragment
                .nodes()
                .get(&result_fragment.root())
                .expect("result root")
                .kind,
            NodeKind::Aggregate { .. }
        ),
        "the final aggregate must be the direct root upstream"
    );
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Aggregate { calls, .. } = &node.kind {
                let control = crate::compiler::SqlCompileControl::unbounded();
                let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
                    &control,
                    novarocks_scalar_types::CompilePhase::Validate,
                )
                .unwrap();
                for (ordinal, call) in calls.iter().enumerate() {
                    let source = authored
                        .checked_aggregate_source_observed(
                            fragment,
                            node,
                            novarocks_physical_plan::PhysicalCallSite::Aggregate {
                                node: node.id,
                                call: u32::try_from(ordinal).unwrap(),
                            },
                            call,
                            &mut work,
                        )
                        .expect("ANALYZE retains its exact logical source journal");
                    assert_eq!(source.phase(), call.binding.phase);
                    let request = source.captured().request();
                    assert_eq!(request.logical_argument_count, 1);
                    let novarocks_functions::FunctionArgument::Value {
                        value_type,
                        constant,
                    } = &request.arguments[0]
                    else {
                        panic!("ANALYZE logical input is its original scan value");
                    };
                    assert_eq!(value_type, requirement.input().value_type());
                    assert!(constant.is_none());
                }
                work.finish().unwrap();
            }
            match &node.kind {
                NodeKind::Scan { occurrence, .. } => {
                    scan += 1;
                    assert_eq!(
                        *occurrence,
                        novarocks_physical_plan::ConnectorReadOccurrenceId::new(37),
                        "ANALYZE must preserve the occurrence frozen by its connector fact"
                    );
                }
                NodeKind::Aggregate { calls, .. }
                    if calls
                        .iter()
                        .all(|call| matches!(call.binding.phase, AggregatePhase::Partial)) =>
                {
                    local += 1;
                    assert_eq!(calls[0].arguments.len(), 1);
                    assert_eq!(
                        fragment
                            .root_expression(node.id, calls[0].arguments[0])
                            .unwrap()
                            .ty,
                        requirement.input().value_type().clone(),
                        "Partial runtime channel reads the original logical input"
                    );
                }
                NodeKind::Aggregate { calls, .. }
                    if calls
                        .iter()
                        .all(|call| matches!(call.binding.phase, AggregatePhase::Final)) =>
                {
                    global += 1;
                    assert_eq!(calls[0].arguments.len(), 1);
                    assert_eq!(
                        fragment
                            .root_expression(node.id, calls[0].arguments[0])
                            .unwrap()
                            .ty,
                        calls[0]
                            .binding
                            .merge_state
                            .as_ref()
                            .unwrap()
                            .intermediate_type,
                        "Final runtime channel reads the actual materialized state"
                    );
                    assert_eq!(
                        calls[0].binding.function.argument_types[0],
                        novarocks_scalar_types::FunctionArgumentType::Value(
                            requirement.input().value_type().clone()
                        ),
                        "Final still carries the original logical signature"
                    );
                }
                NodeKind::ExchangeSource { .. } => exchange += 1,
                _ => {}
            }
        }
    }
    assert_eq!((scan, local, exchange, global), (1, 1, 1, 1));
    assert_eq!(
        plan.result_port()
            .expect("result port")
            .fields
            .iter()
            .map(|field| {
                (
                    field.name.as_ref(),
                    field.ty.data_type().clone(),
                    field.ty.nullable(),
                )
            })
            .collect::<Vec<_>>(),
        vec![("analyze_body_0", arrow::datatypes::DataType::Binary, false)]
    );
}

fn version(token: &'static [u8]) -> StatisticsDataVersion {
    StatisticsDataVersion::new(bytes::Bytes::from_static(token))
}

fn observed(
    value: StatisticsMetricValue,
    basis: StatisticsDataVersion,
    nature: StatisticsNumericNature,
) -> StatisticsMetricState {
    StatisticsMetricState::Available(StatisticsMetricObservation::new(
        value,
        basis,
        StatisticsMetricSource::CurrentManifest,
        nature,
    ))
}

fn column(name: &str) -> novarocks_catalog_types::schema::ColumnDef {
    novarocks_catalog_types::schema::ColumnDef {
        name: name.to_string(),
        data_type: arrow::datatypes::DataType::Int64,
        nullable: true,
        write_default: None,
        logical_type: None,
    }
}

/// One answer can mix an exact count and a directional bound. Neither may change
/// how the other is admitted or labelled, and the whole answer must survive.
#[test]
fn a_mixed_answer_is_admitted_per_metric_without_cross_contamination() {
    let queried = version(b"data-v1");
    let evidence = StatisticsEvidence::try_new(
        queried.clone(),
        StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"rev-1")),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([
            (
                StatisticsMetric::RowCount,
                observed(
                    StatisticsMetricValue::U64(100),
                    queried.clone(),
                    StatisticsNumericNature::Exact,
                ),
            ),
            (
                StatisticsMetric::Maximum {
                    column: std::sync::Arc::from("k"),
                },
                observed(
                    StatisticsMetricValue::F64(9.0),
                    queried.clone(),
                    StatisticsNumericNature::UpperBound,
                ),
            ),
        ]),
    )
    .expect("evidence");

    let statistics = evidence_to_base_statistics(&evidence, &[column("k")]);

    // The exact current count keeps full confidence...
    assert_eq!(statistics.row_count.known_value(), Some(&100));
    assert_eq!(statistics.row_count.confidence(), Confidence::Exact);
    assert_eq!(statistics.source, StatsSource::IcebergManifest);

    let k = statistics.columns.get("k").expect("column statistics");
    // ...and the bound beside it is admitted but not called exact.
    assert_eq!(k.max_value.known_value(), Some(&9.0));
    assert_eq!(k.max_value.confidence(), Confidence::Estimated);
}

/// A distinct count is the one statistic Puffin actually owns, and it is
/// always approximate. Withholding it left the optimizer with no NDV at all
/// for lake tables; `Estimated` is the honest way to hand it over.
#[test]
fn an_approximate_distinct_count_reaches_the_optimizer_as_estimated() {
    let queried = version(b"data-v1");
    let evidence = StatisticsEvidence::try_new(
        queried.clone(),
        StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"rev-1")),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([(
            StatisticsMetric::ThetaNdv {
                column: std::sync::Arc::from("k"),
            },
            observed(
                StatisticsMetricValue::F64(42.0),
                queried,
                StatisticsNumericNature::TwoSidedApproximate,
            ),
        )]),
    )
    .expect("evidence");

    let statistics = evidence_to_base_statistics(&evidence, &[column("k")]);
    let k = statistics.columns.get("k").expect("column statistics");
    assert_eq!(k.ndv.known_value(), Some(&42.0));
    assert_eq!(k.ndv.confidence(), Confidence::Estimated);
}

/// Row-level DML and appends leave the nearest sketch on an older snapshot. It is
/// still the best distinct count there is, so it is used, never as exact.
#[test]
fn a_distinct_count_from_an_older_snapshot_is_admitted_as_estimated() {
    let evidence = StatisticsEvidence::try_new(
        version(b"data-v1"),
        StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"rev-1")),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([(
            StatisticsMetric::ThetaNdv {
                column: std::sync::Arc::from("k"),
            },
            observed(
                StatisticsMetricValue::F64(42.0),
                version(b"data-v0"),
                StatisticsNumericNature::TwoSidedApproximate,
            ),
        )]),
    )
    .expect("evidence");

    let statistics = evidence_to_base_statistics(&evidence, &[column("k")]);
    let k = statistics.columns.get("k").expect("column statistics");
    assert_eq!(k.ndv.known_value(), Some(&42.0));
    assert_eq!(k.ndv.confidence(), Confidence::Estimated);
}

/// An older distinct count is grounded evidence for the optimizer, however many
/// rows were added since. Automatic broadcast relies on grounded values alone.
#[test]
fn an_older_distinct_count_is_grounded_beside_a_much_larger_current_row_count() {
    let queried = version(b"data-v1");
    let evidence = StatisticsEvidence::try_new(
        queried.clone(),
        StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"rev-1")),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([
            (
                StatisticsMetric::RowCount,
                observed(
                    StatisticsMetricValue::U64(1_000_000_000),
                    queried,
                    StatisticsNumericNature::Exact,
                ),
            ),
            (
                StatisticsMetric::ThetaNdv {
                    column: std::sync::Arc::from("k"),
                },
                observed(
                    StatisticsMetricValue::F64(100.0),
                    version(b"data-v0"),
                    StatisticsNumericNature::TwoSidedApproximate,
                ),
            ),
        ]),
    )
    .expect("evidence");

    let base = evidence_to_base_statistics(&evidence, &[column("k")]);
    let output = crate::analysis::OutputColumn {
        column_id: crate::column_id::ColumnId(1),
        name: "k".into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            true,
        ),
        is_internal: false,
    };
    let (table, confidence) =
        crate::optimizer::statistics::TableStatistics::try_from_base_stats_with_confidence(
            &base,
            &[output],
        )
        .expect("a known row count");
    assert_eq!(table.row_count, 1_000_000_000);
    assert_eq!(confidence, Confidence::Exact);
    assert_eq!(table.column_stats["k"].grounded.ndv, Some(100.0));
}

/// The old whole-evidence gate dropped every metric as soon as delete files
/// made one of them inexact. Bounds must now reach the optimizer.
#[test]
fn an_inexact_answer_is_no_longer_discarded_wholesale() {
    let queried = version(b"data-v1");
    let evidence = StatisticsEvidence::try_new(
        queried.clone(),
        StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"rev-1")),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([(
            StatisticsMetric::RowCount,
            observed(
                StatisticsMetricValue::U64(100),
                queried,
                StatisticsNumericNature::UpperBound,
            ),
        )]),
    )
    .expect("evidence");

    let statistics = evidence_to_base_statistics(&evidence, &[]);
    assert_eq!(statistics.row_count.known_value(), Some(&100));
    assert_eq!(statistics.row_count.confidence(), Confidence::Estimated);
}

#[test]
fn integer_bounds_are_not_silently_rounded_at_the_optimizer_boundary() {
    let queried = version(b"data-v1");
    let unsafe_integer = (1_i64 << 53) + 1;
    let evidence = StatisticsEvidence::try_new(
        queried.clone(),
        StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"rev-1")),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([(
            StatisticsMetric::Minimum {
                column: std::sync::Arc::from("k"),
            },
            observed(
                StatisticsMetricValue::I64(unsafe_integer),
                queried,
                StatisticsNumericNature::Exact,
            ),
        )]),
    )
    .expect("evidence");

    let statistics = evidence_to_base_statistics(&evidence, &[column("k")]);
    assert_eq!(
        statistics
            .columns
            .get("k")
            .expect("column statistics")
            .min_value
            .known_value(),
        None,
        "an exact integer that f64 cannot represent must remain missing"
    );
}

#[test]
fn empty_statistics_snapshot_is_the_default_without_implying_zero_rows() {
    let _snapshot = DmlStatisticsSnapshot::default();
}

#[test]
fn change_stream_facade_disables_global_runtime_filters() {
    assert_eq!(
        dml_change_stream_optimizer_settings().enable_global_runtime_filter,
        Some(false)
    );
}

fn statistics_route(target: u32) -> DmlChangeStreamRoute {
    DmlChangeStreamRoute {
        requirements: novarocks_connector_api::connector::write_stack::ConnectorWriteRouteRequirements {
            colocation: novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::None,
            layout: novarocks_connector_api::connector::write_stack::ConnectorWriteLayoutPreference::None,
        },
        route_id: novarocks_connector_types::ConnectorWriteRouteId::from_bytes([
            u8::try_from(target + 1).expect("small target");
            32
        ]),
        write_target_ordinal:
            novarocks_connector_types::WriteTargetOrdinal::try_new(target)
                .expect("bounded target"),
        accepted_effects: vec![
            novarocks_connector_types::ConnectorRowMutationEffect::Insert,
        ],
        input_ordinals: Vec::new(),

        sink: DmlWritePlanInput(
            crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input(
                crate::planner::distributed::write::ConnectorWriteInputBinding::RootOutputByOrdinal,
            ),
        ),
    }
}

fn empty_statistics_target(target: u32) -> DmlChangeStreamStatisticsTarget {
    DmlChangeStreamStatisticsTarget {
        write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal::try_new(target)
            .expect("bounded target"),
        requirements: Vec::new(),
    }
}

#[test]
fn change_stream_statistics_requires_exact_target_membership() {
    let functions = sql_catalog![Identity];

    let missing = plan_change_stream_writer_statistics(
        &[statistics_route(0), statistics_route(1)],
        vec![empty_statistics_target(0)],
        functions,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect_err("missing target must fail");
    assert!(
        missing.to_string().contains("missing=[1], extraneous=[]"),
        "unexpected error: {missing}"
    );

    let duplicate = plan_change_stream_writer_statistics(
        &[statistics_route(0)],
        vec![empty_statistics_target(0), empty_statistics_target(0)],
        functions,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect_err("duplicate target must fail");
    assert!(
        duplicate.to_string().contains("repeat write target 0"),
        "unexpected error: {duplicate}"
    );

    let extraneous = plan_change_stream_writer_statistics(
        &[statistics_route(0)],
        vec![empty_statistics_target(0), empty_statistics_target(1)],
        functions,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect_err("extraneous target must fail");
    assert!(
        extraneous
            .to_string()
            .contains("missing=[], extraneous=[1]"),
        "unexpected error: {extraneous}"
    );
}

#[test]
fn change_stream_statistics_accepts_explicit_empty_requirements_for_every_route() {
    let auxiliary = plan_change_stream_writer_statistics(
        &[statistics_route(0), statistics_route(1)],
        vec![empty_statistics_target(0), empty_statistics_target(1)],
        sql_catalog![Identity],
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("exact empty requirements are a valid ordinary mutation plan");

    assert!(auxiliary.schema().auxiliary_channels().is_empty());
    assert!(
        auxiliary
            .partial_for(
                novarocks_connector_types::WriteTargetOrdinal::try_new(0).expect("bounded target")
            )
            .expect("known target")
            .calls()
            .is_empty()
    );
    assert!(auxiliary.final_plan().calls().is_empty());
    assert!(auxiliary.final_plan().statistics_targets().is_empty());
}

#[test]
fn change_stream_statistics_production_helper_plans_nonempty_requirements() {
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::StatisticsScanColumn;
    use novarocks_functions::{AggregateOverloadMetadata, FunctionVisibility};

    let functions = crate::functions::test_exact_aggregate_catalog(
        "$test_change_stream_blob",
        FunctionVisibility::Hidden,
        [AggregateOverloadMetadata::try_new(
            "test/change-stream-blob/i64/v1",
            [arrow::datatypes::DataType::Int64],
            arrow::datatypes::DataType::Binary,
            arrow::datatypes::DataType::Binary,
            "test/change-stream-blob-state/v1",
        )
        .expect("aggregate overload")],
    );
    let requirement = |target: u32| {
        StatisticsRequiredAggregation::try_new(
            StatisticsScanColumn::try_new(
                0,
                "order_id",
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),
            )
            .expect("scan column"),
            "$test_change_stream_blob",
            StatisticsArtifactIdentity::try_new(
                vec![i32::try_from(target + 1).expect("field id")],
                "test-change-stream-blob-v1",
            )
            .expect("artifact identity"),
        )
        .expect("requirement")
    };

    let auxiliary = plan_change_stream_writer_statistics(
        &[statistics_route(0), statistics_route(1)],
        vec![
            DmlChangeStreamStatisticsTarget {
                write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal::try_new(0)
                    .expect("target"),
                requirements: vec![requirement(0)],
            },
            DmlChangeStreamStatisticsTarget {
                write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal::try_new(1)
                    .expect("target"),
                requirements: vec![requirement(1)],
            },
        ],
        &functions,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("production helper plans routed statistics");

    for target in [0, 1] {
        assert_eq!(
            auxiliary
                .partial_for(
                    novarocks_connector_types::WriteTargetOrdinal::try_new(target).expect("target")
                )
                .expect("known target")
                .calls()
                .len(),
            1
        );
    }
    assert_eq!(auxiliary.schema().auxiliary_channels().len(), 1);
    assert_eq!(auxiliary.final_plan().calls().len(), 1);
    assert_eq!(auxiliary.final_plan().statistics_targets().len(), 2);
}
#[test]
fn actual_dml_output_interning_preserves_control_categories() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    struct Refuse {
        cause: CompileControlError,
        at_entry: bool,
        seen: std::sync::atomic::AtomicBool,
    }
    impl PureCompileControl for Refuse {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            if (self.at_entry && units == 0) || (!self.at_entry && units == 256) {
                self.seen.store(true, std::sync::atomic::Ordering::SeqCst);
                return Err(self.cause.clone());
            }
            Ok(())
        }
    }
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at_entry in [true, false] {
            let control = Refuse {
                cause: cause.clone(),
                at_entry,
                seen: std::sync::atomic::AtomicBool::new(false),
            };
            let data_type = arrow::datatypes::DataType::Struct(
                (0..300)
                    .map(|i| {
                        arrow::datatypes::Field::new(
                            format!("f{i}"),
                            arrow::datatypes::DataType::Int64,
                            false,
                        )
                    })
                    .collect(),
            );
            let column = crate::analysis::OutputColumn {
                column_id: crate::column_id::ColumnId(1),
                name: "payload".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(data_type, false),
                is_internal: false,
            };
            let mut arena = crate::optimizer::scalar::ScalarArena::new();
            let result = super::output_expr(
                &mut arena,
                &[column],
                0,
                "DML payload",
                crate::column_id::ColumnId(2),
                &control,
            );
            let node =
                crate::optimizer::scalar::ScalarNode::ColumnRef(crate::column_id::ColumnId(99));
            let ty = novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            );
            let first = arena.intern(node.clone(), ty.clone());
            let expected = crate::optimizer::scalar::ScalarArena::new().intern(node, ty);
            assert_eq!(first, expected, "refused insertion cannot publish a scalar");
            assert!(
                control.seen.load(std::sync::atomic::Ordering::SeqCst),
                "the original control must observe the refused work"
            );
            assert!(matches!(
                (cause.clone(), result),
                (
                    CompileControlError::Cancelled,
                    Err(crate::compiler::SqlCompileError::Cancelled)
                ) | (
                    CompileControlError::DeadlineExceeded,
                    Err(crate::compiler::SqlCompileError::DeadlineExceeded)
                ) | (
                    CompileControlError::ResourceExhausted,
                    Err(crate::compiler::SqlCompileError::ResourceExhausted)
                )
            ));
        }
    }
}
#[test]
fn actual_update_selected_new_column_skips_unused_fallback_interning() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    struct RefuseUnusedWide;
    impl PureCompileControl for RefuseUnusedWide {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            if units == 256 {
                return Err(CompileControlError::ResourceExhausted);
            }
            Ok(())
        }
    }
    for include_unused_old in [false, true] {
        let source = |id, name: &str, ty| crate::analysis::OutputColumn {
            column_id: crate::column_id::ColumnId(id),
            name: name.into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
            is_internal: false,
        };
        let mut columns = vec![
            source(1, "__nr_file", arrow::datatypes::DataType::Utf8),
            source(2, "__nr_pos", arrow::datatypes::DataType::Int64),
            source(3, "__nr_row_id", arrow::datatypes::DataType::Int64),
            source(4, "__nr_new_k", arrow::datatypes::DataType::Int64),
        ];
        if include_unused_old {
            columns.push(source(
                5,
                "k",
                arrow::datatypes::DataType::Struct(
                    (0..300)
                        .map(|i| {
                            arrow::datatypes::Field::new(
                                format!("f{i}"),
                                arrow::datatypes::DataType::Int64,
                                false,
                            )
                        })
                        .collect(),
                ),
            ));
        }
        let mut node = crate::optimizer::OptimizedOperatorNode {
            op: crate::optimizer::operator::Operator::PhysicalValues(
                crate::optimizer::operator::ValuesOp {
                    rows: vec![],
                    columns: columns.clone(),
                },
            ),
            children: vec![],
            output_columns: columns,
            stats: Default::default(),
            explain_stats: Default::default(),
            execution_props: Default::default(),
        };
        crate::optimizer::optimized_tree::attach_scalar_arena(
            &mut node,
            std::sync::Arc::new(crate::optimizer::scalar::ScalarArena::new()),
        );
        let expanded = super::build_update_change_event_expand(
            node,
            &[column("k")],
            &RefuseUnusedWide,
            super::DmlMatchLayout {
                columns: vec![super::DmlMatchColumn {
                    before: 4,
                    update: Some(3),
                    insert: None,
                }],
                ..mor_test_layout()
            },
        )
        .expect("selected new value skips missing or refused old value");
        let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &expanded.op
        else {
            panic!("expected change-event expansion");
        };
        let target = expanded
            .output_columns
            .iter()
            .find(|column| column.name == "k")
            .unwrap();
        let expression = expand.events[0]
            .assignments
            .iter()
            .find(|assignment| assignment.output_column_id == target.column_id)
            .unwrap()
            .expr
            .unwrap();
        assert!(matches!(
            expanded
                .execution_props
                .scalar_arena
                .as_ref()
                .unwrap()
                .node(expression),
            crate::optimizer::scalar::ScalarNode::ColumnRef(crate::column_id::ColumnId(4))
        ));
    }
}

#[test]
fn ctas_keeps_constant_policy_across_move_handoffs() {
    let installation = installation![Value];

    use crate::compiler::{
        OptimizerWorkerCount, SqlAnalyzeRequest, SqlCompileControl, SqlCompileIntent, SqlCompiler,
        SqlOptimizeRequest, SqlPlannerTableSnapshot, SqlPlanningEnvironment, SqlSessionContext,
        SqlStatementInput,
    };
    let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let statistics = DmlStatisticsSnapshot::empty();
    let constant_policy = novarocks_constant_types::ConstantValidation::bounded(
        novarocks_constant_types::ConstantPolicy {
            max_rows: 73,
            ..crate::constant::test_constant_fixture()
        },
    );
    for (session_mode, sql) in [
        ("32", "SELECT 1 AS x"),
        ("ALLOW_THROW_EXCEPTION", "SELECT 1 AS x"),
        ("ERROR_IF_OVERFLOW", "SELECT 1 AS x"),
        (
            "32",
            "WITH SESSION sql_mode = 'ALLOW_THROW_EXCEPTION' SELECT 1 AS x",
        ),
        (
            "ALLOW_THROW_EXCEPTION",
            "WITH SESSION sql_mode = 32 SELECT 1 AS x",
        ),
        ("32", "SELECT x FROM (SELECT 1 AS x) s"),
        ("ALLOW_THROW_EXCEPTION", "SELECT x FROM (SELECT 1 AS x) s"),
        ("ALLOW_THROW_EXCEPTION", "SELECT 1 AS x UNION ALL SELECT 2"),
        (
            "ALLOW_THROW_EXCEPTION",
            "WITH s AS (SELECT 1 AS x) SELECT x FROM s",
        ),
    ] {
        let request = |intent| {
            let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
                SqlStatementInput::parsed_query(crate::compiler::test_query(sql)),
                intent,
                SqlSessionContext {
                    sql_semantics: crate::sql_mode::SqlSemanticSettings::default()
                        .with_sql_mode(crate::sql_mode::SqlMode::from_assignment(session_mode)),
                    current_catalog: None,
                    current_database: "default".into(),
                    optimizer_settings: SessionOptimizerSettings::default(),
                },
                SqlPlanningEnvironment::Distributed,
                &catalog,
                installation.metadata(),
                installation.clone(),
                None,
                constant_policy,
                SqlCompileControl::unbounded(),
            ))
            .unwrap()
            .into_pending()
            .unwrap();
            SqlOptimizeRequest::new(
                analyzed,
                &statistics,
                OptimizerWorkerCount::UNKNOWN,
                SqlCompileControl::unbounded(),
            )
        };
        let source =
            super::compile_ctas_source(request(SqlCompileIntent::Query), None, true).unwrap();
        assert_eq!(source.constant_policy, constant_policy);
        assert_eq!(source.output_columns().len(), 1);
    }
}

#[test]
fn ctas_definition_uses_original_names_and_ordinal_error_priority() {
    use crate::compiler::*;
    fn compile_with(
        sql: &str,
        aliases: Option<&[String]>,
        with_data: bool,
    ) -> Result<super::DmlCtasSourcePlan, SqlCompileError> {
        let installation = installation![Identity];

        let memory = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog = SqlPlannerTableSnapshot::new(&memory);
        let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(crate::compiler::test_query(sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "default".into(),
                optimizer_settings: Default::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &catalog,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            SqlCompileControl::unbounded(),
        ))?
        .into_pending()?;
        super::compile_ctas_source(
            SqlOptimizeRequest::new(
                analyzed,
                &DmlStatisticsSnapshot::empty(),
                OptimizerWorkerCount::UNKNOWN,
                SqlCompileControl::unbounded(),
            ),
            aliases,
            with_data,
        )
    }
    let compile = |sql: &str| compile_with(sql, None, true);
    use crate::analyze_error::AnalyzeErrorKind as K;
    let aliases = ["one".into(), "two".into()];
    for with_data in [true, false] {
        let source = compile_with("SELECT 1, 2", Some(&aliases), with_data).unwrap();
        let columns = source.output_columns();
        assert_eq!(columns[0].name, "one");
        assert_eq!(columns[1].name, "two");
        assert_eq!(
            columns[1].value_type.data_type(),
            &arrow::datatypes::DataType::Int32
        );
        let SqlCompileError::Analyze(error) =
            compile_with("SELECT 1", Some(&aliases), with_data).unwrap_err()
        else {
            panic!("Expected alias width error")
        };
        assert_eq!(error.kind(), K::MismatchedColumnAliases);
    }
    for (sql, expected) in [
        ("SELECT 1", K::MissingColumnName),
        ("SELECT 1 AS a, 2 AS A, 3", K::DuplicateColumnName),
        ("SELECT 1, 2 AS a, 3 AS A", K::MissingColumnName),
        ("VALUES (1)", K::MissingColumnName),
    ] {
        let SqlCompileError::Analyze(error) = compile(sql).unwrap_err() else {
            panic!("definition name failure lost its analyze category: {sql}");
        };
        assert_eq!(error.kind(), expected, "{sql}");
        assert!(error.span().is_some(), "real query span: {sql}");
    }
    let source = compile("SELECT ID FROM (SELECT 1 AS id) t").unwrap();
    assert_eq!(source.output_columns()[0].name, "ID");
    assert_eq!(
        source.output_columns()[0].value_type.data_type(),
        &arrow::datatypes::DataType::Int32
    );
    let lower = compile("SELECT id FROM (SELECT 1 AS id) t").unwrap();
    assert_eq!(lower.output_columns()[0].name, "id");
}

#[test]
fn m07_ctas_source_keeps_exact_producer_domains_until_target_admission() {
    let installation = installation![Json];

    // CTAS carries the selected SQL output domain into target admission.
    use crate::compiler::*;
    use novarocks_physical_plan::ResultValueDomain as Domain;
    for (sql, expected, width) in [
        ("select json_parse('{}') as v", Domain::Json, None),
        (
            "select cast('x' AS VARCHAR(8)) as v",
            Domain::Plain,
            Some(8),
        ),
        ("select X'AB' as v", Domain::Plain, None),
    ] {
        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let control = SqlCompileControl::unbounded();
        let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(crate::compiler::test_query(sql)),
            SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::Any,
            },
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "default".into(),
                optimizer_settings: Default::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control.clone(),
        ))
        .unwrap()
        .into_pending()
        .unwrap();
        let source = super::compile_ctas_source(
            SqlOptimizeRequest::new(
                analyzed,
                &DmlStatisticsSnapshot::empty(),
                OptimizerWorkerCount::UNKNOWN,
                control,
            ),
            None,
            true,
        )
        .unwrap();
        let columns = source.output_columns();
        assert_eq!(columns.len(), 1, "{sql}");
        assert_eq!(columns[0].domain, expected, "{sql}");
        if let Some(width) = width {
            use novarocks_scalar_types::{CharacterKind, CharacterType, ValueKind};
            assert_eq!(
                columns[0].value_type.value_type().kind(),
                &ValueKind::BoundedCharacter(
                    CharacterType::new(CharacterKind::Varchar, width).unwrap()
                ),
                "{sql}"
            );
        }
        assert_eq!(
            columns[0].value_type, source.optimized.output_columns[0].value_type,
            "the application projection must retain the actual complete SQL author: {sql}"
        );
        assert_eq!(
            columns[0].has_private_persistence_domain(),
            expected == Domain::Percentile
        );
        assert_eq!(
            source.has_private_output_domain(),
            expected == Domain::Percentile
        );
    }
}

#[test]
fn m07_ctas_complete_private_declaration_survives_unmarked_multi_column_source() {
    let installation = installation![Identity];

    use crate::compiler::*;
    use arrow::datatypes::{DataType as D, Field};
    use novarocks_catalog_types::schema::{ColumnDef, SqlType as T};
    use std::sync::Arc;
    for logical in [T::Object, T::Percentile] {
        let mut catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        crate::planning::catalog::register_test_connector_read_table(
            &mut catalog,
            "default",
            "t",
            vec![ColumnDef {
                name: "state".into(),
                data_type: D::List(Arc::new(Field::new("item", D::Binary, true))),
                nullable: true,
                write_default: None,
                logical_type: Some(T::Array(Box::new(logical))),
            }],
        )
        .unwrap();
        let snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let control = SqlCompileControl::unbounded();
        let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(crate::compiler::test_query(
                "select state, 1 as plain from t",
            )),
            SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::Any,
            },
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "default".into(),
                optimizer_settings: Default::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control.clone(),
        ))
        .unwrap()
        .into_pending()
        .unwrap();
        let source = super::compile_ctas_source(
            SqlOptimizeRequest::new(
                analyzed,
                &DmlStatisticsSnapshot::from_evidence([super::DmlStatisticsEvidence::Missing {
                    binding: crate::binding::SqlTableBindingId::new_for_test(1),
                    label: "test_catalog.test_db.test_table".into(),
                    reason: "fixture has no published statistics".into(),
                }]),
                OptimizerWorkerCount::UNKNOWN,
                control,
            ),
            None,
            true,
        )
        .unwrap();
        assert_eq!(source.output_columns().len(), 2);
        assert_eq!(
            source.output_columns()[0].domain,
            novarocks_physical_plan::ResultValueDomain::Plain
        );
        assert!(source.has_private_output_domain());
        let columns = source.output_columns();
        assert_eq!(
            columns[0].value_type,
            source.optimized.output_columns[0].value_type
        );
        assert!(columns[0].has_private_persistence_domain());
        assert!(!columns[1].has_private_persistence_domain());
        assert!(matches!(
            columns[0].value_type.value_type().kind(),
            novarocks_scalar_types::ValueKind::List(item)
                if matches!(item.kind(), novarocks_scalar_types::ValueKind::Nominal(
                    novarocks_scalar_types::ValueLogicalType::Object
                    | novarocks_scalar_types::ValueLogicalType::Percentile))
        ));
    }
}
#[test]
fn root_write_assignments_keep_independent_storage_widths_and_explicit_selection_boundary() {
    use super::ConnectorWriteInputBinding;
    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::FunctionValueType;
    let mut input = simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
    let first = &mut input.contract.target.fields[0];
    first.column.data_type = DataType::Binary;
    first.storage_type = Some(FunctionValueType::new(DataType::FixedSizeBinary(4), false));
    let mut second = first.clone();
    second.token = novarocks_connector_types::ConnectorWriteFieldToken::from_bytes([2; 32]);
    second.column.name = "copy".into();
    second.storage_type = Some(FunctionValueType::new(DataType::FixedSizeBinary(8), false));
    input.contract.target.fields.push(second);
    let input = DmlWritePlanInput(input);
    let assignments = input
        .root_write_assignments(&crate::compiler::SqlCompileControl::unbounded())
        .unwrap()
        .unwrap();
    assert_eq!(assignments.sites().len(), 2);
    for (ordinal, width) in [(0, 4), (1, 8)] {
        let site = &assignments.sites()[ordinal];
        assert_eq!(site.output_ordinal(), ordinal);
        assert_eq!(site.input().data_type(), &DataType::Binary);
        assert!(!site.input().nullable());
        assert_eq!(
            site.storage().unwrap().data_type(),
            &DataType::FixedSizeBinary(width)
        );
    }
    let mut repeated = input;
    repeated.0.input = ConnectorWriteInputBinding::OutputOrdinals(vec![0, 0]);
    assert!(
        repeated
            .root_write_assignments(&crate::compiler::SqlCompileControl::unbounded())
            .unwrap()
            .is_none()
    );
}
