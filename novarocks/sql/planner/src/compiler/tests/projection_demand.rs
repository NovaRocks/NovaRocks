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

//! Real SQL bindings preserve selected row errors and whole-invocation Data.
use super::super::*;
use crate::optimizer::{OptimizedOperatorNode, operator::Operator, scalar::ScalarNode};
use arrow::datatypes::DataType;
use novarocks_functions::PureKernelAbi;
use novarocks_scalar_types::{FunctionIntrinsicRowError, OperatorFunction, TrinoCastMode};

fn compile(sql: &str) -> SqlOptimizedOutput {
    compile_with_id_type(sql, DataType::Int64)
}

fn compile_with_id_type(sql: &str, id_type: DataType) -> SqlOptimizedOutput {
    let installation = installation![Collection, Value, Json];

    let source = crate::planner::table::test_sql_scan_source(
        crate::planner::table::SqlScanKind::ConnectorRead,
    );
    let crate::planner::table::ScanSource::Sql(scan) = &source;
    let statistics = crate::planning::dml::DmlStatisticsSnapshot::from_evidence([
        crate::planning::dml::DmlStatisticsEvidence::Missing {
            binding: scan.binding,
            label: format!(
                "{}.{}.{}",
                scan.table.catalog, scan.table.namespace, scan.table.table
            ),
            reason: "test fixture has no published statistics".into(),
        },
    ]);
    let mut catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
    catalog.create_database("db").unwrap();
    catalog
        .register(
            "db",
            crate::planner::table::TableDef {
                name: "t".into(),
                columns: ["id", "n"]
                    .into_iter()
                    .map(|name| novarocks_catalog_types::schema::ColumnDef {
                        name: name.into(),
                        data_type: if name == "id" {
                            id_type.clone()
                        } else {
                            DataType::Int64
                        },
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    })
                    .collect(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source,
            },
        )
        .unwrap();
    let snapshot = SqlPlannerTableSnapshot::new(&catalog);
    let control = SqlCompileControl::unbounded();
    let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
        SqlStatementInput::parsed_query(crate::compiler::test_query(sql)),
        SqlCompileIntent::Query,
        SqlSessionContext {
            sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
            current_catalog: None,
            current_database: "db".into(),
            optimizer_settings: SessionOptimizerSettings {
                enable_materialized_view_rewrite: Some(false),
                enable_common_subexpr_reuse: Some(false),
                ..SessionOptimizerSettings::default()
            },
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
    SqlCompiler::optimize(SqlOptimizeRequest::new(
        analyzed,
        &statistics,
        OptimizerWorkerCount::UNKNOWN,
        control,
    ))
    .unwrap()
    .into_optimized_output()
    .unwrap()
}

fn json_row_error_project(node: &OptimizedOperatorNode) -> bool {
    let Operator::PhysicalProject(project) = &node.op else {
        return false;
    };
    let arena = node.execution_props.scalar_arena.as_ref().unwrap();
    project.items.iter().any(|item| {
        let ScalarNode::FunctionCall { binding, .. } = arena.node(item.expr) else {
            return false;
        };
        if binding.function_id.as_str() != "builtin.scalar/__json_object_null/v1" {
            return false;
        }
        assert!(!binding.declared_scalar_invocation_data);
        assert_eq!(
            binding.semantics.intrinsic_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
        assert_eq!(
            binding.admitted_execution_abi,
            Some(PureKernelAbi::ScalarV1)
        );
        let effects = arena.effects(item.expr).expression;
        assert!(effects.may_raise_row_error);
        assert!(!effects.may_raise_invocation_data);
        assert_eq!(arena.data_type(item.expr), &DataType::LargeBinary);
        true
    })
}
fn subtree_has_json_row_error(node: &OptimizedOperatorNode) -> bool {
    json_row_error_project(node) || node.children.iter().any(subtree_has_json_row_error)
}
fn invocation_data_project(node: &OptimizedOperatorNode) -> bool {
    let Operator::PhysicalProject(project) = &node.op else {
        return false;
    };
    let arena = node.execution_props.scalar_arena.as_ref().unwrap();
    project.items.iter().any(|item| {
        matches!(
            arena.node(item.expr),
            ScalarNode::FunctionCall { binding, .. }
                if binding.function_id.as_str() == "builtin.scalar/__array_struct_subfield/v1"
                    && binding.admitted_execution_abi == Some(PureKernelAbi::ScalarInvocationV1)
                    && arena.effects(item.expr).expression.may_raise_invocation_data
        )
    })
}

fn subtree_has_invocation_data(node: &OptimizedOperatorNode) -> bool {
    invocation_data_project(node) || node.children.iter().any(subtree_has_invocation_data)
}

#[test]
fn scalar_invocation_data_follows_projection_demand() {
    let sql = "SELECT id FROM (SELECT id, __array_struct_subfield(ARRAY[CAST(ROW(n) AS ROW(field_value bigint))], 'field_value') AS unused_error FROM t) s WHERE id = 2 ORDER BY id";
    assert!(!subtree_has_invocation_data(&compile(sql).optimized_tree));
    let demanded = sql.replacen("SELECT id FROM", "SELECT id, unused_error FROM", 1);
    assert!(subtree_has_invocation_data(
        &compile(&demanded).optimized_tree
    ));
}

#[test]
fn c16_p1_json_object_real_sql_pruning_and_filter_rules_preserve_selected_row_error_for_compiled() {
    {
        for filtered in [false, true] {
            let suffix = if filtered {
                "WHERE id = 2 ORDER BY id"
            } else {
                "ORDER BY id"
            };
            let sql = format!(
                "SELECT id FROM (SELECT id, JSON_OBJECT(KEY IF(id = 2, NULL, CAST(n AS VARCHAR)) VALUE n RETURNING JSON) AS unused_error FROM t) s {suffix}"
            );
            let output = compile(&sql);
            assert!(!subtree_has_json_row_error(&output.optimized_tree));
            let demanded = sql.replacen("SELECT id FROM", "SELECT id, unused_error FROM", 1);
            assert!(subtree_has_json_row_error(
                &compile(&demanded).optimized_tree
            ));
        }
    }
}

#[test]
fn c16_p1_json_object_nested_index_keeps_accurate_types_and_row_error_for_compiled() {
    fn check(node: &OptimizedOperatorNode) -> usize {
        let mut count = 0;
        if let Operator::PhysicalProject(project) = &node.op {
            let arena = node.execution_props.scalar_arena.as_ref().unwrap();
            for item in &project.items {
                let ScalarNode::FunctionCall { binding, args, .. } = arena.node(item.expr) else {
                    continue;
                };
                if binding.function_id.as_str() != "builtin.scalar/__json_object_null/v1" {
                    continue;
                }
                assert!(json_row_error_project(node));
                let ScalarNode::FunctionCall {
                    binding,
                    args: key_access,
                    ..
                } = arena.node(args[0])
                else {
                    panic!("nested key's actual bound access");
                };
                assert_eq!(
                    binding.function_id.as_str(),
                    OperatorFunction::ArraySubscript.function_id_text()
                );
                assert_eq!(key_access.len(), 2);
                assert_eq!(arena.data_type(args[0]), &DataType::Utf8View);
                let ScalarNode::FunctionCall {
                    binding,
                    args: access,
                    ..
                } = arena.node(key_access[0])
                else {
                    panic!("nested key's actual inner array access");
                };
                assert_eq!(
                    binding.function_id.as_str(),
                    OperatorFunction::ArraySubscript.function_id_text()
                );
                assert_eq!(access.len(), 2);
                let inner = DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                    "item",
                    DataType::Utf8View,
                    true,
                )));
                assert_eq!(arena.data_type(key_access[0]), &inner);
                assert!(arena.nullable(args[0]));
                assert_eq!(
                    arena.data_type(access[0]),
                    &DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                        "item", inner, true
                    )))
                );
                assert_eq!(arena.data_type(access[1]), &DataType::Int64);
                assert!(arena.nullable(access[1]));
                let ScalarNode::Cast {
                    child: conditional,
                    target,
                    cast_mode,
                    ..
                } = arena.node(access[1])
                else {
                    panic!("expected widening of the original IF index");
                };
                assert_eq!(target, &DataType::Int64);
                assert_eq!(*cast_mode, Some(TrinoCastMode::Implicit));
                assert_eq!(arena.data_type(*conditional), &DataType::Int32);
                assert!(arena.nullable(*conditional));
                let ScalarNode::FunctionCall {
                    binding,
                    args: branches,
                    ..
                } = arena.node(*conditional)
                else {
                    panic!("primitive IF source");
                };
                assert_eq!(binding.function_id.as_str(), "builtin.scalar/if/v1");
                assert_eq!(branches.len(), 3);
                assert_eq!(arena.data_type(branches[0]), &DataType::Boolean);
                for (branch, nullable) in branches[1..].iter().zip([true, false]) {
                    assert_eq!(arena.data_type(*branch), &DataType::Int32);
                    assert_eq!(arena.nullable(*branch), nullable);
                }
                count += 1;
            }
        }
        count + node.children.iter().map(check).sum::<usize>()
    }
    {
        for filtered in [false, true] {
            let suffix = if filtered {
                "WHERE id = 2 ORDER BY id"
            } else {
                "ORDER BY id"
            };
            let sql = format!(
                "SELECT id FROM (SELECT id, JSON_OBJECT(KEY ARRAY[ARRAY[CAST(id AS VARCHAR), CAST(n AS VARCHAR)]][IF(id = 2, NULL, 1)][1] VALUE n RETURNING JSON) AS unused_error FROM t) s {suffix}"
            );
            let output = compile_with_id_type(&sql, DataType::Int32);
            assert_eq!(check(&output.optimized_tree), 0);
            let demanded = sql.replacen("SELECT id FROM", "SELECT id, unused_error FROM", 1);
            let output = compile_with_id_type(&demanded, DataType::Int32);
            assert_eq!(check(&output.optimized_tree), 1);
        }
    }
}
