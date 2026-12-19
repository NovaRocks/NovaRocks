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

//! Exercise individual rules on optimizer trees without running the complete pipeline.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::datatypes::{Field, Schema};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    CatalogName, ConnectorTableForeignKeyConstraint, ConnectorTableIdentity,
    ConnectorTablePlanningFacts, ConnectorTableUniqueConstraint,
};
use novarocks_resource_api::stop::StopSource;

use super::*;

use crate::analysis::{LiteralValue, OutputColumn};
use crate::optimizer::operator::{AggregateOutputLayout, LogicalAggregateOp};
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::{HashableLiteral, ScalarNode};
use crate::planner::table::TableDef;
use novarocks_catalog_types::schema::ColumnDef;

fn output_col(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn column_def(name: &str) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    }
}

fn scan_expr(table_name: &str, cols: &[(u32, &str)]) -> OptExpr {
    let columns = cols
        .iter()
        .map(|(_, name)| column_def(name))
        .collect::<Vec<_>>();
    let outputs = cols
        .iter()
        .map(|(id, name)| output_col(*id, name))
        .collect::<Vec<_>>();
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "default".to_string(),
        table: TableDef {
            name: table_name.to_string(),
            columns,
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: outputs,
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn col(arena: &mut ScalarArena, id: u32) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn empty_project(input: OptExpr) -> OptExpr {
    OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![],
            output_qualifier: None,
        }),
        vec![input],
    )
}

fn join_expr() -> OptExpr {
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: None,
        }),
        vec![
            scan_expr("left_t", &[(1, "left_key")]),
            scan_expr("right_t", &[(2, "right_key")]),
        ],
    )
}

fn aggregate_expr(input: OptExpr) -> OptExpr {
    OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![],
            vec![],
            AggregateOutputLayout::new(vec![], vec![]),
            vec![],
        )),
        vec![input],
    )
}

#[test]
fn prune_ukfk_join_pattern_matches_project_join_only() {
    let rule = PruneUkFkJoin;
    let project_join = empty_project(join_expr());
    let project_aggregate = empty_project(aggregate_expr(scan_expr("t", &[(1, "k")])));

    assert!(
        bind_tree(
            &rule.pattern(),
            &project_join,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(
        bind_tree(
            &rule.pattern(),
            &project_aggregate,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn eliminate_unique_aggregate_pattern_matches_project_aggregate_only() {
    let rule = EliminateUniqueAggregate;
    let project_aggregate = empty_project(aggregate_expr(scan_expr("t", &[(1, "k")])));
    let project_join = empty_project(join_expr());

    assert!(
        bind_tree(
            &rule.pattern(),
            &project_aggregate,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(
        bind_tree(
            &rule.pattern(),
            &project_join,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn project_referenced_side_rejects_cross_side_scalar_refs() {
    let mut arena = ScalarArena::new();
    let left = scan_expr("left_t", &[(1, "left_key")]);
    let right = scan_expr("right_t", &[(2, "right_key")]);
    let left_key = col(&mut arena, 1);
    let right_key = col(&mut arena, 2);
    let expr = arena.test_intern_operator(
        crate::common::BinOp::Add,
        left_key,
        right_key,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let items = vec![ScalarProjectItem {
        expr,
        output_name: "mixed".to_string(),
        output_column_id: ColumnId::new_for_test(10),
        expr_display: None,
    }];

    assert_eq!(
        project_referenced_side(&items, &left, &right, &arena).unwrap(),
        None
    );
}

#[test]
fn join_equality_pairs_accepts_nested_or_cast_column_refs() {
    let mut arena = ScalarArena::new();
    let left = scan_expr("left_t", &[(1, "left_key")]);
    let right = scan_expr("right_t", &[(2, "right_key")]);
    let left_key = col(&mut arena, 1);
    let right_key = col(&mut arena, 2);
    let nested_left = arena.intern(
        ScalarNode::Nested(left_key),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let cast_right = arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: right_key,
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let condition = arena.test_intern_operator(
        crate::common::BinOp::Eq,
        nested_left,
        cast_right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let join = LogicalJoinOp {
        naa_author: None,
        join_type: JoinKind::Inner,
        condition: Some(condition),
    };

    assert_eq!(
        join_equality_pairs(&join, &left, &right, &arena).unwrap(),
        vec![("left_key".to_string(), "right_key".to_string())]
    );
}

#[test]
fn ukfk_pairs_require_exact_selected_ordinary_equality_over_original_keys() {
    use novarocks_functions::{FunctionArgument, FunctionBindingRequest};
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

    let mut arena = ScalarArena::new();
    let left_ids = HashSet::from([ColumnId::new_for_test(1)]);
    let right_ids = HashSet::from([ColumnId::new_for_test(2)]);
    let left_names = HashMap::from([(ColumnId::new_for_test(1), "left_key".to_string())]);
    let right_names = HashMap::from([(ColumnId::new_for_test(2), "right_key".to_string())]);
    let control = crate::optimizer::test_optimizer_control();
    let catalog = sql_catalog![Value];
    for (operator, original_left, original_right, selected, accepted) in [
        (
            OperatorFunction::Equal,
            DataType::Int32,
            DataType::Int32,
            DataType::Int32,
            true,
        ),
        (
            OperatorFunction::Equal,
            DataType::Int32,
            DataType::Int64,
            DataType::Int64,
            true,
        ),
        (
            OperatorFunction::Equal,
            DataType::Int64,
            DataType::Int32,
            DataType::Int32,
            false,
        ),
        (
            OperatorFunction::Equal,
            DataType::Float64,
            DataType::Float64,
            DataType::Float64,
            false,
        ),
        (
            OperatorFunction::Identical,
            DataType::Int32,
            DataType::Int32,
            DataType::Int32,
            false,
        ),
    ] {
        let left = arena.intern(
            ScalarNode::ColumnRef(ColumnId::new_for_test(1)),
            FunctionValueType::new(original_left.clone(), true),
        );
        let right = arena.intern(
            ScalarNode::ColumnRef(ColumnId::new_for_test(2)),
            FunctionValueType::new(original_right, false),
        );
        let left = if original_left == selected {
            left
        } else {
            arena.intern(
                ScalarNode::Cast {
                    cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
                    child: left,
                    target: selected.clone(),
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                },
                FunctionValueType::new(selected, true),
            )
        };
        let args = [right, left];
        let arguments = args.map(|arg| FunctionArgument::Value {
            value_type: arena.value_type(arg).clone(),
            constant: None,
        });
        let binding = catalog
            .resolve_scalar_operator_binding(
                operator,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                control,
            )
            .expect("installed comparison for the fixture arguments");
        let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
            panic!("comparison has a scalar result");
        };
        let result = result.clone();
        let condition = arena.intern(
            ScalarNode::FunctionCall {
                name: operator.catalog_name().into(),
                args: args.into(),
                distinct: false,
                volatility: binding.semantics.volatility,
                binding: crate::binding::SqlFunctionBinding::from_plan(
                    crate::binding::PlanBindingAuthority::Optimizer(
                        crate::optimizer::BindingAuthority(()),
                    ),
                    binding,
                    DecimalOverflowPolicy::OutputNull,
                ),
            },
            result,
        );
        let mut pairs = Vec::new();
        let matched = collect_join_equality_pairs(
            &arena,
            condition,
            &left_ids,
            &right_ids,
            &left_names,
            &right_names,
            &mut pairs,
        );
        assert_eq!(
            matched.is_some(),
            accepted,
            "{operator:?} over {original_left:?}"
        );
        if accepted {
            assert_eq!(
                pairs,
                vec![("left_key".to_string(), "right_key".to_string())]
            );
        } else {
            assert!(pairs.is_empty());
        }
    }
}

#[test]
fn join_equality_pairs_keep_explicit_array_cast_boundaries_out_of_ukfk_proofs() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};
    let list_type = |item| {
        FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", item, true))),
            true,
        )
    };
    let target = list_type(DataType::Int32);
    let source = list_type(DataType::Utf8);
    let array_scan = |table: &str, id, name, ty: &FunctionValueType| {
        let mut expr = scan_expr(table, &[(id, name)]);
        let Operator::LogicalScan(scan) = &mut expr.op else {
            panic!("original scan fixture")
        };
        scan.table.columns[0].data_type = ty.data_type().clone();
        scan.table.columns[0].nullable = ty.nullable();
        scan.columns[0].value_type = ty.clone();
        expr
    };
    let left = array_scan("left_t", 1, "left_key", &target);
    let right = array_scan("right_t", 2, "right_key", &source);
    let mut arena = ScalarArena::new();
    let left_key = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(1)),
        target.clone(),
    );
    let right_key = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(2)),
        source.clone(),
    );
    for mode in [TrinoCastMode::Explicit, TrinoCastMode::Try] {
        let cast = arena.intern(
            ScalarNode::Cast {
                child: right_key,
                target: target.data_type().clone(),
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                cast_mode: Some(mode),
            },
            target.clone(),
        );
        let condition = arena.test_intern_operator(
            crate::common::BinOp::Eq,
            left_key,
            cast,
            DecimalOverflowPolicy::OutputNull,
        );
        let join = LogicalJoinOp {
            naa_author: None,
            join_type: JoinKind::LeftOuter,
            condition: Some(condition),
        };
        assert!(
            join_equality_pairs(&join, &left, &right, &arena)
                .unwrap()
                .is_empty(),
            "an explicit conversion cannot become a bare-key uniqueness proof"
        );
        let ScalarNode::Cast {
            child, cast_mode, ..
        } = arena.node(cast)
        else {
            panic!("original CAST remains in the condition")
        };
        assert_eq!(*child, right_key);
        assert_eq!(*cast_mode, Some(mode));
        assert_eq!(arena.value_type(cast), &target);
        assert_eq!(arena.value_type(right_key), &source);
    }
}

#[test]
fn eliminable_count_accepts_literal_count_args_without_materializing() {
    let mut arena = ScalarArena::new();
    let one = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(1))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let null = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Null)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Null, true),
    );

    let count_one = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9001),
        name: "count".to_string(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![one],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false),
        ),
    };
    let count_null = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9002),
        name: "count".to_string(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![null],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Null], false),
        ),
    };

    assert_eq!(
        eliminated_count_value(
            &count_one,
            &arena,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        eliminated_count_value(
            &count_null,
            &arena,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap(),
        Some(0)
    );
}

#[test]
fn eliminated_unique_aggregate_rewrites_count_output_ref_to_literal() {
    let mut arena = ScalarArena::new();
    let count_output = ColumnId::new_for_test(9001);
    let count_ref = arena.intern(
        ScalarNode::ColumnRef(count_output),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let item = ScalarProjectItem {
        expr: count_ref,
        output_name: "cnt".to_string(),
        output_column_id: ColumnId::new_for_test(9002),
        expr_display: None,
    };
    let eliminated_outputs = HashMap::from([(count_output, 1)]);

    let rewritten = rewrite_eliminated_aggregate_project_item(
        item,
        &eliminated_outputs,
        &mut arena,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
    .expect("count output reference should be rewritten");

    assert_eq!(selected_count_output(&arena, rewritten.expr), 1);
}

fn selected_count_output(arena: &ScalarArena, expr: ScalarId) -> i64 {
    assert_eq!(
        arena.value_type(expr),
        &novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false)
    );
    match arena.node(expr) {
        ScalarNode::Constant(value) => value.try_i64().unwrap().unwrap(),
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))) => *value,
        _ => panic!("expected integer count output"),
    }
}

fn selected_count_elimination_fixture(
    unique: bool,
) -> (OptExpr, std::rc::Rc<std::cell::RefCell<ScalarArena>>) {
    use arrow::array::{Array, Int64Array};
    use novarocks_functions::ConstantPool;
    use novarocks_scalar_types::{CompilePhase, FunctionValueType};

    let control = crate::optimizer::test_optimizer_control();
    let ty = FunctionValueType::new(DataType::Int64, true);
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("count.source").unwrap()),
        ty.clone(),
        Int64Array::from(vec![Some(7), None]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        control,
    )
    .unwrap();
    let mut arena = ScalarArena::new();
    let mut specs = Vec::new();
    let mut outputs = Vec::new();
    let mut items = Vec::new();
    for (ordinal, output_id) in [(1, 9001), (0, 9002)] {
        let argument = arena
            .intern_observed(
                ScalarNode::Constant(pool.value(ordinal).unwrap()),
                ty.clone(),
                control,
            )
            .unwrap();
        specs.push(ScalarAggregateSpec {
            output_column_id: ColumnId::new_for_test(output_id),
            name: "count".to_owned(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![argument],
                vec![],
                crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false),
            ),
        });
        outputs.push(output_col(output_id, "count.result"));
        items.push(ScalarProjectItem {
            expr: col(&mut arena, output_id),
            output_name: format!("count_{ordinal}"),
            output_column_id: ColumnId::new_for_test(output_id + 100),
            expr_display: None,
        });
    }
    let group = col(&mut arena, 1);
    let mut input = scan_expr("unique_source", &[(1, "source_key")]);
    if unique {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "source_key",
            DataType::Int64,
            false,
        )]));
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            StopSource::new().view(),
            4096,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let facts = ConnectorTablePlanningFacts::try_new(
            &schema,
            vec![],
            vec![ConnectorTableUniqueConstraint::new(vec![0])],
            vec![],
            vec![],
            context.max_total_payload_bytes(),
        )
        .unwrap();
        let Operator::LogicalScan(scan) = &mut input.op else {
            unreachable!()
        };
        let ScanSource::Sql(source) = scan.table.source.clone();
        scan.table.source = ScanSource::Sql(source.with_ukfk_facts(
            SqlUkFkTableFacts::from_connector_planning_facts(&schema, &facts),
        ));
    }
    let layout = AggregateOutputLayout::new(vec![output_col(1, "source_key")], outputs.clone());
    let aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![group],
            specs,
            layout,
            outputs,
        )),
        vec![input],
    );
    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        vec![aggregate],
    );
    (project, std::rc::Rc::new(std::cell::RefCell::new(arena)))
}

fn count_rewrite_context<'a>(
    arena: std::rc::Rc<std::cell::RefCell<ScalarArena>>,
    control: &'a dyn novarocks_scalar_types::PureCompileControl,
) -> RewriteContext<'a> {
    let mut ctx = RewriteContext::new(
        crate::optimizer::rewrite::context::RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings {
            enable_eliminate_agg: true,
            ..Default::default()
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        control,
    );
    ctx.set_scalar_arena(arena);
    ctx
}

#[test]
fn unique_count_elimination_preserves_selected_null_zero_and_nonnull_one() {
    let (project, arena) = selected_count_elimination_fixture(true);
    let mut ctx = count_rewrite_context(arena.clone(), crate::optimizer::test_optimizer_control());
    let RewriteResult::Changed(rewritten) =
        EliminateUniqueAggregate.apply(project, &mut ctx).unwrap()
    else {
        panic!("real unique-key proof should eliminate counts")
    };
    assert!(matches!(rewritten.children[0].op, Operator::LogicalScan(_)));
    let Operator::LogicalProject(project) = rewritten.op else {
        unreachable!()
    };
    let arena = arena.borrow();
    assert_eq!(selected_count_output(&arena, project.items[0].expr), 0);
    assert_eq!(selected_count_output(&arena, project.items[1].expr), 1);
    drop(arena);

    let (project, arena) = selected_count_elimination_fixture(false);
    let nodes = arena.borrow().node_count();
    let mut ctx = count_rewrite_context(arena.clone(), crate::optimizer::test_optimizer_control());
    assert!(matches!(
        EliminateUniqueAggregate.apply(project, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
    assert_eq!(arena.borrow().node_count(), nodes);
}

#[test]
fn unique_count_elimination_refuses_same_spelling_foreign_binding_or_overload() {
    for foreign_overload in [false, true] {
        let (mut project, arena) = selected_count_elimination_fixture(true);
        let Operator::LogicalAggregate(aggregate) = &mut project.children[0].op else {
            unreachable!()
        };
        let spec = &mut aggregate.aggregates[0];
        let mut foreign = spec.source.binding().resolved().clone();
        if foreign_overload {
            foreign.selected.overload = novarocks_functions::FunctionOverloadId::try_new(
                "foreign.aggregate/count/derived-v1",
            )
            .unwrap();
        } else {
            foreign.function_id =
                novarocks_functions::FunctionId::try_new("foreign.aggregate/count/v1").unwrap();
        }
        spec.source = crate::binding::AggregateArgumentSource::uncertified(
            spec.source.arguments().to_vec(),
            spec.source.order_by().to_vec(),
            crate::binding::SqlFunctionBinding::from_plan(
                crate::binding::PlanBindingAuthority::Optimizer(
                    crate::optimizer::BindingAuthority(()),
                ),
                foreign,
                spec.source.binding().decimal_overflow_policy(),
            ),
        );
        let direct = arena.borrow_mut().intern(
            ScalarNode::AggregateCall {
                occurrence: None,
                filter: None,
                name: spec.name.clone(),
                args: spec.source.arguments().to_vec(),
                distinct: false,
                order_by: vec![],
                resolved: spec.source.binding().clone(),
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        );
        let nodes = arena.borrow().node_count();
        assert!(
            rewrite_eliminated_aggregate_expr(
                &mut arena.borrow_mut(),
                direct,
                &HashMap::new(),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap()
            .is_none()
        );
        let mut ctx =
            count_rewrite_context(arena.clone(), crate::optimizer::test_optimizer_control());
        assert!(matches!(
            EliminateUniqueAggregate.apply(project, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
        assert_eq!(arena.borrow().node_count(), nodes);
    }
}

#[test]
fn direct_count_null_rewrite_and_original_control_failure_do_not_publish_replacement() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::Mutex;
    #[derive(Default)]
    struct Control {
        trace: Mutex<Vec<u32>>,
        refuse: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            trace.push(units);
            match self.refuse.clone() {
                Some((at, cause)) if trace.len() == at + 1 => Err(cause),
                _ => Ok(()),
            }
        }
    }
    let (project, arena) = selected_count_elimination_fixture(true);
    let Operator::LogicalAggregate(aggregate) = &project.children[0].op else {
        unreachable!()
    };
    let spec = &aggregate.aggregates[0];
    let direct = arena.borrow_mut().intern(
        ScalarNode::AggregateCall {
            occurrence: None,
            filter: None,
            name: spec.name.clone(),
            args: spec.source.arguments().to_vec(),
            distinct: false,
            order_by: vec![],
            resolved: spec.source.binding().clone(),
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let baseline = Control::default();
    let mut baseline_arena = arena.borrow().clone();
    let rewritten =
        rewrite_eliminated_aggregate_expr(&mut baseline_arena, direct, &HashMap::new(), &baseline)
            .unwrap()
            .unwrap();
    assert_eq!(selected_count_output(&baseline_arena, rewritten), 0);
    let trace = baseline.trace.into_inner().unwrap();
    for at in 0..trace.len() {
        for (cause, expected) in [
            (CompileControlError::Cancelled, SqlCompileError::Cancelled),
            (
                CompileControlError::DeadlineExceeded,
                SqlCompileError::DeadlineExceeded,
            ),
            (
                CompileControlError::ResourceExhausted,
                SqlCompileError::ResourceExhausted,
            ),
        ] {
            let control = Control {
                refuse: Some((at, cause)),
                ..Default::default()
            };
            let mut actual_arena = arena.borrow().clone();
            let nodes = actual_arena.node_count();
            assert_eq!(
                rewrite_eliminated_aggregate_expr(
                    &mut actual_arena,
                    direct,
                    &HashMap::new(),
                    &control,
                )
                .unwrap_err(),
                expected
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            assert_eq!(actual_arena.node_count(), nodes);
        }
    }
}

#[test]
fn sqlx2_ukfk_facts_match_connector_constraints() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "customer_id",
        DataType::Int64,
        false,
    )]));
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(1),
        StopSource::new().view(),
        4_096,
        4_096,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("valid connector context");
    let planning_facts = ConnectorTablePlanningFacts::try_new(
        &schema,
        vec![],
        vec![ConnectorTableUniqueConstraint::new(vec![0])],
        vec![ConnectorTableForeignKeyConstraint::new(
            vec![0],
            ConnectorTableIdentity {
                catalog_name: CatalogName::parse("iceberg").expect("valid catalog name"),
                namespace: Arc::from("sales"),
                table: Arc::from("customers"),
            },
            vec![Arc::from("id")],
        )],
        vec![],
        context.max_total_payload_bytes(),
    )
    .expect("valid typed planning facts");
    let facts = SqlUkFkTableFacts::from_connector_planning_facts(&schema, &planning_facts);

    assert!(facts.has_unique_key(&["CUSTOMER_ID".to_string()]));
    assert!(facts.has_matching_foreign_key(
        &["customer_id".to_string()],
        "customers",
        Some("c"),
        &["id".to_string()],
    ));
    assert!(!facts.has_matching_foreign_key(
        &["customer_id".to_string()],
        "orders",
        None,
        &["id".to_string()],
    ));
}
