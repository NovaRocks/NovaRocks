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

//! Check original window requests against the private source journal.

use super::super::contract_lowering::original_emission_test_observer::OriginalWindowEmission;
use super::super::{
    contract_lowering::tests::window_table::{
        finish, integer, observe_window_emission, policy, window_fixture, window_source,
    },
    lowered_draft::SqlSourceJournalError,
};
use super::*;
use crate::{
    analysis::{ExprKind as SqlExprKind, SortItem, TypedExpr},
    compiler::SqlAuthoredPhysicalPlan,
};
use arrow::array::{Array, Int64Array};
use arrow::datatypes::DataType;
use novarocks_constant_types::ConstantPool;
use novarocks_scalar_types::{PureCompileControl, WindowFrameExclusion, WindowFrameUnits};
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(at <= stop, "callback after first refusal");
        }
        trace.push((phase, units));
        match self.refusal.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}
fn loan<'a>(owner: &'a SqlAuthoredPhysicalPlan) -> CheckedWindowLogicalSourceEntry<'a> {
    let (fragment, node, site, source) = window_source(owner);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let entry = owner
        .checked_window_source_observed(fragment, node, site, source, &mut work)
        .unwrap();
    work.finish().unwrap();
    entry
}
fn run<'a>(
    entry: &CheckedWindowLogicalSourceEntry<'a>,
    control: &dyn PureCompileControl,
) -> Result<AuthoredPhysicalWindowRequest<'a>, PhysicalWindowRequestError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result = author_physical_window_request_from_journal_observed(entry, &mut work);
    if matches!(&result, Err(PhysicalWindowRequestError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}
fn run_emission<'source>(
    emission: &OriginalWindowEmission<'source>,
    control: &dyn PureCompileControl,
) -> Result<AuthoredPhysicalWindowRequest<'source>, PhysicalWindowRequestError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result = author_window_request_from_emission_for_test(emission, &mut work);
    if matches!(&result, Err(PhysicalWindowRequestError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}
fn all_emission_prefixes(emission: &OriginalWindowEmission<'_>) {
    let baseline = Control::default();
    assert!(run_emission(emission, &baseline).is_ok());
    let expected = baseline.trace.into_inner().unwrap();
    assert!(expected.len() >= 2);
    for at in 0..expected.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                trace: Default::default(),
                refusal: Some((at, cause.clone())),
            };
            assert!(
                matches!(run_emission(emission, &control), Err(PhysicalWindowRequestError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), expected[..=at]);
        }
    }
}
fn all_prefixes(entry: &CheckedWindowLogicalSourceEntry<'_>, success: bool) {
    let baseline = Control::default();
    assert_eq!(run(entry, &baseline).is_ok(), success);
    let expected = baseline.trace.into_inner().unwrap();
    assert!(expected.len() >= 2);
    for at in 0..expected.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                trace: Default::default(),
                refusal: Some((at, cause.clone())),
            };
            assert!(
                matches!(run(entry, &control), Err(PhysicalWindowRequestError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), expected[..=at]);
        }
    }
}
fn constant(argument: &FunctionArgument) -> Option<&novarocks_constant_types::ConstantValue> {
    match argument {
        FunctionArgument::Value { constant, .. } => constant.as_ref(),
        _ => panic!("Value source"),
    }
}

#[test]
fn real_sql_window_journal_borrows_original_box_selection_constraint_and_policies() {
    for (sql, count) in [
        (
            "SELECT ROW_NUMBER() OVER (ORDER BY order_key) FROM orders",
            0,
        ),
        ("SELECT RANK() OVER (ORDER BY order_key) FROM orders", 0),
        (
            "SELECT LEAD(order_key, 2, 7) OVER (ORDER BY order_key) FROM orders",
            3,
        ),
        ("SELECT NTILE(3) OVER (ORDER BY order_key) FROM orders", 1),
        (
            "SELECT MIN(order_key) OVER (ORDER BY order_key ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM orders",
            1,
        ),
    ] {
        let owner = crate::compiler::compile_authored_aggregate_for_test(
            installed![Window, Aggregate],
            sql,
        );
        let entry = loan(&owner);
        let canonical = entry.canonical_operational();
        let actual = run(&entry, &Control::default()).unwrap();
        assert!(std::ptr::eq(actual.source(), entry.source()));
        assert!(std::ptr::eq(
            actual.request().arguments,
            canonical.request().arguments
        ));
        assert!(Arc::ptr_eq(actual.selected(), canonical.selected()));
        assert_eq!(actual.request().logical_argument_count, count);
        assert!(actual.request().expected_result_type.is_none());
        assert!(entry.captured().request().expected_result_type.is_some());
        assert_eq!(
            actual.captured_decimal_overflow_policy(),
            Some(entry.captured().binding().decimal_overflow_policy())
        );
        assert_eq!(
            actual.captured_constant_policy(),
            Some(entry.captured().constant_policy())
        );
        if sql.contains("LEAD") {
            assert!(constant(&actual.request().arguments[0]).is_none());
        }
    }
}

#[test]
fn partitioned_window_keeps_local_ordering_after_pruning_the_first_call() {
    // Removing the unused window changes the ordering required from the
    // child. A new ordering on that child must preserve its distribution.
    for function in [
        "ROW_NUMBER() OVER (PARTITION BY order_key ORDER BY order_key+1)",
        "MIN(order_key) OVER (PARTITION BY order_key ORDER BY order_key+1 RANGE 1 PRECEDING)",
    ] {
        let sql = format!(
            "SELECT 1 FROM (SELECT COUNT(*) OVER (PARTITION BY order_key) AS unused,
             {function} AS rn FROM orders) t WHERE rn <= 2"
        );
        let owner = crate::compiler::compile_authored_aggregate_for_test(
            installed![Aggregate, Window, Numeric, Conversion, Value],
            &sql,
        );
        let entry = loan(&owner);
        run(&entry, &Control::default()).unwrap();
    }
}

#[test]
fn window_journal_keeps_projected_inputs_and_original_callback_positions() {
    use novarocks_expression_types::RootScope;
    use novarocks_physical_plan::{NodeKind, ValueOrigin, window_frame_roots};

    let owner = crate::compiler::compile_authored_aggregate_for_test(
        installed![Window, Aggregate, Numeric, Conversion, Value],
        "SELECT array_agg(order_key + 1 ORDER BY order_key + 2) OVER w,
             reduce_agg(order_key + 3, BIGINT '0', (s,v)->s+v, (a,b)->a+b) OVER w
         FROM orders WINDOW w AS (ORDER BY order_key ROWS (order_key + 4) PRECEDING)",
    );
    let (fragment, node, _, _) = window_source(&owner);
    let NodeKind::Window(window) = &node.kind else {
        unreachable!()
    };
    let unit = node.expressions.as_ref().unwrap();
    let input = |ordinal| {
        let root = unit.root(ordinal).unwrap();
        assert_eq!(root.scope, RootScope::Port(0));
        unit.definition(root.definition)
            .unwrap()
            .kind
            .input_value()
            .expect("projected column")
    };
    let [array, reduce] = window.calls.as_ref() else {
        panic!("expected both calls in one window")
    };
    assert_ne!(input(array.arguments[0]), input(array.order_by[0].expr));
    input(reduce.arguments[0]);
    // FoldConstant is disabled in this fixture. Trace the typed initial
    // expression through any gather back to the Project that evaluated it.
    let mut producer = fragment;
    let mut initial = input(reduce.arguments[1]);
    while let ValueOrigin::ExchangeImport { edge, source_value } =
        producer.values()[&initial].origin
    {
        let edge = &owner.plan().edges()[&edge];
        assert!(
            edge.destination
                .receive_mapping
                .contains(&(source_value, initial))
        );
        producer = &owner.plan().fragments()[&edge.source.fragment];
        initial = source_value;
    }
    let ValueOrigin::Expr {
        node: project,
        root,
    } = producer.values()[&initial].origin
    else {
        panic!("expected a projected initial expression")
    };
    let NodeKind::Project { expressions } = &producer.nodes()[&project].kind else {
        panic!("initial state producer must be a Project")
    };
    assert!(expressions.contains(&(root, initial)));
    let definition = producer.root_expression(project, root).unwrap();
    assert_eq!(definition.ty.data_type(), &DataType::Int64);
    assert!(definition.kind.input_value().is_none());
    for position in [2, 3] {
        assert_eq!(
            unit.root(reduce.arguments[position]).unwrap().scope,
            RootScope::AggregateCallback(position as u32)
        );
    }
    let distance = |call: &WindowCallSpec| {
        input(
            window_frame_roots(call.frame.as_ref().unwrap())
                .next()
                .unwrap(),
        )
    };
    assert_eq!(distance(array), distance(reduce));
}

#[test]
fn window_journal_frame_projections_follow_the_call_without_changing_its_arguments() {
    use novarocks_physical_plan::{WindowFrameExclusion, window_frame_roots};
    for (sql, expected, exclusion) in [
        (
            "SELECT MIN(order_key) OVER (ORDER BY order_key GROUPS BETWEEN order_key PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM orders",
            2,
            WindowFrameExclusion::CurrentRow,
        ),
        (
            "SELECT MIN(order_key) OVER (ORDER BY order_key+1 RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING EXCLUDE GROUP) FROM orders",
            4,
            WindowFrameExclusion::Group,
        ),
        (
            "SELECT MIN(order_key) OVER (ORDER BY order_key DESC RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) FROM orders",
            2,
            WindowFrameExclusion::Ties,
        ),
    ] {
        let owner = crate::compiler::compile_authored_aggregate_for_test(
            installed![Aggregate, Window, Numeric, Conversion],
            sql,
        );
        let entry = loan(&owner);
        let actual = run(&entry, &Control::default()).unwrap();
        let source = entry.source();
        assert_eq!(actual.request().arguments.len(), 1);
        let frame = source.frame.as_ref().unwrap();
        assert_eq!(frame.exclusion, exclusion);
        assert_eq!(actual.window.frame(), Some(&frame.shape()));
        let roots = window_frame_roots(frame).collect::<Vec<_>>();
        assert_eq!(roots.len(), expected);
        for (i, root) in roots.into_iter().enumerate() {
            assert_eq!(root.get(), source.arguments[0].get() + 1 + i as u32);
        }
    }
}

#[test]
fn window_journal_nonzero_cv_and_order_share_original_pool_and_frame_author() {
    let ty = FunctionValueType::new(DataType::Int64, false);
    let root = Arc::new(ty.try_to_field("window.original").unwrap());
    let pool = ConstantPool::try_new(
        root.clone(),
        ty.clone(),
        Int64Array::from(vec![999, 7, 41]).to_data(),
        policy(),
        CompilePhase::Validate,
        &Control::default(),
    )
    .unwrap();
    let value = |ordinal| TypedExpr {
        kind: SqlExprKind::Constant(pool.value(ordinal).unwrap()),
        value_type: ty.clone(),
    };
    let (plan, _) = window_fixture(
        vec![value(1)],
        vec![SortItem {
            expr: value(2),
            asc: false,
            nulls_first: true,
        }],
    );
    let control = Control::default();
    let mut seen = 0;
    let result = observe_window_emission(&plan, &control, |entry, _| {
        seen += 1;
        let authored = run_emission(&entry, &control).unwrap();
        assert!(std::ptr::eq(authored.source(), entry.source()));
        assert!(std::ptr::eq(
            authored.request().arguments,
            entry.canonical().request().arguments
        ));
        assert!(Arc::ptr_eq(
            authored.selected(),
            entry.canonical().selected()
        ));
        assert_eq!(
            authored.captured_decimal_overflow_policy(),
            Some(entry.captured().binding().decimal_overflow_policy())
        );
        assert_eq!(
            authored.captured_constant_policy(),
            Some(entry.captured().constant_policy())
        );
        assert_eq!(authored.request().logical_argument_count, 1);
        assert_eq!(authored.request().arguments.len(), 2);
        for (index, ordinal, expected) in [(0, 1, 7), (1, 2, 41)] {
            let actual = constant(&authored.request().arguments[index]).unwrap();
            let original = constant(&entry.captured().request().arguments[index]).unwrap();
            assert_eq!(actual.ordinal(), ordinal);
            assert_eq!(actual.value_type(), &ty);
            assert_eq!(actual.try_i64().unwrap(), Some(expected));
            assert!(Arc::ptr_eq(actual.pool().array(), pool.array()));
            assert!(Arc::ptr_eq(actual.pool().field_ref(), &root));
            assert_eq!(
                actual.pool().backing_identity(),
                original.pool().backing_identity()
            );
        }
        let options = authored.aggregate.as_ref().unwrap();
        assert_eq!(options.phase, AggregateKernelPhase::Single);
        assert_eq!(
            options.order_keys.as_ref(),
            &[AggregateOrderKey {
                ascending: false,
                nulls_first: true
            }]
        );
        assert_eq!(
            authored.window.frame(),
            Some(&novarocks_scalar_types::WindowFrame {
                units: WindowFrameUnits::Rows,
                start: novarocks_scalar_types::WindowBound::Preceding(()),
                end: novarocks_scalar_types::WindowBound::CurrentRow,
                exclusion: WindowFrameExclusion::NoOthers
            })
        );
        assert!(!authored.window.ignore_nulls());
        all_emission_prefixes(&entry);
        Ok(())
    });
    assert_eq!(seen, 1);
    result.unwrap();
}

#[test]
fn window_journal_computed_none_and_original_typed_null_remain_distinct() {
    let computed = TypedExpr {
        kind: SqlExprKind::Cast {
            cast_mode: None,
            expr: novarocks_sql_parser::ast::AstBox::new(integer(7)),
            target: DataType::Int64,
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        value_type: FunctionValueType::new(DataType::Int64, false),
    };
    for (argument, is_null) in [
        (computed, false),
        (
            TypedExpr {
                kind: SqlExprKind::Literal(crate::analysis::LiteralValue::Null),
                value_type: FunctionValueType::new(DataType::Int64, true),
            },
            true,
        ),
    ] {
        let (plan, _) = window_fixture(vec![argument], vec![]);
        let owner = finish(&plan);
        let entry = loan(&owner);
        let authored = run(&entry, &Control::default()).unwrap();
        if is_null {
            let original = constant(&entry.captured().request().arguments[0]).unwrap();
            let retained = constant(&authored.request().arguments[0]).unwrap();
            assert_eq!(original.ordinal(), retained.ordinal());
            assert!(Arc::ptr_eq(
                original.pool().array(),
                retained.pool().array()
            ));
            assert!(Arc::ptr_eq(
                original.pool().field_ref(),
                retained.pool().field_ref()
            ));
            assert!(
                constant(&authored.request().arguments[0])
                    .unwrap()
                    .is_null_observed(CompilePhase::Validate, &Control::default())
                    .unwrap()
            );
        } else {
            assert!(constant(&entry.captured().request().arguments[0]).is_none());
            assert!(constant(&authored.request().arguments[0]).is_none());
        }
        assert!(std::ptr::eq(
            authored.request().arguments,
            entry.canonical_operational().request().arguments
        ));
    }
}

#[test]
fn window_journal_small_success_and_wrong_lifecycle_preserve_every_first_cause() {
    let owner = crate::compiler::compile_authored_aggregate_for_test(
        installed![Aggregate, Window],
        "SELECT MIN(order_key) OVER (ORDER BY order_key ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM orders",
    );
    let entry = loan(&owner);
    all_prefixes(&entry, true);
    let scalar_owner = crate::compiler::compile_authored_aggregate_for_test(
        installed![Numeric],
        "SELECT ABS(order_key) FROM orders",
    );
    let (fragment, node) = scalar_owner
        .plan()
        .fragments()
        .values()
        .find_map(|fragment| {
            fragment.nodes().values().find_map(|node| {
                node.expressions
                    .as_ref()?
                    .definitions()
                    .iter()
                    .any(|source| {
                        matches!(
                            source.kind,
                            novarocks_expression_types::ExprKind::FunctionCall { .. }
                        )
                    })
                    .then_some((fragment, node))
            })
        })
        .unwrap();
    // Scalar and Window receipts are disjoint Rust types. Exercise the actual
    // relational-source gate at this genuine scalar node; no Window slot exists.
    let invoke = |control: &Control| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let result = scalar_owner.checked_window_source_observed(
            fragment,
            node,
            novarocks_physical_plan::PhysicalCallSite::Window {
                node: node.id,
                call: 0,
            },
            entry.source(),
            &mut work,
        );
        if matches!(&result, Err(SqlSourceJournalError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    };
    let baseline_control = Control::default();
    assert!(matches!(
        invoke(&baseline_control),
        Err(SqlSourceJournalError::InvalidSource(
            "window journal loans a different actual call slot"
        ))
    ));
    let baseline = baseline_control.trace.into_inner().unwrap();
    for stop in 0..baseline.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                refusal: Some((stop, cause.clone())),
                ..Control::default()
            };
            assert!(
                matches!(invoke(&control), Err(SqlSourceJournalError::Control(actual)) if actual == cause)
            );
            assert_eq!(control.trace.into_inner().unwrap(), baseline[..=stop]);
        }
    }
}

#[test]
fn window_journal_foreign_owner_refuses_before_request_and_direct_component_stays_owned() {
    let sql = "SELECT MIN(order_key) OVER (ORDER BY order_key) FROM orders";
    let owner = crate::compiler::compile_authored_aggregate_for_test(installed![Aggregate], sql);
    let foreign = crate::compiler::compile_authored_aggregate_for_test(installed![Aggregate], sql);
    let (fragment, node, site, source) = window_source(&owner);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    assert!(matches!(
        foreign.checked_window_source_observed(fragment, node, site, source, &mut work),
        Err(SqlSourceJournalError::InvalidSource(_))
    ));
    work.finish().unwrap();
    let control = Control::default();
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let direct = author_physical_window_request_observed(
        source,
        node,
        owner.plan().constants(),
        policy(),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    assert!(direct.captured_constant_policy().is_none());
    assert!(direct.captured_decimal_overflow_policy().is_none());
    assert!(std::ptr::eq(
        direct.request().expected_result_type.unwrap(),
        &source.binding.result_type
    ));
}

#[test]
fn window_journal_wide_order_channels_observe_real_comparison_quantum() {
    let orders = (0..4096)
        .map(|_| SortItem {
            expr: integer(41),
            asc: true,
            nulls_first: false,
        })
        .collect();
    let (plan, _) = window_fixture(vec![integer(7)], orders);
    let control = Control::default();
    let mut seen = 0;
    let result = observe_window_emission(&plan, &control, |entry, _| {
        seen += 1;
        let baseline = Control::default();
        let authored = run_emission(&entry, &baseline).unwrap();
        assert_eq!(authored.request().arguments.len(), 4097);
        assert_eq!(authored.request().logical_argument_count, 1);
        assert!(std::ptr::eq(
            authored.request().arguments,
            entry.canonical().request().arguments
        ));
        let expected = baseline.trace.into_inner().unwrap();
        assert!(expected.iter().any(|(_, units)| *units == 256));
        for at in [
            0,
            expected
                .iter()
                .position(|(_, units)| *units == 256)
                .unwrap(),
            expected.len() - 1,
        ] {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Control {
                    trace: Default::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert!(
                    matches!(run_emission(&entry, &control), Err(PhysicalWindowRequestError::Control(actual)) if actual == cause)
                );
                assert_eq!(*control.trace.lock().unwrap(), expected[..=at]);
            }
        }
        Ok(())
    });
    assert_eq!(seen, 1);
    result.unwrap();
}
