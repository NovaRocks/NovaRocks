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

use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::array::{BooleanArray, Int64Array};
use arrow::datatypes::DataType;
use novarocks_expression_types::{ExprId, ExprKind};
use novarocks_functions::opaque_memory::OpaqueAllocationHost;
use novarocks_scalar_types::{CompileControlError, DecimalOverflowPolicy, FunctionValueType};

use super::*;
use crate::common::{BinOp, LiteralValue};
use crate::optimizer::rewrite::context::unbounded_rewrite_test_control;
use crate::optimizer::scalar::{HashableLiteral, ScalarNode};

fn context() -> RewriteContext<'static> {
    let installation = installation![Numeric, Text, Json, Value];

    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_function_catalog(crate::compiler::SqlFunctionCatalog::snapshot(
        installation.metadata(),
    ));
    ctx.set_sealed_functions(installation.clone());
    ctx
}

fn literal(arena: &mut ScalarArena, value: LiteralValue, ty: FunctionValueType) -> ScalarId {
    arena.intern(ScalarNode::Literal(HashableLiteral(value)), ty)
}

fn integer(arena: &mut ScalarArena, value: i64, data_type: DataType) -> ScalarId {
    literal(
        arena,
        LiteralValue::Int(value),
        FunctionValueType::new(data_type, false),
    )
}

fn binary(
    arena: &mut ScalarArena,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    left: ScalarId,
    right: ScalarId,
    ty: FunctionValueType,
) -> ScalarId {
    let expression = crate::common::binary_operator::test_operator(
        op,
        crate::planner::optimizer_bridge::scalar::materialize(arena, left),
        crate::planner::optimizer_bridge::scalar::materialize(arena, right),
        DecimalOverflowPolicy::OutputNull,
    );
    let original = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &expression,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    arena.intern(arena.node(original).clone(), ty)
}

#[test]
fn candidate_and_two_constants_lower_to_one_root() {
    let mut arena = ScalarArena::new();
    let left = integer(&mut arena, 19, DataType::Int64);
    let right = integer(&mut arena, 23, DataType::Int64);
    let ty = FunctionValueType::new(DataType::Int64, false);
    let root = binary(&mut arena, BinOp::Add, left, right, ty);

    let evaluated = fold_node(root, &arena, &context()).unwrap();
    let source = evaluated.unit.unwrap();
    let unit = source.unit();
    assert!(unit.ports().is_empty());
    assert_eq!(unit.roots().len(), 1);
    assert_eq!(unit.definitions().len(), 3);
    let root = unit.root(source.root()).unwrap();
    let ExprKind::FunctionCall { function, args } = &unit.definition(root.definition).unwrap().kind
    else {
        panic!("expected the arithmetic candidate as the sole root")
    };
    assert_eq!(
        function.function_id,
        novarocks_scalar_types::OperatorFunction::Add.function_id()
    );
    let [left, right] = args.as_ref() else {
        panic!("exact add operands")
    };
    for child in [left, right] {
        assert!(matches!(
            unit.definition(*child).unwrap().kind,
            ExprKind::Constant(_)
        ));
    }
    let FoldNodeOutcome::Folded(value) = evaluated.outcome else {
        panic!("arithmetic candidate should fold")
    };
    let values = value
        .pool()
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(value.ordinal() as usize), 42);
}

#[test]
fn comparison_coercion_is_inside_the_boolean_root() {
    let mut arena = ScalarArena::new();
    let left = integer(&mut arena, 19, DataType::Int32);
    let right = integer(&mut arena, 23, DataType::Int64);
    let ty = FunctionValueType::new(DataType::Boolean, false);
    let input = binary(&mut arena, BinOp::Lt, left, right, ty);

    let evaluated = fold_node(input, &arena, &context()).unwrap();
    let source = evaluated.unit.unwrap();
    let unit = source.unit();
    let root = unit
        .definition(unit.root(source.root()).unwrap().definition)
        .unwrap();
    assert_eq!(root.ty.data_type(), &DataType::Boolean);
    let ExprKind::FunctionCall { function, args } = &root.kind else {
        panic!("the comparison owns the root after child coercion")
    };
    assert_eq!(
        function.function_id,
        novarocks_scalar_types::OperatorFunction::LessThan.function_id()
    );
    let [left, _] = args.as_ref() else {
        panic!("exact comparison operands")
    };
    assert!(matches!(
        unit.definition(*left).unwrap().kind,
        ExprKind::Cast {
            target: DataType::Int64,
            ..
        }
    ));
    let FoldNodeOutcome::Folded(value) = evaluated.outcome else {
        panic!("coerced comparison should fold")
    };
    let values = value
        .pool()
        .array()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(values.value(value.ordinal() as usize));
}

#[test]
fn widened_nullable_root_does_not_admit_null_to_required_arena_type() {
    let mut arena = ScalarArena::new();
    let required = FunctionValueType::new(DataType::Boolean, false);
    let truth = literal(&mut arena, LiteralValue::Bool(true), required.clone());
    let null = literal(
        &mut arena,
        LiteralValue::Null,
        FunctionValueType::new(DataType::Boolean, true),
    );
    let input = binary(
        &mut arena,
        crate::common::BooleanOp::And,
        truth,
        null,
        required,
    );

    let evaluated = fold_node(input, &arena, &context()).unwrap();
    assert!(evaluated.unit.unwrap().value_type().nullable());
    assert!(!arena.value_type(input).nullable());
    assert!(matches!(evaluated.outcome, FoldNodeOutcome::Kept));
}

#[test]
fn row_data_error_keeps_the_compiled_candidate() {
    let mut arena = ScalarArena::new();
    let left = integer(&mut arena, 1, DataType::Int64);
    let zero = integer(&mut arena, 0, DataType::Int64);
    let input = binary(
        &mut arena,
        BinOp::Div,
        left,
        zero,
        FunctionValueType::new(DataType::Int64, false),
    );
    let evaluated = fold_node(input, &arena, &context()).unwrap();
    assert!(evaluated.unit.is_some());
    assert!(matches!(evaluated.outcome, FoldNodeOutcome::Kept));
}

#[derive(Default)]
struct PathFoldTestAllocator(AtomicUsize);

impl OpaqueAllocationHost for PathFoldTestAllocator {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        self.0.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn release_opaque(&self, bytes: usize) {
        assert!(self.0.fetch_sub(bytes, Ordering::Relaxed) >= bytes);
    }
}

impl AggregateStateAllocator for PathFoldTestAllocator {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        self.reserve_opaque(layout.size())?;
        let allocated = novarocks_functions::UnaccountedAggregateStateAllocator.allocate(layout);
        if allocated.is_err() {
            self.release_opaque(layout.size());
        }
        allocated
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: The test releases the exact block allocated above.
        unsafe { novarocks_functions::UnaccountedAggregateStateAllocator.release(block, layout) };
        self.release_opaque(layout.size());
    }
}

fn analyzed_path(arena: &mut ScalarArena, sql: &str) -> ScalarId {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
    let (query, _, _) = crate::analyzer::analyze(
        sql_catalog![Numeric, Text, Json],
        &query,
        &catalog,
        "default",
    )
    .unwrap();
    let crate::analysis::QueryBody::Select(select) = query.body else {
        panic!("expected a scalar SELECT");
    };
    crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &select.projection[0].expr,
        unbounded_rewrite_test_control(),
    )
    .unwrap()
}

fn funded_path_test_context() -> (RewriteContext<'static>, Arc<PathFoldTestAllocator>) {
    let mut ctx = context();
    let allocator = Arc::new(PathFoldTestAllocator::default());
    let original = Arc::clone(&allocator) as Arc<dyn AggregateStateAllocator>;
    ctx.set_json_path_fold_allocator(Some(Arc::new(move |_| Ok(Arc::clone(&original)))));
    (ctx, allocator)
}

#[test]
fn json_path_fold_uses_original_authority_and_retains_nominal_json() {
    use novarocks_functions::json_value::{Kind, Node, Scalar};
    let mut arena = ScalarArena::new();
    let input = analyzed_path(
        &mut arena,
        r#"SELECT JSON_QUERY('["funded JSON value"]', 'lax $' RETURNING JSON)"#,
    );
    let unfunded = fold_node(input, &arena, &context()).unwrap();
    assert!(matches!(unfunded.outcome, FoldNodeOutcome::Kept));
    assert!(unfunded.unit.is_none());

    let (ctx, allocator) = funded_path_test_context();
    let control = ctx.control_view();
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let output = super::super::try_fold_node_current(&mut arena, input, &ctx, &mut work)
        .unwrap()
        .expect("the normal optimizer gate accepts the funded JSON result");
    work.finish().unwrap();
    let ScalarNode::Constant(value) = arena.node(output) else {
        panic!("expected the admitted folded constant");
    };
    assert_eq!(value.value_type(), arena.value_type(input));
    assert_eq!(
        value.value_type().logical_type(),
        novarocks_scalar_types::ValueLogicalType::Json
    );
    let node = Node::from_root(value.try_binary().unwrap().unwrap()).unwrap();
    let Kind::Array(array) = node.kind().unwrap() else {
        panic!("expected the original JSON array");
    };
    assert_eq!(array.len(), 1);
    assert!(matches!(
        array.get(0).unwrap().unwrap().value.kind().unwrap(),
        Kind::Scalar(Scalar::String("funded JSON value"))
    ));
    assert!(allocator.0.load(Ordering::Relaxed) > 0);
    drop(arena);
    assert_eq!(allocator.0.load(Ordering::Relaxed), 0);
}

#[test]
fn json_path_fold_preserves_finite_backing_for_an_ordinary_parent() {
    let mut arena = ScalarArena::new();
    let input = analyzed_path(
        &mut arena,
        r#"SELECT to_hex(JSON_QUERY('"a"', 'lax $' RETURNING VARBINARY FORMAT JSON ENCODING UTF16))"#,
    );
    let mut parent = arena.node(input).clone();
    let ScalarNode::FunctionCall { args, .. } = &mut parent else {
        panic!("expected the scalar consuming the encoded JSON");
    };
    let (ctx, allocator) = funded_path_test_context();
    let control = ctx.control_view();
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    args[0] = super::super::try_fold_node_current(&mut arena, args[0], &ctx, &mut work)
        .unwrap()
        .expect("encoded JSON folds using original resources");
    work.finish().unwrap();
    let ScalarNode::Constant(encoded) = arena.node(args[0]) else {
        panic!("expected the folded encoded bytes");
    };
    assert_eq!(
        encoded.try_binary().unwrap(),
        Some([0x22, 0, 0x61, 0, 0x22, 0].as_slice())
    );
    let input_type = arena.value_type(input).clone();
    let parent = arena.intern(parent, input_type);

    let unfunded = fold_node(parent, &arena, &context()).unwrap();
    assert!(matches!(unfunded.outcome, FoldNodeOutcome::Kept));
    assert!(unfunded.unit.is_none());
    let funded_path_context = fold_node(parent, &arena, &ctx).unwrap();
    assert!(matches!(funded_path_context.outcome, FoldNodeOutcome::Kept));
    assert!(funded_path_context.unit.is_none());
    assert!(allocator.0.load(Ordering::Relaxed) > 0);
    drop(arena);
    assert_eq!(allocator.0.load(Ordering::Relaxed), 0);
}

#[test]
fn json_path_fold_applies_the_same_default_guard_to_selected_errors() {
    let mut arena = ScalarArena::new();
    let (ctx, allocator) = funded_path_test_context();
    for (selector, selected_default) in [("$.x", false), ("$.missing", true)] {
        let input = analyzed_path(
            &mut arena,
            &format!(
                "SELECT JSON_VALUE('{{\"x\":7}}', 'lax {selector}' RETURNING BIGINT DEFAULT 1 / 0 ON EMPTY ERROR ON ERROR)"
            ),
        );
        let actual = fold_node(input, &arena, &ctx).unwrap();
        assert!(actual.unit.is_some());
        match actual.outcome {
            FoldNodeOutcome::Kept => assert!(selected_default),
            FoldNodeOutcome::Folded(value) => {
                assert!(!selected_default);
                let values = value
                    .pool()
                    .array()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(values.value(value.ordinal() as usize), 7);
            }
        }
    }
    assert_eq!(allocator.0.load(Ordering::Relaxed), 0);
}

#[derive(Debug)]
struct OuterFoldFailure(FailureClass);

impl std::fmt::Display for OuterFoldFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("division by zero")
    }
}

impl std::error::Error for OuterFoldFailure {}

impl FailureProjection for OuterFoldFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            self.0,
            novarocks_failure_types::FailureReason::new(
                novarocks_failure_types::domain::SQL,
                std::num::NonZeroU16::new(65000).unwrap(),
            ),
        )
    }
}

impl novarocks_failure_types::OuterFailureProjection for OuterFoldFailure {}

#[test]
fn outer_failures_keep_the_exact_kernel_cause_even_when_classified_as_data() {
    // The same diagnostic can also appear in the row journal. Only that
    // channel permits the candidate to stay unfolded and compilation to continue.
    for class in [
        FailureClass::Data,
        FailureClass::Control,
        FailureClass::Resource,
        FailureClass::Invariant,
        FailureClass::Dependency,
        FailureClass::Representation,
        FailureClass::Unexpected,
    ] {
        let cause = KernelFailure::from_domain(OuterFoldFailure(class));
        let actual = evaluation_error(ExprEvaluationFailure::Kernel(cause.clone()));
        let SqlCompileError::CompilationSource(source) = actual else {
            panic!("outer evaluation failure lost its original cause: {actual:?}");
        };
        assert_eq!(source.downcast_ref::<KernelFailure>(), Some(&cause));
        assert_eq!(source.failure_fact(), cause.failure_fact());
        assert_eq!(source.failure_fact().class(), class);
    }
}

#[test]
fn malformed_literal_is_a_fatal_lowering_error() {
    let mut arena = ScalarArena::new();
    let wrong = literal(
        &mut arena,
        LiteralValue::Int(1),
        FunctionValueType::new(DataType::Boolean, false),
    );
    let input = arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: wrong,
            target: DataType::Int64,
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        FunctionValueType::new(DataType::Int64, false),
    );
    assert!(matches!(
        fold_node(input, &arena, &context()),
        Err(SqlCompileError::Compilation(_))
    ));
}

#[test]
fn only_typed_lowering_capabilities_and_structure_limits_are_optional() {
    // A prepared primitive capability refusal and unit construction limits
    // reach these branches before the compiler can create a program.
    let refused = ContractLoweringError::Semantics(
        crate::planner::distributed::build::PackageSemanticsError::UnsupportedCapability(
            "no prepared primitive".to_owned(),
        ),
    );
    assert!(lower_for_fold(Err(refused)).unwrap().is_none());
    for limit in [
        ExpressionControlFlowError::TooDeep,
        ExpressionControlFlowError::TooManyItems,
    ] {
        assert!(
            lower_for_fold(Err(ContractLoweringError::Unit(UnitError::Flow(limit))))
                .unwrap()
                .is_none()
        );
    }
    assert!(matches!(
        lower_for_fold(Err(ContractLoweringError::Unit(UnitError::Flow(
            ExpressionControlFlowError::InvalidControlShape,
        )))),
        Err(SqlCompileError::CompilationSource(_))
    ));
}

#[test]
fn capability_decline_preserves_noncapability_compile_errors() {
    assert!(
        compiled_for_fold(Err(ExprCompileError::UnsupportedExpression(ExprId::new(0))))
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        compiled_for_fold(Err(ExprCompileError::Control(
            CompileControlError::Cancelled
        ))),
        Err(SqlCompileError::Cancelled)
    ));
    assert!(matches!(
        compiled_for_fold(Err(ExprCompileError::Invalid("unit invariant"))),
        Err(SqlCompileError::CompilationSource(_))
    ));
}

#[derive(Default)]
struct RecordingControl {
    observations: Mutex<Vec<(CompilePhase, u32)>>,
    failure: Option<CompileControlError>,
}

impl PureCompileControl for RecordingControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.observations.lock().unwrap().push((phase, units));
        match &self.failure {
            Some(cause) => Err(cause.clone()),
            None => Ok(()),
        }
    }
}

#[test]
fn admitted_leaf_phase_checks_once_then_runs_its_body_once() {
    let control = RecordingControl::default();
    let mut host = FoldCallHost { control: &control };
    host.begin_call();
    let mut calls = 0;
    host.run_admitted(
        ScalarCallPhase::Body,
        ScalarCallRequestFacts::new(4096, 4),
        &mut || {
            assert_eq!(
                *control.observations.lock().unwrap(),
                [(CompilePhase::FunctionSpecialization, 1)]
            );
            calls += 1;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(calls, 1);
    assert_eq!(
        *control.observations.lock().unwrap(),
        [(CompilePhase::FunctionSpecialization, 1)]
    );
}

#[test]
fn control_refusal_in_admission_aborts_without_running_the_body() {
    for (failure, expected) in [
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
        let control = RecordingControl {
            failure: Some(failure),
            ..RecordingControl::default()
        };
        let mut host = FoldCallHost { control: &control };
        let cause = host
            .run_admitted(
                ScalarCallPhase::Body,
                ScalarCallRequestFacts::default(),
                &mut || panic!("a refused leaf phase cannot run"),
            )
            .unwrap_err();
        assert_eq!(
            *control.observations.lock().unwrap(),
            [(CompilePhase::FunctionSpecialization, 1)]
        );
        assert_eq!(evaluation_error(cause.into()), expected);
    }
}

#[test]
fn callback_request_is_a_fatal_invariant() {
    let control = unbounded_rewrite_test_control();
    let mut host = FoldCallHost { control };
    let cause = host.callback_request_facts(None).unwrap_err();
    let error = evaluation_error(cause.into());
    assert_eq!(
        error.source_failure().unwrap().failure_fact().class(),
        FailureClass::Invariant
    );
}

#[test]
fn fold_result_keeps_representable_output_above_retired_byte_threshold() {
    let text = "x".repeat(9 << 20);
    let array = Arc::new(arrow::array::StringArray::from(vec![text.as_str()]));
    let ty = FunctionValueType::new(DataType::Utf8, false);
    let control = crate::compiler::SqlCompileControl::unbounded();
    let value = admit_result(
        array,
        &ty,
        novarocks_functions::ConstantValidation::INPUT_DERIVED,
        &control,
        None,
    )
    .unwrap()
    .expect("a representable output is admitted");

    assert_eq!(value.try_utf8().unwrap(), Some(text.as_str()));
}

#[test]
fn optional_fold_output_classification_distinguishes_original_control() {
    let extent =
        novarocks_functions::ConstantError::offset_extent(i32::MAX as u64 + 1, i32::MAX as u64);
    assert!(is_fold_output_extent(&extent));
    for error in [
        KernelFailure::CompileControl(CompileControlError::Cancelled),
        KernelFailure::CompileControl(CompileControlError::DeadlineExceeded),
        KernelFailure::ResourceExhausted,
        KernelFailure::InvalidProgram(KernelDiagnostic::new("invalid output carrier")),
    ] {
        assert!(!is_fold_output_extent(&error));
    }
}
