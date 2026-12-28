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

use super::*;
use crate::cancellation::deadlines::StatementService;
use crate::test_support::AdmittedQuery;
use arrow::{
    array::Int32Array,
    datatypes::{DataType, Field},
};
use novarocks_collection_functions::CollectionFunctions as Collection;
use novarocks_conversion_functions::ConversionFunctions as Conversion;
use novarocks_failure_types::FailureClass;
use novarocks_functions::EngineFunctionCatalog;
use novarocks_functions::testkit::TextIdentity as Identity;
use novarocks_numeric_functions::NumericFunctions as Numeric;
use novarocks_query_admission::AdmissionConfig;
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::compiler::{
    RequiredConstantInput, RequiredConstantRequest, RequiredConstantTarget, SqlCapturedCatalog,
    SqlCapturedCatalogPreparation, SqlCompileControl, SqlFunctionCatalog,
    prepare_required_constant,
};
use novarocks_string_functions::StringFunctions as Text;
use novarocks_value_functions::ValueFunctions as Value;

struct Fixture {
    interpreter: RequiredConstantInterpreter,
    metadata: Arc<EngineFunctionCatalog>,
    catalog: SqlCapturedCatalog,
    control: StatementService,
    root: AdmittedQuery,
    window: ResultWindowAlias,
}
impl Fixture {
    fn new(bundles: &[&dyn novarocks_functions::FunctionBundleContributor]) -> Self {
        let compile = SqlCompileControl::unbounded();
        let (interpreter, metadata) = test_constant_functions(bundles);
        let query = novarocks_sql_parser::parser::parse_query("SELECT 1").unwrap();
        let catalog =
            SqlCapturedCatalogPreparation::try_new(query.clone(), None, "db", compile.clone())
                .unwrap()
                .capture(&[])
                .unwrap();
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();

        control.admission.open();
        let (root, grant) = control.test_window(novarocks_query_results::ResultWindowClass::Local);
        let window = grant.retain_alias();
        drop(grant);
        Self {
            interpreter,
            metadata,
            catalog,
            control,
            root,
            window,
        }
    }
    fn prepare(
        &self,
        sql: &str,
        target: RequiredConstantTarget,
        control: &SqlCompileControl,
    ) -> PreparedRequiredConstant {
        let expr = novarocks_sql_parser::parser::parse_expression(sql).unwrap();
        let functions: Arc<dyn SqlFunctionCatalog> = self.metadata.clone();
        prepare_required_constant(RequiredConstantRequest {
            input: RequiredConstantInput::Expression(&expr),
            target,
            catalog: &self.catalog,
            current_database: "db",
            functions,
            sealed_functions: self.interpreter.sealed_functions(),
            sql_semantics: &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
            control,
        })
        .unwrap_or_else(|cause| panic!("{sql}: {cause}"))
    }
    fn evaluate(
        &self,
        sql: &str,
        target: RequiredConstantTarget,
    ) -> Result<ConstantValue, SqlConstantEvaluationError> {
        self.interpreter.evaluate(
            self.prepare(sql, target, &SqlCompileControl::unbounded()),
            &self.root.statement.clone(),
            &self.window,
        )
    }
    fn close(self) {
        assert_eq!(
            self.window.retained_payload_bytes(),
            0,
            "all result/source aliases really dropped"
        );
        drop(self.window);
        self.root.statement.settle();
        self.control.assert_idle();
    }
}

#[test]
fn required_constants_run_real_compiled_calls_and_selected_control_branches() {
    use RequiredConstantTarget::*;
    let fixture = Fixture::new(&[&Numeric, &Text, &Value]);
    for sql in [
        "1 + 2",
        "CASE WHEN true THEN 3 ELSE 1 / 0 END",
        "CASE WHEN false THEN 1 / 0 ELSE 3 END",
        "if(true, 3, 1 / 0)",
        "coalesce(CAST(3 AS integer), 1 / 0)",
    ] {
        let value = fixture
            .evaluate(sql, Integer)
            .unwrap_or_else(|cause| panic!("{sql}: {cause}"));
        assert_eq!(value.value_type().data_type(), &DataType::Int32);
        assert_eq!(value.try_i64().unwrap(), Some(3), "{sql}");
        assert!(fixture.window.retained_payload_bytes() > 0);
        drop(value);
        assert_eq!(fixture.window.retained_payload_bytes(), 0);
    }
    for (sql, expected) in [
        ("NULL IS NULL", true),
        ("2 IN (1, 2, NULL)", true),
        ("false AND (1 / 0 = 1)", false),
        ("true OR (1 / 0 = 1)", true),
    ] {
        let value = fixture
            .evaluate(sql, Boolean)
            .unwrap_or_else(|cause| panic!("{sql}: {cause}"));
        assert_eq!(value.try_boolean().unwrap(), Some(expected));
    }
    assert_eq!(
        fixture
            .evaluate("lower(concat('A', 'B'))", Varchar)
            .unwrap()
            .try_utf8()
            .unwrap(),
        Some("ab")
    );
    assert_eq!(
        fixture.evaluate("1", Bigint).unwrap().try_i64().unwrap(),
        Some(1)
    );
    assert_eq!(
        fixture
            .evaluate("1", Double)
            .unwrap()
            .try_f64_bits()
            .unwrap(),
        Some(1.0_f64.to_bits())
    );
    assert!(
        fixture
            .evaluate("NULL", Integer)
            .unwrap()
            .is_null_observed(
                CompilePhase::FunctionSpecialization,
                &SqlCompileControl::unbounded()
            )
            .unwrap()
    );
    fixture.close();
}

#[test]
fn required_constant_static_strict_null_keeps_the_original_boolean_type() {
    let fixture = Fixture::new(&[&Numeric, &Value]);
    let result = fixture
        .evaluate(
            "10 / 0 = CAST(NULL AS INTEGER)",
            RequiredConstantTarget::Boolean,
        )
        .unwrap();
    assert_eq!(result.value_type().data_type(), &DataType::Boolean);
    assert_eq!(result.try_boolean().unwrap(), None);
    drop(result);
    assert_eq!(fixture.window.retained_payload_bytes(), 0);
    fixture.close();
}

fn array_varchar_target(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(
        DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true))),
        nullable,
    )
}

/// The statement window owns each result through the required interpreter's target conversion.
#[test]
fn required_regexp_like_and_split_preserve_the_call_type_before_target_conversion() {
    use novarocks_expression_types::ExprKind;
    use novarocks_scalar_types::{CharacterKind, CharacterType, ValueKind};

    let fixture = Fixture::new(&[&Text, &Conversion]);
    let control = SqlCompileControl::unbounded();
    let predicate = fixture
        .evaluate("regexp_like('a,b', ',')", RequiredConstantTarget::Boolean)
        .unwrap();
    assert_eq!(
        predicate.value_type(),
        &FunctionValueType::new(DataType::Boolean, false)
    );
    assert_eq!(predicate.try_boolean().unwrap(), Some(true));
    assert!(fixture.window.retained_payload_bytes() > 0);
    drop(predicate);
    assert_eq!(fixture.window.retained_payload_bytes(), 0);

    let prepared = fixture.prepare(
        "regexp_split('a,b', ',')",
        RequiredConstantTarget::ArrayVarchar,
        &control,
    );
    let split = prepared
        .source()
        .unit()
        .definitions()
        .iter()
        .find(|node| {
            matches!(
                &node.kind, ExprKind::FunctionCall { function, .. }
                    if function.function_id.as_str() == "builtin.scalar/regexp_split/v1"
            )
        })
        .expect("the split call before conversion to the required ARRAY(VARCHAR)");
    let ValueKind::List(child) = split.ty.value_type().kind() else {
        panic!("expected the split call to return an array");
    };
    assert_eq!(
        child.kind(),
        &ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 3).unwrap())
    );
    let expected = array_varchar_target(false);
    assert_eq!(prepared.value_type(), &expected);
    let value = fixture
        .interpreter
        .evaluate(prepared, &fixture.root.statement, &fixture.window)
        .unwrap();
    assert_eq!(value.value_type(), &expected);
    let fields = value
        .utf8_list_observed(CompilePhase::Validate, &control)
        .unwrap()
        .unwrap();
    assert_eq!(fields.len(), 2);
    for (index, expected) in ["a", "b"].into_iter().enumerate() {
        assert_eq!(
            fields
                .item(index, CompilePhase::Validate, &control)
                .unwrap(),
            Some(expected)
        );
    }
    assert!(fixture.window.retained_payload_bytes() > 0);
    drop(value);
    fixture.close();
}

/// Both the selected row error and the TRY result retain their own statement window receipt.
#[test]
fn required_regexp_like_and_split_expose_the_selected_pattern_error_or_typed_try_null() {
    use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
    use novarocks_functions::DataFailureReason;

    let fixture = Fixture::new(&[&Text, &Value, &Conversion]);
    for (sql, target, expected) in [
        (
            "regexp_like('a,b', '[')",
            RequiredConstantTarget::Boolean,
            FunctionValueType::new(DataType::Boolean, true),
        ),
        (
            "regexp_split('a,b', '[')",
            RequiredConstantTarget::ArrayVarchar,
            array_varchar_target(true),
        ),
    ] {
        let error = fixture.evaluate(sql, target).unwrap_err();
        let SqlConstantEvaluationError::Source(cause) = error else {
            panic!("{sql}: expected a selected row error, got {error}");
        };
        assert_eq!(cause.failure_fact().class(), FailureClass::Data, "{sql}");
        let row = cause
            .downcast_ref::<RequiredExpressionRowError>()
            .expect("original required row");
        assert_eq!(
            row.error().reason(),
            DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
        );
        assert_eq!(row.error().selected_ordinal(), 0);
        assert_eq!(row.batch_row(), 0);
        assert!(fixture.window.retained_payload_bytes() > 0);
        drop(cause);
        assert_eq!(fixture.window.retained_payload_bytes(), 0);

        let value = fixture.evaluate(&format!("TRY({sql})"), target).unwrap();
        assert_eq!(value.value_type(), &expected, "{sql}");
        assert!(
            value
                .is_null_observed(CompilePhase::Validate, &SqlCompileControl::unbounded())
                .unwrap()
        );
        assert!(fixture.window.retained_payload_bytes() > 0);
        drop(value);
        assert_eq!(fixture.window.retained_payload_bytes(), 0);
    }
    fixture.close();
}

#[test]
fn required_active_branch_error_preserves_original_data_and_ordinal() {
    let fixture = Fixture::new(&[&Numeric]);
    for sql in [
        "1 / 0",
        "CASE WHEN true THEN 1 / 0 ELSE 3 END",
        "2147483647 + 1",
    ] {
        let error = fixture
            .evaluate(sql, RequiredConstantTarget::Integer)
            .unwrap_err();
        let SqlConstantEvaluationError::Source(cause) = error else {
            panic!("selected row Data must use the normal source port");
        };
        assert_eq!(
            cause.failure_fact().class(),
            FailureClass::Data,
            "{sql}: {cause}"
        );
        let required = cause
            .downcast_ref::<RequiredExpressionRowError>()
            .expect("original required row");
        assert_eq!(required.error().selected_ordinal(), 0);
        assert_eq!(required.batch_row(), 0);
        // A producer with the same Data fact outside the selected row
        // result remains Outer; classification alone cannot erase it.
        let outer = SqlConstantEvaluationError::outer_domain(cause.clone());
        assert!(matches!(&outer, SqlConstantEvaluationError::Outer(actual)
            if actual == &cause && actual.failure_fact().class() == FailureClass::Data));
        drop(outer);
        let independently_retained = cause.clone();
        drop(cause);
        assert!(
            fixture.window.retained_payload_bytes() > 0,
            "the canonical original source retains its receipt"
        );
        drop(independently_retained);
    }
    fixture.close();
}

#[test]
fn required_constant_uses_the_original_cancellation_source_after_preparation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Stop(AtomicBool);
    impl novarocks_sql::compiler::SqlCancellationObservation for Stop {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    let fixture = Fixture::new(&[&Numeric]);
    let stop = Arc::new(Stop(AtomicBool::new(false)));
    let control = SqlCompileControl::new(None, stop.clone());
    let prepared = fixture.prepare("1 + 2", RequiredConstantTarget::Integer, &control);
    stop.0.store(true, Ordering::SeqCst);
    assert!(matches!(
        fixture
            .interpreter
            .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window),
        Err(SqlConstantEvaluationError::Control(
            CompileControlError::Cancelled
        ))
    ));
    fixture.close();
}

#[test]
fn required_constant_arithmetic_overflow_is_not_invalid_property_data() {
    let fixture = Fixture::new(&[&Numeric]);
    let overflow = fixture.window.track_payload_bytes(u64::MAX).unwrap();
    let error = fixture
        .evaluate("1 + 2", RequiredConstantTarget::Integer)
        .unwrap_err();
    let SqlConstantEvaluationError::Control(CompileControlError::Source(source)) = error else {
        panic!("original Root capacity source");
    };
    assert_eq!(source.failure_fact().class(), FailureClass::Resource);
    assert!(
        source
            .downcast_ref::<crate::statement_error::StatementError>()
            .is_some()
    );
    drop(source);
    drop(overflow);
    fixture.close();
}

#[test]
fn required_unchanged_materialized_input_keeps_original_nonzero_selected_value() {
    let fixture = Fixture::new(&[&Identity]);
    let control = SqlCompileControl::unbounded();
    let array = Int32Array::from(vec![Some(8), Some(41), None]);
    let pool = ConstantPool::try_new(
        Arc::new(Field::new("source", DataType::Int32, true)),
        FunctionValueType::new(DataType::Int32, true),
        array.to_data(),
        crate::preparation::completion_fixture::test_constant_policy(),
        CompilePhase::FunctionSpecialization,
        &control,
    )
    .unwrap();
    let original = pool.value(1).unwrap();
    let functions: Arc<dyn SqlFunctionCatalog> = fixture.metadata.clone();
    let prepared = prepare_required_constant(RequiredConstantRequest {
        input: RequiredConstantInput::Materialized(original.clone()),
        target: RequiredConstantTarget::Integer,
        catalog: &fixture.catalog,
        current_database: "db",
        functions,
        sealed_functions: fixture.interpreter.sealed_functions(),
        sql_semantics: &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
        control: &control,
    })
    .unwrap();
    let value = fixture
        .interpreter
        .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window)
        .unwrap();
    assert_eq!(
        value.pool().backing_identity(),
        original.pool().backing_identity()
    );
    assert_eq!(value.ordinal(), 1);
    assert_eq!(value.try_i64().unwrap(), Some(41));
    drop(value);
    drop(original);
    drop(pool);
    fixture.close();
}

#[test]
fn required_unit_compiler_data_and_control_keep_their_distinct_ports() {
    use novarocks_failure_types::SharedFailureCause;
    let original = SharedFailureCause::new(novarocks_functions::RowDataError::with_reason(
        0,
        novarocks_functions::DataFailureReason::DivisionByZero,
        "original unit compiler Data",
    ));
    let error = expression_compile_error(ExprCompileFailure::Owner(
        novarocks_expression::ExprCompileError::Constant(
            novarocks_functions::ConstantError::Source(original.clone()),
        ),
    ));
    let SqlConstantEvaluationError::Outer(outer) = error else {
        panic!("preparation Data must stay on the outer port");
    };
    assert_eq!(outer.failure_fact(), original.failure_fact());
    let Some(ExprCompileFailure::Owner(novarocks_expression::ExprCompileError::Constant(
        novarocks_functions::ConstantError::Source(source),
    ))) = outer.downcast_ref::<ExprCompileFailure<CompileControlError>>()
    else {
        panic!("the original unit compiler source owner");
    };
    assert_eq!(source, &original);
    assert!(
        outer
            .downcast_ref::<RequiredConstantEligibilityFailure>()
            .is_none()
    );
    let control = CompileControlError::Source(original);
    assert!(
        matches!(expression_compile_error(ExprCompileFailure::Control(control.clone())), SqlConstantEvaluationError::Control(actual) if actual == control)
    );
}

#[test]
fn required_real_primitive_capability_refusal_is_not_constant_eligibility() {
    use novarocks_functions::{CastOperation, CastPrepareError, PreparedCastRecipe};
    let control = SqlCompileControl::unbounded();
    // This exact installed cast author explicitly refuses DATE -> narrow int.
    // No function name or diagnostic text determines the refusal category.
    let source_type = FunctionValueType::new(DataType::Date32, false);
    let target_type = FunctionValueType::new(DataType::Int8, true);
    let refusal = PreparedCastRecipe::try_new(
        CastOperation::Carrier,
        &source_type,
        &target_type,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        false,
        None,
        &control,
    )
    .unwrap_err();
    assert_eq!(refusal, CastPrepareError::Unsupported);
    let expected = refusal.failure_fact();
    let error = expression_compile_error(ExprCompileFailure::Owner(
        novarocks_expression::ExprCompileError::Cast(refusal),
    ));
    let SqlConstantEvaluationError::Outer(outer) = error else {
        panic!("real installed capability remains an outer refusal");
    };
    assert_eq!(outer.failure_fact(), expected);
    assert!(matches!(
        outer.downcast_ref::<ExprCompileFailure<CompileControlError>>(),
        Some(ExprCompileFailure::Owner(
            novarocks_expression::ExprCompileError::Cast(CastPrepareError::Unsupported)
        ))
    ));
    assert!(
        outer
            .downcast_ref::<RequiredConstantEligibilityFailure>()
            .is_none()
    );
    let eligibility = RequiredConstantEligibilityFailure::effectful_call();
    assert_eq!(
        eligibility.failure_fact().class(),
        FailureClass::Unsupported
    );
    assert!(
        std::error::Error::source(&eligibility)
            .unwrap()
            .downcast_ref::<PackageSemanticsError>()
            .is_some()
    );
    assert!(
        matches!(SqlConstantEvaluationError::from_domain(eligibility), SqlConstantEvaluationError::Source(source) if source.downcast_ref::<RequiredConstantEligibilityFailure>().is_some())
    );
}

impl Fixture {
    fn prepare_core_array(
        &self,
        sql: &str,
        control: &SqlCompileControl,
    ) -> PreparedRequiredConstant {
        let expression = novarocks_sql_parser::parser::parse_expression(sql).unwrap();
        let functions: Arc<dyn SqlFunctionCatalog> = self.metadata.clone();
        prepare_required_constant(RequiredConstantRequest {
            input: RequiredConstantInput::Expression(&expression),
            target: RequiredConstantTarget::ArrayVarchar,
            catalog: &self.catalog,
            current_database: "db",
            functions,
            sealed_functions: self.interpreter.sealed_functions(),
            sql_semantics: &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
            control,
        })
        .unwrap_or_else(|cause| panic!("{sql}: {cause}"))
    }
}

#[test]
fn required_array_constants_use_core_syntax_and_the_original_interpreter() {
    use novarocks_scalar_types::ValueKind;
    let fixture = Fixture::new(&[&Collection, &Value, &Conversion]);
    let control = SqlCompileControl::unbounded();
    for (sql, expected) in [
        ("ARRAY['a',NULL]", Some(vec![Some("a"), None])),
        ("ARRAY[]", Some(vec![])),
        ("ARRAY[NULL]", Some(vec![None])),
        ("NULL", None),
        ("IF(TRUE,ARRAY['a'],ARRAY['b'])", Some(vec![Some("a")])),
    ] {
        let prepared = fixture.prepare_core_array(sql, &control);
        // This is the independent declared SQL target, including both NULL
        // layers; no expected type is copied from the evaluated Arrow carrier.
        let expected_type = FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true))),
            expected.is_none(),
        );
        assert_eq!(prepared.value_type(), &expected_type, "{sql}");
        let value = fixture
            .interpreter
            .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window)
            .unwrap_or_else(|cause| panic!("{sql}: {cause}"));
        assert_eq!(value.value_type(), &expected_type, "{sql}");
        // Check semantic admission separately from the physical string layout.
        let ValueKind::List(child) = value.value_type().value_type().kind() else {
            panic!("{sql}: expected a semantic List")
        };
        assert!(matches!(child.kind(), ValueKind::String), "{sql}");
        assert!(child.nullable(), "{sql}");
        let actual = value
            .utf8_list_observed(CompilePhase::Validate, &control)
            .unwrap();
        match (expected.as_ref(), actual) {
            (None, None) => {}
            (Some(expected), Some(actual)) => {
                assert!(std::ptr::eq(actual.source(), &value));
                assert_eq!(actual.len(), expected.len(), "{sql}");
                for (index, expected) in expected.iter().enumerate() {
                    assert_eq!(
                        actual
                            .item(index, CompilePhase::Validate, &control)
                            .unwrap(),
                        *expected,
                        "{sql}: item {index}",
                    );
                }
            }
            _ => panic!("{sql}: root NULL differs from an empty or non-NULL array"),
        }
        drop(value);
        assert_eq!(fixture.window.retained_payload_bytes(), 0, "{sql}");
    }
    fixture.close();
}

#[test]
fn required_materialized_array_identity_keeps_full_field_type_pool_and_ordinal() {
    use arrow::{
        array::{ListArray, StringViewArray},
        buffer::OffsetBuffer,
    };
    use novarocks_scalar_types::ValueKind;
    use std::collections::HashMap;
    let fixture = Fixture::new(&[&Identity]);
    let control = SqlCompileControl::unbounded();
    for nullable in [false, true] {
        let child_field = Arc::new(
            Field::new("authored_items", DataType::Utf8View, nullable)
                .with_metadata(HashMap::from([("child-owned".into(), "original".into())])),
        );
        let children = if nullable {
            StringViewArray::from(vec![Some("prefix"), Some("selected"), None])
        } else {
            StringViewArray::from(vec![Some("prefix"), Some("selected")])
        };
        let end = if nullable { 3 } else { 2 };
        let array = ListArray::try_new(
            child_field.clone(),
            OffsetBuffer::new(vec![0_i32, 1, end].into()),
            Arc::new(children),
            None,
        )
        .unwrap();
        let field = Arc::new(
            Field::new("authored_array", array.data_type().clone(), nullable)
                .with_metadata(HashMap::from([("source-owned".into(), "original".into())])),
        );
        let value_type = FunctionValueType::try_from_field(&field).unwrap();
        let pool = ConstantPool::try_new(
            field.clone(),
            value_type.clone(),
            array.to_data(),
            crate::preparation::completion_fixture::test_constant_policy(),
            CompilePhase::FunctionSpecialization,
            &control,
        )
        .unwrap();
        let original = pool.value(1).unwrap();
        let backing = pool.backing_identity();
        let functions: Arc<dyn SqlFunctionCatalog> = fixture.metadata.clone();
        let prepared = prepare_required_constant(RequiredConstantRequest {
            input: RequiredConstantInput::Materialized(original.clone()),
            target: RequiredConstantTarget::ArrayVarchar,
            catalog: &fixture.catalog,
            current_database: "db",
            functions,
            sealed_functions: fixture.interpreter.sealed_functions(),
            sql_semantics: &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
            control: &control,
        })
        .unwrap();
        assert_eq!(prepared.value_type(), &value_type);
        let retained = prepared.original_value().expect("unchanged admitted array");
        assert_eq!(retained.ordinal(), 1);
        assert_eq!(retained.pool().backing_identity(), backing);
        assert!(Arc::ptr_eq(retained.pool().field_ref(), &field));
        let value = fixture
            .interpreter
            .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window)
            .unwrap();
        assert_eq!(value.pool().backing_identity(), backing);
        assert_eq!(value.ordinal(), 1);
        assert!(Arc::ptr_eq(value.pool().field_ref(), &field));
        assert_eq!(value.value_type(), &value_type);
        assert!(
            value
                .value_type()
                .value_type()
                .shares_storage(value_type.value_type())
        );
        assert!(
            value
                .value_type()
                .typed_binding()
                .layout()
                .shares_storage(value_type.typed_binding().layout())
        );
        assert_eq!(value.value_type().nullable(), nullable);
        let ValueKind::List(child) = value.value_type().value_type().kind() else {
            panic!()
        };
        assert!(matches!(child.kind(), ValueKind::String));
        assert_eq!(child.nullable(), nullable);
        assert_eq!(value.field().metadata()["source-owned"], "original");
        let DataType::List(actual_child) = value.field().data_type() else {
            panic!()
        };
        assert!(Arc::ptr_eq(actual_child, &child_field));
        assert_eq!(actual_child.metadata()["child-owned"], "original");
        {
            let view = value
                .utf8_list_observed(CompilePhase::Validate, &control)
                .unwrap()
                .unwrap();
            assert!(std::ptr::eq(view.source(), &value));
            assert_eq!(view.len(), if nullable { 2 } else { 1 });
            assert_eq!(
                view.item(0, CompilePhase::Validate, &control).unwrap(),
                Some("selected")
            );
            if nullable {
                assert_eq!(
                    view.item(1, CompilePhase::Validate, &control).unwrap(),
                    None
                );
            }
            let first = pool.value(0).unwrap();
            let first_view = first
                .utf8_list_observed(CompilePhase::Validate, &control)
                .unwrap()
                .unwrap();
            assert_eq!(first_view.len(), 1);
            assert_eq!(
                first_view
                    .item(0, CompilePhase::Validate, &control)
                    .unwrap(),
                Some("prefix")
            );
        }
        assert_eq!(original.ordinal(), 1);
        assert_eq!(original.pool().backing_identity(), backing);
        assert_eq!(original.value_type(), &value_type);
        assert!(Arc::ptr_eq(original.pool().field_ref(), &field));
        drop(value);
        drop(original);
        drop(pool);
        assert_eq!(fixture.window.retained_payload_bytes(), 0);
    }
    fixture.close();
}

#[test]
fn required_offset_array_converts_the_selected_row_without_retagging_the_input() {
    use arrow::{
        array::{ListArray, StringArray},
        buffer::OffsetBuffer,
    };
    let fixture = Fixture::new(&[&Conversion]);
    let control = SqlCompileControl::unbounded();
    for nullable in [false, true] {
        let item = Arc::new(Field::new("source_item", DataType::Utf8, nullable));
        let array = ListArray::try_new(
            item.clone(),
            OffsetBuffer::new(vec![0_i32, 1, 2].into()),
            Arc::new(StringArray::from(vec!["ignored", "an offset-backed input"])),
            None,
        )
        .unwrap();
        let field = Arc::new(Field::new(
            "source_array",
            array.data_type().clone(),
            nullable,
        ));
        let pool = ConstantPool::try_new(
            field.clone(),
            FunctionValueType::try_from_field(&field).unwrap(),
            array.to_data(),
            crate::preparation::completion_fixture::test_constant_policy(),
            CompilePhase::FunctionSpecialization,
            &control,
        )
        .unwrap();
        let original = pool.value(1).unwrap();
        let functions: Arc<dyn SqlFunctionCatalog> = fixture.metadata.clone();
        let prepared = prepare_required_constant(RequiredConstantRequest {
            input: RequiredConstantInput::Materialized(original.clone()),
            target: RequiredConstantTarget::ArrayVarchar,
            catalog: &fixture.catalog,
            current_database: "db",
            functions,
            sealed_functions: fixture.interpreter.sealed_functions(),
            sql_semantics: &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
            control: &control,
        })
        .unwrap();
        assert!(prepared.original_value().is_none());
        let expected = FunctionValueType::new(
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Utf8View,
                nullable,
            ))),
            nullable,
        );
        assert_eq!(prepared.value_type(), &expected);
        let converted = fixture
            .interpreter
            .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window)
            .unwrap();
        assert_eq!(converted.value_type(), &expected);
        assert_ne!(converted.pool().backing_identity(), pool.backing_identity());
        let selected = converted
            .utf8_list_observed(CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(
            selected.item(0, CompilePhase::Validate, &control).unwrap(),
            Some("an offset-backed input")
        );
        assert_eq!(original.ordinal(), 1);
        assert_eq!(original.pool().backing_identity(), pool.backing_identity());
        assert!(Arc::ptr_eq(original.pool().field_ref(), &field));
        assert_eq!(original.field().data_type(), &DataType::List(item));
        drop(converted);
        assert_eq!(fixture.window.retained_payload_bytes(), 0);
    }
    fixture.close();
}

#[test]
fn required_unknown_array_conversion_keeps_input_source_without_retagging_its_pool() {
    use arrow::{
        array::{ListArray, NullArray},
        buffer::OffsetBuffer,
    };
    use novarocks_scalar_types::ValueKind;
    use std::collections::HashMap;
    let fixture = Fixture::new(&[&Conversion]);
    let control = SqlCompileControl::unbounded();
    let child_field = Arc::new(
        Field::new("unknown_items", DataType::Null, true).with_metadata(HashMap::from([(
            "child-owned".into(),
            "unknown-source".into(),
        )])),
    );
    // Distinct original rows: [] and [NULL]. Selecting ordinal 1 must retain
    // the second row while its actual conversion creates a String child type.
    let array = ListArray::try_new(
        child_field.clone(),
        OffsetBuffer::new(vec![0_i32, 0, 1].into()),
        Arc::new(NullArray::new(1)),
        None,
    )
    .unwrap();
    let field = Arc::new(
        Field::new("unknown_array", array.data_type().clone(), false).with_metadata(HashMap::from(
            [("source-owned".into(), "unknown-source".into())],
        )),
    );
    let source_type = FunctionValueType::try_from_field(&field).unwrap();
    let pool = ConstantPool::try_new(
        field.clone(),
        source_type.clone(),
        array.to_data(),
        crate::preparation::completion_fixture::test_constant_policy(),
        CompilePhase::FunctionSpecialization,
        &control,
    )
    .unwrap();
    let original = pool.value(1).unwrap();
    let backing = pool.backing_identity();
    let functions: Arc<dyn SqlFunctionCatalog> = fixture.metadata.clone();
    let prepared = prepare_required_constant(RequiredConstantRequest {
        input: RequiredConstantInput::Materialized(original.clone()),
        target: RequiredConstantTarget::ArrayVarchar,
        catalog: &fixture.catalog,
        current_database: "db",
        functions,
        sealed_functions: fixture.interpreter.sealed_functions(),
        sql_semantics: &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
        control: &control,
    })
    .unwrap();
    assert!(
        prepared.original_value().is_none(),
        "conversion is not an identity CV"
    );
    let expected_type = FunctionValueType::new(
        DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true))),
        false,
    );
    assert_eq!(prepared.value_type(), &expected_type);
    let value = fixture
        .interpreter
        .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window)
        .unwrap();
    assert_eq!(value.value_type(), &expected_type);
    assert_ne!(value.pool().backing_identity(), backing);
    let ValueKind::List(child) = value.value_type().value_type().kind() else {
        panic!()
    };
    assert!(matches!(child.kind(), ValueKind::String));
    {
        let view = value
            .utf8_list_observed(CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        assert_eq!(view.len(), 1);
        assert_eq!(
            view.item(0, CompilePhase::Validate, &control).unwrap(),
            None
        );
    }
    // Only the original input owns its old Field/metadata and selected ordinal.
    // The output's new Field is authored by the actual compiled conversion.
    assert_eq!(original.ordinal(), 1);
    assert_eq!(original.pool().backing_identity(), backing);
    assert_eq!(original.value_type(), &source_type);
    assert!(Arc::ptr_eq(original.pool().field_ref(), &field));
    assert_eq!(
        original.field().metadata()["source-owned"],
        "unknown-source"
    );
    let DataType::List(original_child) = original.field().data_type() else {
        panic!()
    };
    assert!(Arc::ptr_eq(original_child, &child_field));
    assert_eq!(original_child.metadata()["child-owned"], "unknown-source");
    assert!(
        matches!(original.value_type().value_type().kind(), ValueKind::List(child) if matches!(child.kind(), ValueKind::Scalar(DataType::Null)))
    );
    drop(value);
    drop(original);
    drop(pool);
    fixture.close();
}

impl Fixture {
    fn evaluate_ddl_property(
        &self,
        source: &str,
        value_type: novarocks_connector_types::DdlPropertyType,
        control: &SqlCompileControl,
    ) -> Result<
        crate::sql::property_evaluation::EvaluatedDdlProperties,
        crate::session_error::QueryServiceError,
    > {
        use crate::sql::{
            property_admit::DdlPropertyScope,
            property_evaluation::{
                DdlPropertyAssignment, DdlPropertyAssignmentValue, DdlPropertyEvaluationMode,
                evaluate_ddl_properties,
            },
        };
        use novarocks_connector_types::{DdlPropertyDeclaration, DdlPropertyValue};
        let expression = novarocks_sql_parser::parser::parse_expression(source).unwrap();
        let declaration =
            DdlPropertyDeclaration::new("value", value_type, DdlPropertyValue::Null, false)
                .unwrap();
        let assignments = [DdlPropertyAssignment {
            name: "value",
            name_span: expression.span(),
            span: expression.span(),
            value: DdlPropertyAssignmentValue::Expression(&expression),
        }];
        let semantics = novarocks_sql::sql_mode::SqlSemanticSettings::default();
        let scope = self.root.statement.clone();
        let mut port = crate::preparation::ddl_properties::DdlPropertyConstantEvaluator {
            catalog: &self.catalog,
            current_database: "db",
            functions: self.metadata.clone(),
            sql_semantics: &semantics,
            constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
            control,
            interpreter: &self.interpreter,
            scope: &scope,
            window: &self.window,
        };
        evaluate_ddl_properties(
            DdlPropertyScope::Table,
            DdlPropertyEvaluationMode::Create,
            source,
            &[declaration],
            &assignments,
            &mut port,
            control,
        )
    }
}

#[test]
fn required_ddl_property_port_runs_real_scalar_array_and_map_inputs() {
    use crate::sql::property_evaluation::DdlPropertyChange;
    use novarocks_connector_types::{DdlPropertyType as T, DdlPropertyValue as V};
    let fixture = Fixture::new(&[&Numeric, &Collection, &Value, &Conversion]);
    let control = SqlCompileControl::unbounded();
    for (source, target, expected) in [
        ("1 + 2", T::Integer, V::Integer(3)),
        ("false AND (1 / 0 = 1)", T::Boolean, V::Boolean(false)),
        ("CAST(1 AS BIGINT) + 2", T::Bigint, V::Bigint(3)),
        ("CAST(3 AS DOUBLE) / 2", T::Double, V::Double(1.5)),
        (
            "IF(TRUE, 'selected', 'other')",
            T::Varchar,
            V::Varchar("selected".into()),
        ),
        (
            "IF(TRUE, ARRAY['selected',NULL], ARRAY['other'])",
            T::ArrayVarchar,
            V::ArrayVarchar(vec![Some("selected".into()), None]),
        ),
        (
            "IF(FALSE, ARRAY['selected', NULL], ARRAY[CAST('other' AS VARCHAR(2))])",
            T::ArrayVarchar,
            V::ArrayVarchar(vec![Some("ot".into())]),
        ),
        (
            "MAP(IF(TRUE, ARRAY['first','second'], ARRAY['ignored','other']), IF(TRUE, ARRAY['value',NULL], ARRAY['ignored',NULL]))",
            T::MapVarcharVarchar,
            V::MapVarcharVarchar(vec![
                ("first".into(), Some("value".into())),
                ("second".into(), None),
            ]),
        ),
        (
            "MAP()",
            T::MapVarcharVarchar,
            V::MapVarcharVarchar(Vec::new()),
        ),
        (
            "MAP(ARRAY['only'], ARRAY[NULL])",
            T::MapVarcharVarchar,
            V::MapVarcharVarchar(vec![("only".into(), None)]),
        ),
    ] {
        let properties = fixture
            .evaluate_ddl_property(source, target, &control)
            .unwrap_or_else(|error| panic!("{source}: {error}"));
        let [property] = properties.properties() else {
            panic!("one evaluated property: {source}")
        };
        assert_eq!(property.name, "value");
        assert_eq!(
            property.change,
            DdlPropertyChange::Set(expected),
            "{source}"
        );
        drop(properties);
        assert_eq!(fixture.window.retained_payload_bytes(), 0, "{source}");
    }
    fixture.close();
}

#[test]
fn required_ddl_map_preserves_original_constructor_data_and_property_location() {
    use novarocks_connector_types::DdlPropertyType;
    let fixture = Fixture::new(&[&Collection]);
    let control = SqlCompileControl::unbounded();
    for (source, message) in [
        ("MAP(ARRAY['a'], ARRAY['x', 'y'])", "same length"),
        (
            "MAP(ARRAY['a', 'a'], ARRAY['x', 'y'])",
            "Duplicate map keys",
        ),
        (
            "MAP(ARRAY[CAST(NULL AS VARCHAR)], ARRAY['x'])",
            "map key cannot be null",
        ),
    ] {
        let error = fixture
            .evaluate_ddl_property(source, DdlPropertyType::MapVarcharVarchar, &control)
            .unwrap_err();
        assert!(error.message().contains(message), "{source}: {error}");
        let user = error.user_error().expect("property-domain validation");
        assert_eq!(user.code().as_str(), "sql.admit.invalid_table_property");
        assert!(user.location().is_some());
        let cause = error
            .failure_cause()
            .expect("original MAP construction failure");
        assert!(
            cause
                .downcast_ref::<novarocks_expression::RequiredExpressionRowError>()
                .is_some(),
            "{source}: {error}",
        );
        drop(error);
        assert_eq!(fixture.window.retained_payload_bytes(), 0, "{source}");
    }
    fixture.close();
}

#[test]
fn required_ddl_property_port_projects_real_input_errors_and_retains_control_resource() {
    use novarocks_connector_types::DdlPropertyType;
    let fixture = Fixture::new(&[&Numeric]);
    let control = SqlCompileControl::unbounded();
    for source in ["NULL", "missing_column", "(SELECT 1)", "1 / 0", "1.5"] {
        let error = fixture
            .evaluate_ddl_property(source, DdlPropertyType::Integer, &control)
            .unwrap_err();
        let user = error
            .user_error()
            .unwrap_or_else(|| panic!("{source}: {error}"));
        assert_eq!(
            user.code().as_str(),
            "sql.admit.invalid_table_property",
            "{source}"
        );
        assert!(user.location().is_some(), "{source}");
        drop(error);
    }
    struct Stop;
    impl novarocks_sql::compiler::SqlCancellationObservation for Stop {
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    let cancelled = SqlCompileControl::new(None, Arc::new(Stop));
    let error = fixture
        .evaluate_ddl_property("1 + 2", DdlPropertyType::Integer, &cancelled)
        .unwrap_err();
    assert_eq!(
        error.compile_control_error(),
        Some(CompileControlError::Cancelled)
    );
    drop(error);
    fixture.close();

    let fixture = Fixture::new(&[&Numeric]);
    let overflow = fixture.window.track_payload_bytes(u64::MAX).unwrap();
    let error = fixture
        .evaluate_ddl_property("1 + 2", DdlPropertyType::Integer, &control)
        .unwrap_err();
    let Some(CompileControlError::Source(source)) = error.compile_control_error() else {
        panic!("original result capacity failure")
    };
    assert_eq!(source.failure_fact().class(), FailureClass::Resource);
    assert!(
        source
            .downcast_ref::<crate::statement_error::StatementError>()
            .is_some()
    );
    assert!(
        error
            .user_error()
            .is_none_or(|user| user.code().as_str() != "sql.admit.invalid_table_property")
    );
    drop(error);
    drop(source);
    drop(overflow);
    fixture.close();
}

#[test]
fn required_array_child_buffers_keep_original_result_custody_until_last_alias_exits() {
    use arrow::array::{ListArray, StringViewArray};
    let fixture = Fixture::new(&[&Collection, &Conversion]);
    for sql in [
        "ARRAY['selected child', NULL]",
        "slice(ARRAY['discarded prefix', 'selected child', NULL], BIGINT '2', BIGINT '9223372036854775807')",
    ] {
        let prepared = fixture.prepare_core_array(sql, &SqlCompileControl::unbounded());
        let value = fixture
            .interpreter
            .evaluate(prepared, &fixture.root.statement.clone(), &fixture.window)
            .unwrap();
        let alias = value.pool().array().clone();
        drop(value);
        assert!(
            fixture.window.retained_payload_bytes() > 0,
            "the real Array alias still owns its original result custody"
        );
        {
            let array = alias.as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(array.value_offsets(), &[0, 2]);
            let items = array
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(items.value(0), "selected child");
            assert!(items.is_null(1));
        }
        drop(alias);
        assert_eq!(fixture.window.retained_payload_bytes(), 0);
    }
    fixture.close();
}

#[test]
fn table_procedure_retention_uses_the_original_required_constant_interpreter() {
    use crate::sql::{
        table_procedure::{BoundProcedureArgument, BoundProcedureValue},
        trino_table_command::bind_trino_table_execute,
    };
    use novarocks_connector_types::{ConnectorName, DdlPropertyValue};
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let fixture = Fixture::new(&[&Numeric, &Value]);
    let control = SqlCompileControl::unbounded();
    let semantics = novarocks_sql::sql_mode::SqlSemanticSettings::default();
    let scope = fixture.root.statement.clone();
    let connector = ConnectorName::parse("iceberg").unwrap();
    let mut port = crate::preparation::ddl_properties::DdlPropertyConstantEvaluator {
        catalog: &fixture.catalog,
        current_database: "db",
        functions: fixture.metadata.clone(),
        sql_semantics: &semantics,
        constant_policy: crate::preparation::completion_fixture::test_constant_policy(),
        control: &control,
        interpreter: &fixture.interpreter,
        scope: &scope,
        window: &fixture.window,
    };
    let source = "ALTER TABLE lake.ns.t EXECUTE expire_snapshots(retention_threshold => IF(TRUE, '7d', 'bad'), clean_expired_metadata => TRUE)";
    let TrinoStatement::TableExecute(statement) = parse_statement(source).unwrap() else {
        panic!("expected ALTER TABLE EXECUTE");
    };
    let bound =
        bind_trino_table_execute(source, &statement, &connector, &mut port, "lake", &control)
            .unwrap();
    let mut arguments = bound.arguments();
    assert!(matches!(
        arguments.next().unwrap().1,
        BoundProcedureArgument::Present { value: BoundProcedureValue::RetentionDuration(duration), .. }
            if duration.rounded_millis() == Some(604_800_000)
    ));
    assert!(matches!(
        arguments.nth(1).unwrap().1,
        BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::Boolean(true)),
            ..
        }
    ));
    let selected_error = fixture
        .evaluate(
            "IF(1 / 0 = 1, NULL, NULL)",
            RequiredConstantTarget::Timestamp,
        )
        .unwrap_err();
    let SqlConstantEvaluationError::Source(cause) = selected_error else {
        panic!("expected the actual selected row error: {selected_error}");
    };
    assert_eq!(cause.failure_fact().class(), FailureClass::Data);
    let selected = cause
        .downcast_ref::<RequiredExpressionRowError>()
        .expect("original required row");
    assert_eq!(selected.error().selected_ordinal(), 0);
    assert_eq!(selected.batch_row(), 0);
    drop(cause);

    let inactive = fixture
        .evaluate(
            "IF(FALSE AND (1 / 0 = 1), NULL, NULL)",
            RequiredConstantTarget::Timestamp,
        )
        .unwrap();
    assert_eq!(inactive.value_type().data_type(), &DataType::Null);
    assert!(
        inactive
            .is_null_observed(CompilePhase::Validate, &control)
            .unwrap()
    );
    drop(inactive);
    fixture.close();
}
