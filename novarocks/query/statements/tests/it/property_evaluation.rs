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

//! QA projection tests. The port supplies already checked constants; it does
//! not stand in for the FE compiler, execution, or connector property policy.

use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, ListBuilder,
        MapBuilder, StringArray, StringBuilder,
    },
    datatypes::Field,
};
use novarocks_connector_types::{
    DdlPropertyDeclaration, DdlPropertyType as Type, DdlPropertyValue as Value,
};
use novarocks_constant_types::{ConstantPool, ConstantValue};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::{
    session_error::{QueryServiceError, QueryServiceErrorKind},
    sql::{
        property_admit::DdlPropertyScope,
        property_evaluation::*,
        session::registry::{
            SessionCatalogPropertyAdmission, SessionCatalogPropertyPort, SessionPropertyRegistry,
        },
    },
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl, ValueLogicalType,
};
use novarocks_sql::compiler::RequiredConstantTarget as Target;
use novarocks_sql_parser::{SYNTHETIC, Span, ast::Expr, parser::parse_expression};
use novarocks_user_error::{ErrorPhase, RetryClass};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Default)]
struct Control {
    stop: AtomicBool,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        if self.stop.load(Ordering::SeqCst) {
            Err(CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}
fn constant(array: ArrayRef, logical: ValueLogicalType) -> ConstantValue {
    assert_eq!(array.len(), 2);
    let mut field = Arc::new(
        Field::new("source_property", array.data_type().clone(), true).with_metadata(
            HashMap::from([("original-provider".into(), "retained".into())]),
        ),
    );
    let ty = if logical == ValueLogicalType::Physical {
        FunctionValueType::try_from_field(&field).unwrap()
    } else {
        FunctionValueType::try_with_logical_type(array.data_type().clone(), true, logical).unwrap()
    };
    if logical != ValueLogicalType::Physical {
        let declared = ty.try_to_field("source_property").unwrap();
        let mut metadata = declared.metadata().clone();
        metadata.insert("original-provider", "retained");
        field = Arc::new(declared.with_metadata(metadata));
    }
    let policy = novarocks_constant_types::ConstantValidation::bounded(
        novarocks_constant_types::ConstantPolicy {
            max_rows: 2,
            max_array_nodes: 32,
            max_logical_elements: 4096,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 16,
            max_type_nodes: 64,
            max_dictionary_depth: 8,
            max_metadata_bytes: 1 << 16,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        },
    );
    let pool = ConstantPool::try_new(
        field.clone(),
        ty.clone(),
        array.to_data(),
        policy,
        CompilePhase::Validate,
        &Control::default(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(pool.field_ref(), &field));
    assert_eq!(pool.value_type(), &ty);
    let value = pool.value(1).unwrap();
    assert_eq!(value.ordinal(), 1);
    assert_eq!(value.pool().backing_identity(), pool.backing_identity());
    assert_eq!(value.field().metadata()["original-provider"], "retained");
    value
}
fn text(value: Option<&str>) -> ConstantValue {
    constant(
        Arc::new(StringArray::from(vec![Some("unused first row"), value])),
        ValueLogicalType::Physical,
    )
}
fn strings() -> ConstantValue {
    let mut builder = ListBuilder::new(StringBuilder::new());
    builder.values().append_value("unused row");
    builder.append(true);
    builder.values().append_value("bucket(id, 8)");
    builder.values().append_null();
    builder.values().append_value("中");
    builder.append(true);
    constant(Arc::new(builder.finish()), ValueLogicalType::Physical)
}
struct Call<'a> {
    expression: &'a Expr,
    target: Target,
    result: Result<ConstantValue, DdlPropertyConstantError>,
}
struct Port<'a> {
    calls: VecDeque<Call<'a>>,
    seen: Vec<*const Expr>,
    stop_after: Option<&'a Control>,
}
impl<'a> Port<'a> {
    fn new(calls: Vec<Call<'a>>) -> Self {
        Self {
            calls: calls.into(),
            seen: vec![],
            stop_after: None,
        }
    }
    fn exhausted(&self) {
        assert!(self.calls.is_empty());
    }
}
impl DdlPropertyConstantPort for Port<'_> {
    fn evaluate(
        &mut self,
        expression: &Expr,
        target: Target,
    ) -> Result<ConstantValue, DdlPropertyConstantError> {
        let call = self.calls.pop_front().expect("no unexpected computation");
        assert!(
            std::ptr::eq(expression, call.expression),
            "actual original borrowed expression, not a clone or equal occurrence"
        );
        assert_eq!(target, call.target);
        self.seen.push(expression);
        if let Ok(value) = &call.result {
            assert_eq!(value.ordinal(), 1);
            assert_eq!(value.field().metadata()["original-provider"], "retained");
            let alias = value.clone();
            assert!(Arc::ptr_eq(
                alias.pool().field_ref(),
                value.pool().field_ref()
            ));
            assert_eq!(
                alias.pool().backing_identity(),
                value.pool().backing_identity()
            );
            assert_eq!(alias.value_type(), value.value_type());
        }
        if let Some(control) = self.stop_after {
            control.stop.store(true, Ordering::SeqCst);
        }
        call.result
    }
}
fn declaration(name: &str, ty: Type, default: Value) -> DdlPropertyDeclaration {
    DdlPropertyDeclaration::new(name, ty, default, false).unwrap()
}
fn assignment<'a>(name: &'a str, expression: &'a Expr) -> DdlPropertyAssignment<'a> {
    // These are programmatic borrowed assignments, not a DDL parser fixture.
    // Only the expression range is claimed as parsed source custody here.
    DdlPropertyAssignment {
        name,
        name_span: SYNTHETIC,
        span: expression.span(),
        value: DdlPropertyAssignmentValue::Expression(expression),
    }
}
fn reset(name: &str) -> DdlPropertyAssignment<'_> {
    DdlPropertyAssignment {
        name,
        name_span: SYNTHETIC,
        span: SYNTHETIC,
        value: DdlPropertyAssignmentValue::Default { span: SYNTHETIC },
    }
}
fn evaluate(
    declarations: &[DdlPropertyDeclaration],
    assignments: &[DdlPropertyAssignment<'_>],
    port: &mut Port<'_>,
    mode: DdlPropertyEvaluationMode,
) -> Result<EvaluatedDdlProperties, QueryServiceError> {
    evaluate_ddl_properties(
        DdlPropertyScope::Table,
        mode,
        "source",
        declarations,
        assignments,
        port,
        &Control::default(),
    )
}

#[test]
fn ddl_property_defaults_resets_absence_and_declaration_order_are_distinct() {
    let expression = parse_expression("'selected'").unwrap();
    let declarations = [
        declaration("first", Type::Varchar, Value::Varchar("default".into())),
        declaration("nullable", Type::Varchar, Value::Null),
        declaration("last", Type::Boolean, Value::Boolean(true)),
    ];
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(text(Some("selected"))),
    }]);
    let result = evaluate(
        &declarations,
        &[assignment("FIRST", &expression)],
        &mut port,
        DdlPropertyEvaluationMode::Create,
    )
    .unwrap();
    port.exhausted();
    assert_eq!(
        result.into_properties(),
        vec![
            EvaluatedDdlProperty {
                name: "first".into(),
                change: DdlPropertyChange::Set(Value::Varchar("selected".into()))
            },
            EvaluatedDdlProperty {
                name: "last".into(),
                change: DdlPropertyChange::Set(Value::Boolean(true))
            }
        ]
    );
    let mut port = Port::new(vec![]);
    let result = evaluate(
        &declarations,
        &[reset("last"), reset("nullable")],
        &mut port,
        DdlPropertyEvaluationMode::Alter,
    )
    .unwrap();
    assert_eq!(
        result.into_properties(),
        vec![
            EvaluatedDdlProperty {
                name: "nullable".into(),
                change: DdlPropertyChange::Reset(Value::Null)
            },
            EvaluatedDdlProperty {
                name: "last".into(),
                change: DdlPropertyChange::Reset(Value::Boolean(true))
            }
        ]
    );
    assert!(
        evaluate(
            &declarations,
            &[],
            &mut port,
            DdlPropertyEvaluationMode::Alter
        )
        .unwrap()
        .properties()
        .is_empty()
    );
    let result = evaluate(
        &declarations,
        &[reset("nullable")],
        &mut port,
        DdlPropertyEvaluationMode::Create,
    )
    .unwrap();
    assert_eq!(result.properties().len(), 2);
    assert!(
        result
            .properties()
            .iter()
            .all(|value| value.name != "nullable")
    );
    port.exhausted();
    let declarations = [declaration(
        "map_default",
        Type::MapVarcharVarchar,
        Value::MapVarcharVarchar(vec![
            ("key".into(), None),
            ("key".into(), Some("not overwritten".into())),
        ]),
    )];
    let error = evaluate(
        &declarations,
        &[],
        &mut port,
        DdlPropertyEvaluationMode::Create,
    )
    .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::Internal);
    assert!(error.message().contains("duplicate map keys"));
}

#[test]
fn ddl_property_selected_values_preserve_full_targets_and_nullable_children() {
    let cases: Vec<(Type, Target, ConstantValue, Value)> = vec![
        (
            Type::Boolean,
            Target::Boolean,
            constant(
                Arc::new(BooleanArray::from(vec![Some(false), Some(true)])),
                ValueLogicalType::Physical,
            ),
            Value::Boolean(true),
        ),
        (
            Type::Integer,
            Target::Integer,
            constant(
                Arc::new(Int32Array::from(vec![Some(8), Some(i32::MIN)])),
                ValueLogicalType::Physical,
            ),
            Value::Integer(i32::MIN),
        ),
        (
            Type::Bigint,
            Target::Bigint,
            constant(
                Arc::new(Int64Array::from(vec![Some(8), Some(i64::MAX)])),
                ValueLogicalType::Physical,
            ),
            Value::Bigint(i64::MAX),
        ),
        (
            Type::Double,
            Target::Double,
            constant(
                Arc::new(Float64Array::from(vec![Some(8.0), Some(-0.0)])),
                ValueLogicalType::Physical,
            ),
            Value::Double(-0.0),
        ),
        (
            Type::Varchar,
            Target::Varchar,
            text(Some("selected中")),
            Value::Varchar("selected中".into()),
        ),
        (
            Type::ArrayVarchar,
            Target::ArrayVarchar,
            strings(),
            Value::ArrayVarchar(vec![Some("bucket(id, 8)".into()), None, Some("中".into())]),
        ),
    ];
    for (ty, target, value, expected) in cases {
        let expression = parse_expression("original_value").unwrap();
        let original_type = value.value_type().clone();
        let original_field = value.pool().field_ref().clone();
        let original_backing = value.pool().backing_identity();
        let retained = value.clone();
        let mut port = Port::new(vec![Call {
            expression: &expression,
            target,
            result: Ok(value),
        }]);
        let result = evaluate(
            &[declaration("p", ty, Value::Null)],
            &[assignment("p", &expression)],
            &mut port,
            DdlPropertyEvaluationMode::Alter,
        )
        .unwrap();
        port.exhausted();
        assert_eq!(
            result.properties()[0].change,
            DdlPropertyChange::Set(expected)
        );
        if let DdlPropertyChange::Set(Value::Double(value)) = &result.properties()[0].change {
            assert_eq!(value.to_bits(), (-0.0f64).to_bits());
        }
        assert!(Arc::ptr_eq(retained.pool().field_ref(), &original_field));
        assert_eq!(retained.value_type(), &original_type);
        assert_eq!(retained.pool().backing_identity(), original_backing);
        assert_eq!(retained.ordinal(), 1);
    }
}

#[test]
fn ddl_catalog_keys_are_unmodified_and_default_and_whole_null_are_rejected() {
    let expression = parse_expression("'payload'").unwrap();
    let mut port = Port::new(vec![
        Call {
            expression: &expression,
            target: Target::Varchar,
            result: Ok(text(Some("payload"))),
        },
        Call {
            expression: &expression,
            target: Target::Varchar,
            result: Ok(text(Some("different"))),
        },
    ]);
    let result = evaluate_ddl_properties(
        DdlPropertyScope::Catalog,
        DdlPropertyEvaluationMode::Create,
        "'payload'",
        &[],
        &[
            assignment("MixedKey", &expression),
            assignment("mixedkey", &expression),
        ],
        &mut port,
        &Control::default(),
    )
    .unwrap();
    port.exhausted();
    assert_eq!(result.properties()[0].name, "MixedKey");
    assert_eq!(result.properties()[1].name, "mixedkey");
    let mut port = Port::new(vec![]);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Catalog,
        DdlPropertyEvaluationMode::Alter,
        "",
        &[],
        &[reset("MixedKey")],
        &mut port,
        &Control::default(),
    )
    .unwrap_err();
    assert_eq!(
        error.user_error().unwrap(),
        &DdlPropertyScope::Catalog.to_user_error(
            "",
            SYNTHETIC,
            "Catalog property DEFAULT is not supported"
        )
    );
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(text(None)),
    }]);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Catalog,
        DdlPropertyEvaluationMode::Create,
        "'payload'",
        &[],
        &[assignment("MixedKey", &expression)],
        &mut port,
        &Control::default(),
    )
    .unwrap_err();
    assert!(error.message().contains("cannot be NULL"));
    port.exhausted();
}

#[test]
fn ddl_map_projects_the_original_complete_result_in_order() {
    let expression =
        parse_expression("IF(TRUE, MAP(ARRAY['a', 'b'], ARRAY['x', NULL]), MAP())").unwrap();
    let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    map.keys().append_value("unused key");
    map.values().append_value("unused value");
    map.append(true).unwrap();
    map.keys().append_value("a");
    map.values().append_value("x");
    map.keys().append_value("b");
    map.values().append_null();
    map.append(true).unwrap();

    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::MapVarcharVarchar,
        result: Ok(constant(Arc::new(map.finish()), ValueLogicalType::Physical)),
    }]);
    let declarations = [declaration(
        "extra_properties",
        Type::MapVarcharVarchar,
        Value::Null,
    )];
    let assignments = [assignment("extra_properties", &expression)];
    let result = evaluate(
        &declarations,
        &assignments,
        &mut port,
        DdlPropertyEvaluationMode::Alter,
    )
    .unwrap();
    port.exhausted();
    assert_eq!(
        result.properties()[0].change,
        DdlPropertyChange::Set(Value::MapVarcharVarchar(vec![
            ("a".into(), Some("x".into())),
            ("b".into(), None),
        ]))
    );

    let refusal = QueryServiceError::new(
        QueryServiceErrorKind::Unsupported,
        "original value computation unavailable",
    );
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::MapVarcharVarchar,
        result: Err(DdlPropertyConstantError::Failure(refusal.clone())),
    }]);
    assert_eq!(
        evaluate(
            &declarations,
            &assignments,
            &mut port,
            DdlPropertyEvaluationMode::Alter,
        )
        .unwrap_err(),
        refusal,
    );
    port.exhausted();

    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::MapVarcharVarchar,
        result: Ok(text(Some("not a declared map"))),
    }]);
    let mismatch = evaluate(
        &declarations,
        &assignments,
        &mut port,
        DdlPropertyEvaluationMode::Alter,
    )
    .unwrap_err();
    assert!(
        mismatch
            .message()
            .contains("different complete target type")
    );
    port.exhausted();
}

#[test]
fn ddl_property_user_errors_do_not_consume_later_or_duplicate_expressions() {
    let first = parse_expression("first_value").unwrap();
    let second = parse_expression("second_value").unwrap();
    let declarations = [declaration("known", Type::Varchar, Value::Null)];
    let mut port = Port::new(vec![]);
    assert!(
        evaluate(
            &declarations,
            &[reset("unknown")],
            &mut port,
            DdlPropertyEvaluationMode::Alter
        )
        .unwrap_err()
        .message()
        .contains("Unknown property")
    );
    port.exhausted();
    let mut port = Port::new(vec![Call {
        expression: &first,
        target: Target::Varchar,
        result: Ok(text(Some("first"))),
    }]);
    assert!(
        evaluate(
            &declarations,
            &[assignment("KNOWN", &first), assignment("known", &second)],
            &mut port,
            DdlPropertyEvaluationMode::Alter
        )
        .unwrap_err()
        .message()
        .contains("Duplicate property")
    );
    port.exhausted();
    let mut port = Port::new(vec![Call {
        expression: &first,
        target: Target::Varchar,
        result: Ok(text(None)),
    }]);
    assert!(
        evaluate(
            &declarations,
            &[assignment("known", &first)],
            &mut port,
            DdlPropertyEvaluationMode::Alter
        )
        .unwrap_err()
        .message()
        .contains("cannot be NULL")
    );
    port.exhausted();
}

#[test]
fn ddl_property_port_contract_and_original_failures_are_not_scope_data_errors() {
    let expression = parse_expression("original_value").unwrap();
    let declarations = [declaration("p", Type::Varchar, Value::Null)];
    // An admitted JSON constant must preserve its own complete domain.
    let json = constant(
        Arc::new(arrow::array::LargeBinaryArray::from(vec![
            b"\x02\x20"
                .as_slice();
            2
        ])),
        ValueLogicalType::Json,
    );
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(json),
    }]);
    let error = evaluate(
        &declarations,
        &[assignment("p", &expression)],
        &mut port,
        DdlPropertyEvaluationMode::Alter,
    )
    .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::Internal);
    assert!(error.user_error().is_none());
    port.exhausted();
    let json_child = FunctionValueType::try_with_logical_type(
        arrow::datatypes::DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap()
    .try_to_field("item")
    .unwrap();
    let mut builder =
        ListBuilder::new(arrow::array::LargeBinaryBuilder::new()).with_field(json_child);
    builder.values().append_value(b"\x02\x20");
    builder.append(true);
    builder.values().append_value(b"\x02\x80\x01\x00");
    builder.append(true);
    let json_list = constant(Arc::new(builder.finish()), ValueLogicalType::Physical);
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::ArrayVarchar,
        result: Ok(json_list),
    }]);
    let error = evaluate(
        &[declaration("p", Type::ArrayVarchar, Value::Null)],
        &[assignment("p", &expression)],
        &mut port,
        DdlPropertyEvaluationMode::Alter,
    )
    .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::Internal);
    assert!(error.user_error().is_none());
    port.exhausted();
    let cause = SharedFailureCause::new(novarocks_connector_types::ConnectorError::new(
        novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
        "original property computation data failure",
    ));
    for original in [
        QueryServiceError::from_compile_control(CompileControlError::Cancelled),
        QueryServiceError::from_failure_cause(cause.clone()),
        QueryServiceError::new(
            QueryServiceErrorKind::Unsupported,
            "original selected capability refusal",
        ),
    ] {
        let mut port = Port::new(vec![Call {
            expression: &expression,
            target: Target::Varchar,
            result: Err(DdlPropertyConstantError::Failure(original.clone())),
        }]);
        assert_eq!(
            evaluate(
                &declarations,
                &[assignment("p", &expression)],
                &mut port,
                DdlPropertyEvaluationMode::Alter
            )
            .unwrap_err(),
            original
        );
        port.exhausted();
    }
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Err(DdlPropertyConstantError::invalid_value_with_cause(
            "original invalid expression",
            cause.clone(),
        )),
    }]);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        "original_value",
        &declarations,
        &[assignment("p", &expression)],
        &mut port,
        &Control::default(),
    )
    .unwrap_err();
    assert_eq!(
        error.user_error().unwrap(),
        &DdlPropertyScope::Table.to_user_error(
            "original_value",
            expression.span(),
            "original invalid expression"
        )
    );
    assert_eq!(error.failure_cause(), Some(&cause));
    port.exhausted();
}

#[test]
fn ddl_property_control_refuses_before_port_and_after_actual_port_return() {
    let expression = parse_expression("original_value").unwrap();
    let declarations = [declaration("p", Type::Varchar, Value::Null)];
    let control = Control {
        stop: AtomicBool::new(true),
    };
    let mut port = Port::new(vec![]);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        "original_value",
        &declarations,
        &[assignment("p", &expression)],
        &mut port,
        &control,
    )
    .unwrap_err();
    assert_eq!(
        error.compile_control_error(),
        Some(CompileControlError::Cancelled)
    );
    port.exhausted();
    let control = Control::default();
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(text(Some("selected"))),
    }]);
    port.stop_after = Some(&control);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        "original_value",
        &declarations,
        &[assignment("p", &expression)],
        &mut port,
        &control,
    )
    .unwrap_err();
    assert_eq!(
        error.compile_control_error(),
        Some(CompileControlError::Cancelled)
    );
    assert_eq!(port.seen.len(), 1);
    port.exhausted();
}

#[test]
fn typed_catalog_duplicate_stops_before_evaluating_the_second_property() {
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let source = "CREATE CATALOG warehouse USING iceberg WITH (same = 'first', same = 'second')";
    let TrinoStatement::CreateCatalog(statement) = parse_statement(source).unwrap() else {
        panic!("expected typed CREATE CATALOG");
    };
    let first = statement.properties[0].value.as_ref().unwrap();
    let expected = DdlPropertyScope::Catalog.to_user_error(
        source,
        statement.properties[1].name.span,
        "Duplicate property 'same'",
    );
    let mut port = Port::new(vec![Call {
        expression: first,
        target: Target::Varchar,
        result: Ok(text(Some("first evaluated"))),
    }]);
    let error = prepare_trino_create_catalog(source, &statement, &mut port, &Control::default())
        .unwrap_err();
    assert_eq!(error.user_error(), Some(&expected));
    assert_eq!(port.seen, [std::ptr::from_ref(first)]);
    port.exhausted();
}

struct NamePolicy {
    checked: Vec<String>,
    reject: Option<(&'static str, QueryServiceError)>,
}
impl DdlPropertyNamePolicy for NamePolicy {
    fn check_unknown_property(&mut self, canonical: &str) -> Result<(), QueryServiceError> {
        self.checked.push(canonical.to_owned());
        match &self.reject {
            Some((name, error)) if *name == canonical => Err(error.clone()),
            _ => Ok(()),
        }
    }
}

#[test]
fn ddl_property_name_policy_does_not_preempt_an_earlier_original_port_failure() {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    let first = parse_expression("first_value").unwrap();
    let later = parse_expression("later_value").unwrap();
    let original =
        QueryServiceError::from_failure_cause(SharedFailureCause::new(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "original property source failure",
        )));
    let recognized =
        QueryServiceError::from_failure_cause(SharedFailureCause::new(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "recognized property has no writer",
        )));
    let mut policy = NamePolicy {
        checked: vec![],
        reject: Some(("sorted_by", recognized)),
    };
    let mut port = Port::new(vec![Call {
        expression: &first,
        target: Target::Varchar,
        result: Err(DdlPropertyConstantError::Failure(original.clone())),
    }]);
    let actual = evaluate_ddl_properties_with_name_policy(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        "source",
        &[declaration("known", Type::Varchar, Value::Null)],
        &[assignment("known", &first), assignment("SORTED_BY", &later)],
        &mut port,
        &Control::default(),
        &mut policy,
    )
    .unwrap_err();
    assert_eq!(actual, original);
    assert!(policy.checked.is_empty());
    assert_eq!(port.seen, vec![&first as *const Expr]);
    port.exhausted();
}

#[test]
fn ddl_property_name_policy_returns_the_original_recognized_capability_cause() {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_failure_types::FailureProjection;
    let expression = parse_expression("not_computed").unwrap();
    let cause = SharedFailureCause::new(ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "recognized property has no writer",
    ));
    let original = QueryServiceError::from_failure_cause(cause.clone());
    let mut policy = NamePolicy {
        checked: vec![],
        reject: Some(("sorted_by", original.clone())),
    };
    let mut port = Port::new(vec![]);
    let actual = evaluate_ddl_properties_with_name_policy(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Create,
        "source",
        &[],
        &[assignment("SORTED_BY", &expression)],
        &mut port,
        &Control::default(),
        &mut policy,
    )
    .unwrap_err();
    assert_eq!(actual, original);
    assert_eq!(policy.checked, ["sorted_by"]);
    let retained = actual.failure_cause().unwrap();
    assert_eq!(retained.failure_fact(), cause.failure_fact());
    assert_eq!(
        retained.downcast_ref::<ConnectorError>().unwrap().kind(),
        ConnectorErrorKind::Unsupported
    );
    assert!(std::ptr::eq(
        retained.downcast_ref::<ConnectorError>().unwrap(),
        cause.downcast_ref::<ConnectorError>().unwrap(),
    ));
    assert!(port.seen.is_empty());
    port.exhausted();
}

#[test]
fn ddl_property_name_policy_ok_still_rejects_unknown_at_the_original_scope_and_site() {
    let expression = parse_expression("not_computed").unwrap();
    let source = "  UNKNOWN";
    let span = novarocks_sql_parser::Span::new(2, source.len());
    // This input explicitly authors its name extent; no DDL parser custody is
    // asserted for the separately parsed, unevaluated value expression.
    let input = DdlPropertyAssignment {
        name: "UNKNOWN",
        name_span: span,
        span,
        value: DdlPropertyAssignmentValue::Expression(&expression),
    };
    for scope in [
        DdlPropertyScope::Table,
        DdlPropertyScope::Schema,
        DdlPropertyScope::MaterializedView,
        DdlPropertyScope::Analyze,
        DdlPropertyScope::Branch,
    ] {
        let mut policy = NamePolicy {
            checked: vec![],
            reject: None,
        };
        let mut port = Port::new(vec![]);
        let actual = evaluate_ddl_properties_with_name_policy(
            scope,
            DdlPropertyEvaluationMode::Alter,
            source,
            &[],
            &[input],
            &mut port,
            &Control::default(),
            &mut policy,
        )
        .unwrap_err();
        assert_eq!(
            actual.user_error().unwrap(),
            &scope.to_user_error(source, span, "Unknown property 'unknown'")
        );
        assert_eq!(policy.checked, ["unknown"]);
        assert!(port.seen.is_empty());
        let original = evaluate_ddl_properties(
            scope,
            DdlPropertyEvaluationMode::Alter,
            source,
            &[],
            &[input],
            &mut port,
            &Control::default(),
        )
        .unwrap_err();
        assert_eq!(actual, original);
        port.exhausted();
    }
}

#[test]
fn ddl_property_name_policy_bypasses_known_duplicate_and_dynamic_catalog_names() {
    let expression = parse_expression("'retained'").unwrap();
    let rejected = QueryServiceError::new(QueryServiceErrorKind::Unsupported, "must not be called");
    let mut policy = NamePolicy {
        checked: vec![],
        reject: Some(("known", rejected)),
    };
    let declarations = [declaration("known", Type::Varchar, Value::Null)];
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(text(Some("retained"))),
    }]);
    let result = evaluate_ddl_properties_with_name_policy(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        "source",
        &declarations,
        &[assignment("KNOWN", &expression)],
        &mut port,
        &Control::default(),
        &mut policy,
    )
    .unwrap();
    assert_eq!(
        result.properties(),
        &[EvaluatedDdlProperty {
            name: "known".into(),
            change: DdlPropertyChange::Set(Value::Varchar("retained".into())),
        }]
    );
    assert!(policy.checked.is_empty());
    port.exhausted();
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(text(Some("retained"))),
    }]);
    let error = evaluate_ddl_properties_with_name_policy(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        "source",
        &declarations,
        &[
            assignment("KNOWN", &expression),
            assignment("known", &expression),
        ],
        &mut port,
        &Control::default(),
        &mut policy,
    )
    .unwrap_err();
    assert_eq!(
        error.user_error().unwrap(),
        &DdlPropertyScope::Table.to_user_error("source", SYNTHETIC, "Duplicate property 'known'")
    );
    assert!(policy.checked.is_empty());
    assert_eq!(port.seen.len(), 1);
    port.exhausted();
    let mut policy = NamePolicy {
        checked: vec![],
        reject: Some((
            "sorted_by",
            QueryServiceError::new(
                QueryServiceErrorKind::Unsupported,
                "not a Catalog declaration",
            ),
        )),
    };
    let mut port = Port::new(vec![
        Call {
            expression: &expression,
            target: Target::Varchar,
            result: Ok(text(Some("first"))),
        },
        Call {
            expression: &expression,
            target: Target::Varchar,
            result: Ok(text(Some("second"))),
        },
    ]);
    let result = evaluate_ddl_properties_with_name_policy(
        DdlPropertyScope::Catalog,
        DdlPropertyEvaluationMode::Create,
        "source",
        &[],
        &[
            assignment("sorted_by", &expression),
            assignment("SORTED_BY", &expression),
        ],
        &mut port,
        &Control::default(),
        &mut policy,
    )
    .unwrap();
    assert_eq!(
        result
            .properties()
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        ["sorted_by", "SORTED_BY"]
    );
    assert!(policy.checked.is_empty());
    assert_eq!(port.seen.len(), 2);
    port.exhausted();
}

#[test]
fn evaluated_properties_preserve_selected_values_defaults_and_order() {
    let cases = vec![
        (
            Type::Integer,
            Target::Integer,
            Value::Integer(i32::MAX),
            constant(
                Arc::new(Int32Array::from(vec![Some(0), Some(i32::MAX)])),
                ValueLogicalType::Physical,
            ),
        ),
        (
            Type::Varchar,
            Target::Varchar,
            Value::Varchar("actual中".into()),
            text(Some("actual中")),
        ),
        (
            Type::ArrayVarchar,
            Target::ArrayVarchar,
            Value::ArrayVarchar(vec![Some("bucket(id, 8)".into()), None, Some("中".into())]),
            strings(),
        ),
    ];
    for (value_type, target, expected, checked) in cases {
        let source = "actual_value";
        let expression = parse_expression(source).unwrap();
        let declarations = [
            declaration("before", Type::Boolean, Value::Boolean(true)),
            declaration("chosen", value_type, Value::Null),
        ];
        let mut port = Port::new(vec![Call {
            expression: &expression,
            target,
            result: Ok(checked),
        }]);
        let evaluated = evaluate_ddl_properties(
            DdlPropertyScope::Table,
            DdlPropertyEvaluationMode::Create,
            source,
            &declarations,
            &[assignment("CHOSEN", &expression)],
            &mut port,
            &Control::default(),
        )
        .unwrap();
        port.exhausted();
        assert_eq!(
            evaluated.properties(),
            &[
                EvaluatedDdlProperty {
                    name: "before".into(),
                    change: DdlPropertyChange::Set(Value::Boolean(true))
                },
                EvaluatedDdlProperty {
                    name: "chosen".into(),
                    change: DdlPropertyChange::Set(expected)
                },
            ]
        );
    }
}

#[test]
fn evaluated_property_keeps_control_and_expression_failure_precedence() {
    struct StopCopy {
        cause: SharedFailureCause,
        stopped: AtomicBool,
    }
    impl PureCompileControl for StopCopy {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            assert!(
                !self.stopped.load(Ordering::SeqCst),
                "no callback after original refusal"
            );
            if units == 256 {
                self.stopped.store(true, Ordering::SeqCst);
                return Err(CompileControlError::Source(self.cause.clone()));
            }
            Ok(())
        }
    }
    let cause = SharedFailureCause::new(novarocks_connector_types::ConnectorError::new(
        novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
        "original property preparation control source",
    ));
    let control = StopCopy {
        cause: cause.clone(),
        stopped: AtomicBool::new(false),
    };
    let source = "actual_value";
    let expression = parse_expression(source).unwrap();
    let large = "x".repeat(600);
    let declarations = [
        declaration("first", Type::Varchar, Value::Null),
        declaration("later", Type::Integer, Value::Null),
    ];
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Ok(text(Some(&large))),
    }]);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        source,
        &declarations,
        &[
            assignment("first", &expression),
            assignment("later", &expression),
        ],
        &mut port,
        &control,
    )
    .unwrap_err();
    assert!(control.stopped.load(Ordering::SeqCst));
    assert_eq!(
        error.compile_control_error(),
        Some(CompileControlError::Source(cause))
    );
    assert!(
        error
            .user_error()
            .is_none_or(|user| user.code().as_str() != "sql.admit.invalid_table_property")
    );
    port.exhausted();
    let original = QueryServiceError::new(
        QueryServiceErrorKind::Unsupported,
        "original required expression unavailable",
    );
    let mut port = Port::new(vec![Call {
        expression: &expression,
        target: Target::Varchar,
        result: Err(DdlPropertyConstantError::Failure(original.clone())),
    }]);
    let error = evaluate_ddl_properties(
        DdlPropertyScope::Table,
        DdlPropertyEvaluationMode::Alter,
        source,
        &declarations,
        &[
            assignment("first", &expression),
            assignment("later", &expression),
        ],
        &mut port,
        &Control::default(),
    )
    .unwrap_err();
    assert_eq!(error, original);
    port.exhausted();
}

#[test]
fn trino_catalog_using_is_independent_of_original_with_arguments() {
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let source = "CREATE CATALOG IF NOT EXISTS Warehouse USING iceberg COMMENT 'kept by parser' \
                  WITH (\"Mixed Key\" = coalesce('source', 'other'), \"Value\" = 'source')";
    let TrinoStatement::CreateCatalog(statement) = parse_statement(source).unwrap() else {
        panic!("real CREATE CATALOG");
    };
    assert_eq!(statement.comment.as_deref(), Some("kept by parser"));
    let mut port = Port::new(vec![
        Call {
            expression: statement.properties[0].value.as_ref().unwrap(),
            target: Target::Varchar,
            result: Ok(text(Some(" value with both spaces "))),
        },
        Call {
            expression: statement.properties[1].value.as_ref().unwrap(),
            target: Target::Varchar,
            result: Ok(text(Some("selected中"))),
        },
    ]);
    let actual = prepare_trino_create_catalog(source, &statement, &mut port, &Control::default())
        .expect("prepare owned configuration facts");
    port.exhausted();
    assert!(actual.if_not_exists);
    assert_eq!(actual.name, "Warehouse");
    assert_eq!(actual.connector_name, "iceberg");
    assert_eq!(
        actual.properties,
        vec![
            ("Mixed Key".into(), " value with both spaces ".into()),
            ("Value".into(), "selected中".into()),
        ]
    );
}

#[test]
fn trino_catalog_evaluates_properties_in_order_and_rejects_default_at_its_assignment() {
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let source =
        "CREATE CATALOG warehouse USING iceberg WITH (setting = 'good', warehouse = DEFAULT)";
    let TrinoStatement::CreateCatalog(statement) = parse_statement(source).unwrap() else {
        panic!("real CREATE CATALOG");
    };
    let original = statement.properties[0].value.as_ref().unwrap();
    let expected = DdlPropertyScope::Catalog.to_user_error(
        source,
        statement.properties[1].span,
        "Catalog property DEFAULT is not supported",
    );
    let mut port = Port::new(vec![Call {
        expression: original,
        target: Target::Varchar,
        result: Ok(text(Some("good"))),
    }]);
    let actual = prepare_trino_create_catalog(source, &statement, &mut port, &Control::default())
        .unwrap_err();
    assert_eq!(actual.user_error(), Some(&expected));
    port.exhausted();
    assert_eq!(port.seen, [std::ptr::from_ref(original)]);

    let original_failure =
        QueryServiceError::new(QueryServiceErrorKind::Unavailable, "original source");
    let mut port = Port::new(vec![Call {
        expression: original,
        target: Target::Varchar,
        result: Err(original_failure.clone().into()),
    }]);
    let actual = prepare_trino_create_catalog(source, &statement, &mut port, &Control::default())
        .unwrap_err();
    assert_eq!(actual, original_failure);
    port.exhausted();
}

fn assert_create_authorization_refusal(
    error: &QueryServiceError,
    source: &str,
    principal_span: Span,
    message: &str,
) {
    let user = error.user_error().expect("typed authorization refusal");
    assert_eq!(user.code().as_str(), "sql.admit.unsupported_statement");
    assert_eq!(user.phase(), ErrorPhase::Admit);
    assert_eq!(user.retry(), RetryClass::Never);
    assert_eq!(user.message(), message);
    assert_eq!(
        user.location(),
        Some(&principal_span.to_user_error_location(source)),
    );
}

#[test]
fn trino_catalog_refuses_authorization_and_delimited_connector_names() {
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let source =
        "CREATE CATALOG warehouse USING iceberg AUTHORIZATION USER user1 WITH (setting = 'value')";
    let TrinoStatement::CreateCatalog(statement) = parse_statement(source).unwrap() else {
        panic!("real CREATE CATALOG");
    };
    let mut port = Port::new(vec![]);
    let error = prepare_trino_create_catalog(source, &statement, &mut port, &Control::default())
        .unwrap_err();
    assert_create_authorization_refusal(
        &error,
        source,
        statement.principal.as_ref().unwrap().name.span,
        "CREATE CATALOG AUTHORIZATION is not supported",
    );
    assert!(port.seen.is_empty());

    let source = "CREATE CATALOG warehouse USING \"iceberg\"";
    let TrinoStatement::CreateCatalog(statement) = parse_statement(source).unwrap() else {
        panic!("real CREATE CATALOG");
    };
    let error = prepare_trino_create_catalog(source, &statement, &mut port, &Control::default())
        .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::InvalidValue);
    assert_eq!(
        error.message(),
        "CREATE CATALOG USING requires an undelimited connector name",
    );
    assert!(port.seen.is_empty());
}

#[test]
fn trino_catalog_checks_connector_syntax_after_property_evaluation_without_factory_lookup() {
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};
    let prepare = |source: &str| {
        let TrinoStatement::CreateCatalog(statement) = parse_statement(source).unwrap() else {
            panic!("real CREATE CATALOG")
        };
        prepare_trino_create_catalog(
            source,
            &statement,
            &mut Port::new(vec![]),
            &Control::default(),
        )
    };
    let malformed = "CREATE CATALOG warehouse USING _bad";
    assert_eq!(
        prepare(malformed).unwrap_err().kind(),
        QueryServiceErrorKind::InvalidValue
    );
    let invalid_property = prepare(&format!("{malformed} WITH (warehouse = DEFAULT)")).unwrap_err();
    assert_eq!(
        invalid_property.user_error().unwrap().message(),
        "Catalog property DEFAULT is not supported"
    );
    assert_eq!(
        prepare("CREATE CATALOG warehouse USING missing_plugin")
            .unwrap()
            .connector_name,
        "missing_plugin"
    );
}

#[test]
fn trino_schema_properties_use_the_scope_declaration_and_original_value_slot() {
    use novarocks_sql::semantic::CatalogSqlCommand;
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    // Independent declaration fixture of the Iceberg connector's current
    // location profile. The connector's own REST/Hadoop tests own publication.
    let declarations = [declaration("location", Type::Varchar, Value::Null)];
    for (property, selected_location) in [
        (
            "\"LOCATION\" = coalesce('s3://warehouse/path', '')",
            Some("s3://warehouse/path"),
        ),
        ("location = DEFAULT", None),
    ] {
        let source = format!("CREATE SCHEMA IF NOT EXISTS cat.\"MixedDb\" WITH ({property})");
        let TrinoStatement::CreateSchema(statement) = parse_statement(&source).unwrap() else {
            panic!("real CREATE SCHEMA");
        };
        let mut port = Port::new(
            statement.properties[0]
                .value
                .as_ref()
                .map(|expression| Call {
                    expression,
                    target: Target::Varchar,
                    result: Ok(text(selected_location)),
                })
                .into_iter()
                .collect(),
        );
        let CatalogSqlCommand::CreateDatabase {
            name,
            if_not_exists,
            properties,
        } = prepare_trino_create_schema(
            &source,
            &statement,
            &declarations,
            &mut port,
            &Control::default(),
        )
        .unwrap()
        else {
            panic!("original semantic schema command");
        };
        port.exhausted();
        assert!(if_not_exists);
        assert_eq!(name.parts, ["cat", "MixedDb"]);
        let expected =
            selected_location.map(|value| ("location".into(), Value::Varchar(value.into())));
        assert_eq!(properties, expected.into_iter().collect::<Vec<_>>());
    }

    let source = "CREATE SCHEMA cat.db WITH (unclaimed = 'value')";
    let TrinoStatement::CreateSchema(statement) = parse_statement(source).unwrap() else {
        panic!("real CREATE SCHEMA");
    };
    let error = prepare_trino_create_schema(
        source,
        &statement,
        &declarations,
        &mut Port::new(vec![]),
        &Control::default(),
    )
    .unwrap_err();
    assert_eq!(
        error.user_error(),
        Some(&DdlPropertyScope::Schema.to_user_error(
            source,
            statement.properties[0].name.span,
            "Unknown property 'unclaimed'",
        ))
    );

    let source = "CREATE SCHEMA cat.db AUTHORIZATION ROLE future_role WITH (location = 'value')";
    let TrinoStatement::CreateSchema(statement) = parse_statement(source).unwrap() else {
        panic!("real CREATE SCHEMA");
    };
    let error = prepare_trino_create_schema(
        source,
        &statement,
        &declarations,
        &mut Port::new(vec![]),
        &Control::default(),
    )
    .unwrap_err();
    assert_create_authorization_refusal(
        &error,
        source,
        statement.principal.as_ref().unwrap().name.span,
        "CREATE SCHEMA AUTHORIZATION is not supported",
    );
}

#[test]
fn trino_column_and_comment_commands_keep_parser_name_segments() {
    use novarocks_catalog_types::schema::SqlType;
    use novarocks_query::sql::trino_table_command::*;
    use novarocks_sql::semantic::{
        CatalogSqlCommand,
        command::{
            ColumnPositionSql, CommandLiteral, IcebergColumnSqlAction, IcebergSchemaSqlChange,
            IcebergTableSqlAction,
        },
    };
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let source =
        r#"ALTER TABLE lake.ns.t ADD COLUMN "parent.segment".added bigint DEFAULT 7 AFTER anchor"#;
    let TrinoStatement::AddColumn(statement) = parse_statement(source).unwrap() else {
        panic!("expected an ADD COLUMN statement");
    };
    let CatalogSqlCommand::AlterIcebergTable(command) = lower_trino_add_column(
        source,
        &statement,
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap() else {
        panic!("expected the original Iceberg table command");
    };
    assert_eq!(command.table.parts, ["lake", "ns", "t"]);
    assert_eq!(
        command.action,
        IcebergTableSqlAction::Schema(IcebergSchemaSqlChange::AddColumn {
            path: vec!["parent.segment".into(), "added".into()],
            data_type: SqlType::BigInt,
            nullable: Some(true),
            default: Some(CommandLiteral::Number("7".into())),
            position: ColumnPositionSql::After(vec!["anchor".into()]),
        })
    );

    let source = r#"COMMENT ON COLUMN lake.ns.t."x.y" IS ''"#;
    let TrinoStatement::Comment(statement) = parse_statement(source).unwrap() else {
        panic!("expected a COMMENT ON COLUMN statement");
    };
    let CatalogSqlCommand::AlterIcebergTable(command) =
        lower_trino_table_comment(source, &statement).unwrap()
    else {
        panic!("expected the original Iceberg table command");
    };
    assert_eq!(command.table.parts, ["lake", "ns", "t"]);
    assert_eq!(
        command.action,
        IcebergTableSqlAction::Schema(IcebergSchemaSqlChange::AlterColumn {
            path: vec!["x.y".into()],
            action: IcebergColumnSqlAction::Comment(CommandLiteral::String(String::new())),
        })
    );

    let source = "COMMENT ON TABLE lake.ns.t IS NULL";
    let TrinoStatement::Comment(statement) = parse_statement(source).unwrap() else {
        panic!("expected a COMMENT ON TABLE statement");
    };
    let CatalogSqlCommand::AlterIcebergTable(command) =
        lower_trino_table_comment(source, &statement).unwrap()
    else {
        panic!("expected a table alteration");
    };
    assert_eq!(command.action, IcebergTableSqlAction::RemoveComment);

    use novarocks_query::sql::{
        ProductSqlCommand,
        trino_admission::{TrinoStatementAction, admit_trino_statement},
    };
    let sql = "ALTER TABLE mysql.ns.t RENAME TO other.renamed";
    let TrinoStatementAction::Product(ProductSqlCommand::Catalog(command)) =
        admit_trino_statement(sql, parse_statement(sql).unwrap()).unwrap()
    else {
        panic!("expected a catalog operation");
    };
    let CatalogSqlCommand::RenameTable {
        name,
        target,
        if_exists,
    } = *command
    else {
        panic!("expected a table rename command");
    };
    assert_eq!(name.parts, ["mysql", "ns", "t"]);
    assert_eq!(target.parts, ["mysql", "other", "renamed"]);
    assert!(!if_exists);

    let source = "ALTER TABLE lake.ns.t DROP COLUMN IF EXISTS col";
    let TrinoStatement::DropColumn(statement) = parse_statement(source).unwrap() else {
        panic!("expected a DROP COLUMN statement");
    };
    let CatalogSqlCommand::AlterIcebergTable(command) =
        lower_trino_drop_column(source, &statement).unwrap()
    else {
        panic!("expected a conditional DROP COLUMN");
    };
    assert!(!command.if_table_exists);
    assert_eq!(
        command.column_condition,
        novarocks_connector_types::ColumnCondition::IfExists
    );
    assert_eq!(
        command.action,
        IcebergTableSqlAction::Schema(IcebergSchemaSqlChange::DropColumn {
            path: vec!["col".into()],
        })
    );
}

#[test]
fn trino_analyze_properties_preserve_omission_and_array_custody() {
    use novarocks_query::sql::trino_table_command::prepare_trino_analyze;
    use novarocks_sql::semantic::StatisticsSqlCommand;
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let declared = [declaration("columns", Type::ArrayVarchar, Value::Null)];
    let control = Control::default();
    for source in [
        "ANALYZE lake.ns.t",
        "ANALYZE lake.ns.t WITH (columns = DEFAULT)",
    ] {
        let TrinoStatement::Analyze(statement) = parse_statement(source).unwrap() else {
            panic!("expected an ANALYZE statement");
        };
        let mut port = Port::new(vec![]);
        let command =
            prepare_trino_analyze(source, &statement, &declared, &mut port, &control).unwrap();
        let StatisticsSqlCommand::AnalyzeTable { table, columns } = command else {
            panic!("expected the original ANALYZE command");
        };
        assert_eq!(table.parts, ["lake", "ns", "t"]);
        assert_eq!(columns, None);
        port.exhausted();
    }
    for (source, selected) in [
        (
            "ANALYZE lake.ns.t WITH (columns = ARRAY['Z', 'a'])",
            &[Some("Z"), Some("a")][..],
        ),
        ("ANALYZE lake.ns.t WITH (columns = ARRAY[])", &[][..]),
        (
            "ANALYZE lake.ns.t WITH (columns = ARRAY['A', NULL])",
            &[Some("A"), None][..],
        ),
    ] {
        let TrinoStatement::Analyze(statement) = parse_statement(source).unwrap() else {
            panic!("expected an ANALYZE statement");
        };
        let mut builder = ListBuilder::new(StringBuilder::new());
        builder.values().append_value("a different ordinal");
        builder.append(true);
        for &column in selected {
            builder.values().append_option(column);
        }
        builder.append(true);
        let expression = statement.properties[0].value.as_ref().unwrap();
        let mut port = Port::new(vec![Call {
            expression,
            target: Target::ArrayVarchar,
            result: Ok(constant(
                Arc::new(builder.finish()),
                ValueLogicalType::Physical,
            )),
        }]);
        let result = prepare_trino_analyze(source, &statement, &declared, &mut port, &control);
        if selected.contains(&None) {
            let error = result.unwrap_err();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.invalid_analyze_property"
            );
            assert!(error.message().contains("Invalid null value"));
        } else {
            let StatisticsSqlCommand::AnalyzeTable { table, columns } = result.unwrap() else {
                panic!("expected the original ANALYZE command");
            };
            assert_eq!(table.parts, ["lake", "ns", "t"]);
            assert_eq!(
                columns.unwrap(),
                selected
                    .iter()
                    .map(|value| value.unwrap())
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(port.seen, [expression as *const Expr]);
        port.exhausted();
    }
}

#[test]
fn trino_branch_uses_the_authentic_bigint_expression_and_original_ref_command() {
    use novarocks_query::sql::trino_table_command::*;
    use novarocks_sql::semantic::{
        CatalogSqlCommand,
        command::{IcebergReferenceKindSql, IcebergReferenceSqlAction, IcebergTableSqlAction},
    };
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let source =
        r#"CREATE BRANCH IF NOT EXISTS "b.next" WITH (snapshot_id = 100 + 23) IN TABLE lake.ns.t"#;
    let TrinoStatement::CreateBranch(statement) = parse_statement(source).unwrap() else {
        panic!("expected a CREATE BRANCH statement");
    };
    let declared = [declaration("snapshot_id", Type::Bigint, Value::Null)];
    let expression = statement.properties[0].value.as_ref().unwrap();
    let mut port = Port::new(vec![Call {
        expression,
        target: Target::Bigint,
        result: Ok(constant(
            Arc::new(Int64Array::from(vec![1, 123])),
            ValueLogicalType::Physical,
        )),
    }]);
    let control = Control::default();
    let CatalogSqlCommand::AlterIcebergTable(command) =
        prepare_trino_create_branch(source, &statement, &declared, &mut port, &control).unwrap()
    else {
        panic!("expected the original Iceberg table command");
    };
    assert_eq!(command.table.parts, ["lake", "ns", "t"]);
    assert_eq!(
        command.action,
        IcebergTableSqlAction::Reference(IcebergReferenceSqlAction::Create {
            kind: IcebergReferenceKindSql::Branch,
            name: "b.next".into(),
            if_not_exists: true,
            or_replace: false,
            snapshot_id: Some(123),
        })
    );
    assert_eq!(port.seen, [expression as *const Expr]);
    port.exhausted();

    let source = r#"DROP BRANCH IF EXISTS "b.next" IN TABLE lake.ns.t"#;
    let TrinoStatement::DropBranch(statement) = parse_statement(source).unwrap() else {
        panic!("expected a DROP BRANCH statement");
    };
    let CatalogSqlCommand::AlterIcebergTable(command) = lower_trino_drop_branch(&statement) else {
        panic!("expected the original Iceberg table command");
    };
    assert_eq!(
        command.action,
        IcebergTableSqlAction::Reference(IcebergReferenceSqlAction::Drop {
            kind: IcebergReferenceKindSql::Branch,
            name: "b.next".into(),
            if_exists: true,
        })
    );
}

#[test]
fn trino_table_execute_resolves_connector_and_where_before_evaluating_arguments() {
    use novarocks_connector_types::ConnectorName;
    use novarocks_query::sql::{
        table_procedure::{BoundProcedureArgument, TableProcedureKind},
        trino_table_command::bind_trino_table_execute,
    };
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let connector = ConnectorName::parse("iceberg").unwrap();
    let control = Control::default();
    for (source, code) in [
        (
            "ALTER TABLE lake.ns.t EXECUTE not_registered(bad => missing) WHERE id > 0",
            "sql.admit.table_procedure_not_found",
        ),
        (
            "ALTER TABLE lake.ns.t EXECUTE optimize_manifests(bad => missing) WHERE id > 0",
            "sql.admit.unsupported_statement",
        ),
        (
            "ALTER TABLE lake.ns.t EXECUTE optimize(bad => missing) WHERE id > 0",
            "sql.admit.invalid_table_procedure_argument",
        ),
        (
            "ALTER TABLE lake.ns.t EXECUTE optimize(bad => missing)",
            "sql.admit.invalid_table_procedure_argument",
        ),
    ] {
        let TrinoStatement::TableExecute(statement) = parse_statement(source).unwrap() else {
            panic!("expected an ALTER TABLE EXECUTE statement");
        };
        let error = bind_trino_table_execute(
            source,
            &statement,
            &connector,
            &mut Port::new(vec![]),
            "lake",
            &control,
        )
        .unwrap_err();
        assert_eq!(error.user_error().unwrap().code().as_str(), code);
    }

    let source = "ALTER TABLE lake.ns.t EXECUTE optimize";
    let TrinoStatement::TableExecute(statement) = parse_statement(source).unwrap() else {
        panic!("expected an ALTER TABLE EXECUTE statement");
    };
    let bound = bind_trino_table_execute(
        source,
        &statement,
        &connector,
        &mut Port::new(vec![]),
        "lake",
        &control,
    )
    .unwrap();
    assert_eq!(bound.declaration().kind(), TableProcedureKind::Optimize);
    assert!(
        bound
            .arguments()
            .all(|(_, value)| matches!(value, BoundProcedureArgument::Omitted))
    );
}

#[test]
fn iceberg_maintenance_rejects_the_retired_absolute_time_before_evaluation() {
    use novarocks_connector_types::ConnectorName;
    use novarocks_query::sql::trino_table_command::bind_trino_table_execute;
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let connector = ConnectorName::parse("iceberg").unwrap();
    let control = Control::default();
    for name in [
        "optimize_manifests",
        "expire_snapshots",
        "remove_orphan_files",
    ] {
        let source = format!(
            "ALTER TABLE lake.ns.t EXECUTE {name}(older_than => CAST('1970-01-01' AS TIMESTAMP))"
        );
        let TrinoStatement::TableExecute(statement) = parse_statement(&source).unwrap() else {
            panic!("expected ALTER TABLE EXECUTE");
        };
        let mut port = Port::new(vec![]);
        let error =
            bind_trino_table_execute(&source, &statement, &connector, &mut port, "lake", &control)
                .unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(
            user.code().as_str(),
            "sql.admit.invalid_table_procedure_argument"
        );
        assert!(error.to_string().contains(&format!(
            "Catalog 'lake' table procedure '{}' property 'older_than' does not exist",
            name.to_uppercase(),
        )));
        port.exhausted();
    }
}

#[test]
fn add_files_enum_binding_preserves_trino_property_messages() {
    use novarocks_connector_types::ConnectorName;
    use novarocks_query::sql::trino_table_command::bind_trino_table_execute;
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    let connector = ConnectorName::parse("iceberg").unwrap();
    for (name, value, cause) in [
        (
            "format",
            "textfile",
            "The procedure does not support storage format: TEXTFILE",
        ),
        (
            "format",
            "foo",
            "Invalid value [foo]. Valid values: [ORC, PARQUET, AVRO, RCBINARY, RCTEXT, SEQUENCEFILE, SEQUENCEFILE_PROTOBUF, JSON, OPENX_JSON, TEXTFILE, CSV, REGEX, ESRI, ESRI_GEO_JSON]",
        ),
        (
            "recursive_directory",
            "x",
            "Invalid value [x]. Valid values: [TRUE, FALSE, FAIL]",
        ),
    ] {
        let sql = format!("ALTER TABLE ice.ns.t EXECUTE add_files({name} => '{value}')");
        let TrinoStatement::TableExecute(statement) = parse_statement(&sql).unwrap() else {
            panic!("expected ALTER TABLE EXECUTE");
        };
        let error = bind_trino_table_execute(
            &sql,
            &statement,
            &connector,
            &mut Port::new(vec![Call {
                expression: &statement.arguments[0].value,
                target: Target::Varchar,
                result: Ok(text(Some(value))),
            }]),
            "ice",
            &Control::default(),
        )
        .unwrap_err();
        let error = error.user_error().expect("typed procedure argument error");
        assert_eq!(
            error.code().as_str(),
            "sql.admit.invalid_table_procedure_argument"
        );
        assert_eq!(
            error.message(),
            format!(
                "Unable to set catalog 'ice' table procedure 'ADD_FILES' property '{name}' to ['{value}']: {cause}"
            )
        );
    }
}

struct NoCatalog;
impl SessionCatalogPropertyPort for NoCatalog {
    fn session_property_catalog(
        &self,
        _: &str,
    ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
        panic!("system property has no catalog dependency")
    }
}

#[test]
fn query_priority_applies_set_on_replay_and_keeps_with_session_local() {
    use novarocks_query::{
        session_effects::SessionEffects, session_value::SessionValue, sql::session::SessionSqlState,
    };
    use novarocks_resource_group_types::{PriorityOrigin, QueryPriority};
    use novarocks_result_types::{ClientPresentationFamily, TrinoJsonFacts};
    use novarocks_sql_parser::{
        ast::TrinoStatement,
        parser::{parse_query, parse_statement},
    };

    let registry = SessionPropertyRegistry::new().unwrap();
    let control = Control::default();
    let int = |value| {
        constant(
            Arc::new(Int32Array::from(vec![0, value])),
            ValueLogicalType::Physical,
        )
    };
    let TrinoStatement::SetSession(set) =
        parse_statement("SET SESSION QUERY_PRIORITY = 3").unwrap()
    else {
        panic!("expected SET SESSION");
    };
    let resolved = registry
        .resolve_sql_property(&set.name, &NoCatalog)
        .unwrap();
    let effects = SessionEffects::property(resolved.validate_sql_value(&int(3), &control).unwrap());
    let replay: Vec<_> = effects.set_properties().collect();
    assert_eq!(replay, [("query_priority".to_owned(), "3".to_owned())]);
    let request = SessionValue::try_new(
        None,
        None,
        replay,
        None,
        ClientPresentationFamily::TrinoJson(TrinoJsonFacts::default()),
    )
    .unwrap();
    let mut original = SessionSqlState::from_session_value(request, &registry, &NoCatalog).unwrap();
    let session = QueryPriority {
        value: 3,
        origin: PriorityOrigin::Session,
    };
    let source = r#"WITH SESSION "QUERY_PRIORITY" = 3 + 4, query_max_run_time = '2s' SELECT 1"#;
    let query = parse_query(source).unwrap();
    let mut calls = 0;
    let local = registry
        .prepare_query_session(
            source,
            &query.session_properties,
            &original,
            &NoCatalog,
            &control,
            |base, property, expr| {
                assert!(std::ptr::eq(base, &original));
                assert!(std::ptr::eq(expr, &query.session_properties[calls].value));
                assert_eq!(base.property_inputs().query_priority().unwrap(), session);
                calls += 1;
                match property.name() {
                    "query_priority" => Ok(int(7)),
                    "query_max_run_time" => Ok(text(Some("2s"))),
                    name => panic!("unexpected property {name}"),
                }
            },
        )
        .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(
        local.execution_settings().query_max_run_time(),
        Some(std::time::Duration::from_secs(2))
    );
    assert_eq!(
        local.property_inputs().query_priority().unwrap(),
        QueryPriority {
            value: 7,
            origin: PriorityOrigin::Statement
        }
    );
    let reset = SessionEffects::reset_property(resolved);
    assert_eq!(
        reset.reset_properties().collect::<Vec<_>>(),
        ["query_priority"]
    );
    assert_eq!(
        original.property_inputs().query_priority().unwrap(),
        session
    );
    original.apply_effects(&reset).unwrap();
    assert_eq!(
        original.property_inputs().query_priority().unwrap(),
        QueryPriority::DEFAULT
    );
}

#[test]
fn query_priority_errors_discard_the_whole_batch() {
    use novarocks_resource_group_types::QueryPriority;
    use novarocks_sql_parser::parser::parse_query;

    let registry = SessionPropertyRegistry::new().unwrap();
    let original = registry.new_session_sql_state();
    let integer = |value| {
        constant(
            Arc::new(Int32Array::from(vec![Some(1), value])),
            ValueLogicalType::Physical,
        )
    };
    for (assignments, values) in [
        ("query_priority = 'bad'", vec![text(Some("bad"))]),
        (
            "query_priority = 0, QUERY_PRIORITY = 2",
            vec![integer(Some(0))],
        ),
        (
            "query_priority = 0, required_workers_count = NULL",
            vec![integer(Some(0)), integer(None)],
        ),
    ] {
        let source = format!("WITH SESSION {assignments} SELECT 1");
        let query = parse_query(&source).unwrap();
        let mut values = values.into_iter();
        let error = registry
            .prepare_query_session(
                &source,
                &query.session_properties,
                &original,
                &NoCatalog,
                &Control::default(),
                |_, _, _| {
                    Ok(values
                        .next()
                        .expect("duplicate names fail before evaluation"))
                },
            )
            .err()
            .expect("invalid session assignment");
        assert!(values.next().is_none());
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_session_property"
        );
        assert_eq!(
            original.property_inputs().query_priority().unwrap(),
            QueryPriority::DEFAULT
        );
    }
}

#[test]
fn statement_environment_system_property_uses_checked_constants_and_preserves_live_zone() {
    use novarocks_query::sql::session::{
        SessionSqlState,
        registry::{SessionPropertyScope, SessionPropertyType},
    };
    use novarocks_scalar_types::{StatementStartUtc, StatementTimeEnvironment, TimeZoneKey};

    let registry = SessionPropertyRegistry::new().unwrap();
    let environment = StatementTimeEnvironment {
        locale: novarocks_scalar_types::TemporalLocale::English,
        start: StatementStartUtc::try_new(1, 999_999_999).unwrap(),
        zone: TimeZoneKey::UTC,
    };
    let original = SessionSqlState::default();
    let source = "WITH SESSION time_zone_id = '-05:30' SELECT 1";
    let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
    let control = Control::default();
    let prepare = |value: Option<&str>| {
        registry.prepare_query_session(
            source,
            &query.session_properties,
            &original,
            &NoCatalog,
            &control,
            |state, property, _| {
                assert_eq!(property.value_type(), SessionPropertyType::Varchar);
                assert_eq!(property.scope(), &SessionPropertyScope::System);
                assert_eq!(state.statement_time(environment), environment);
                Ok(text(value))
            },
        )
    };

    let local = prepare(Some("-05:30")).unwrap().statement_time(environment);
    assert_eq!(local.start, environment.start);
    assert_eq!(local.zone.name(), "-05:30");
    assert_eq!(original.statement_time(environment), environment);
    for invalid in [None, Some("-14:01"), Some("+00:00:01")] {
        let error = match prepare(invalid) {
            Ok(_) => panic!("invalid zone property passed"),
            Err(error) => error,
        };
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_session_property"
        );
    }
}

#[test]
fn cluster_memory_uses_frozen_request_values_and_independent_statement_overrides() {
    use novarocks_query::sql::session::ClusterMemoryLimits;

    let registry = SessionPropertyRegistry::new().unwrap();
    let mut original = registry.new_session_sql_state();
    let user = "query_max_memory";
    let total = "query_max_total_memory";
    for name in [user, total] {
        assert!(
            registry
                .system_declarations()
                .any(|entry| entry.name() == name && entry.hidden())
        );
        assert!(registry.prepare_system_header(name, "-1B").is_err());
    }
    original
        .apply_session_property_text(&registry, user, "10GB")
        .unwrap();
    let source = "WITH SESSION query_max_total_memory = '1GB' SELECT 1";
    let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
    let statement = registry
        .prepare_query_session(
            source,
            &query.session_properties,
            &original,
            &NoCatalog,
            &Control::default(),
            |_, _, _| Ok(text(Some("1GB"))),
        )
        .unwrap();
    original
        .apply_session_property_text(&registry, user, "90GB")
        .unwrap();
    assert_eq!(
        original.execution_settings().cluster_memory_limits(),
        ClusterMemoryLimits::default()
    );
    assert_eq!(
        statement.execution_settings().cluster_memory_limits(),
        ClusterMemoryLimits {
            user_bytes: 10 << 30,
            total_bytes: 1 << 30
        }
    );
}
