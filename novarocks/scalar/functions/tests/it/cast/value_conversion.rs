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

use std::collections::HashMap;
use std::sync::Arc;

use crate::legacy_catalogue::shared_installed_builtin_owner_catalogue;
use arrow_array::{ArrayRef, StringArray, builder::FixedSizeBinaryBuilder};
use arrow_schema::{DataType, Field};
use novarocks_functions::builtin::value_conversion::{
    VALUE_CONVERSION_FUNCTION_ID, resolve_value_conversion,
};
use novarocks_functions::testkit::CallBinding;
use novarocks_functions::testkit::CallCase;
use novarocks_functions::testkit::CaseArgumentUses;
use novarocks_functions::testkit::CompileCheckReport;
use novarocks_functions::testkit::CompileRecorder;
use novarocks_functions::testkit::ControlEvent;
use novarocks_functions::testkit::check_compile;
use novarocks_functions::testkit::scalar::{
    Coverage, ExpectedRow, RunShape, ScalarCase, check_scalar,
};
use novarocks_functions::{
    ConstantPolicy, ConstantPool, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingError, FunctionBindingResolver, FunctionBindingSelection, FunctionId,
    FunctionOverloadId, FunctionResultType, PureCallPreparation, PureEngineFunctionCatalog,
    PurePreparationSource, ScopedExpressionEffects,
};
use novarocks_scalar_types::{
    CallProofScope, CompilePhase, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
    ExpressionEffectContext, ExpressionUseId, FunctionValueType, MAX_UNOBSERVED_COMPILE_WORK,
    NR_LOGICAL_TYPE_KEY, ValueLogicalType,
};

const SIGNED_LARGEINT: &str = "builtin.scalar/value_domain_conversion/signed_to_largeint/v1";
const LARGEINT_SIGNED: &str =
    "builtin.scalar/value_domain_conversion/largeint_to_signed_null_overflow/v1";
const OPAQUE_BINARY: &str =
    "builtin.scalar/value_domain_conversion/opaque_to_binary_same_structure/v1";
const UTF8_LARGEINT: &str =
    "builtin.scalar/value_domain_conversion/utf8_to_largeint_null_invalid/v1";
const INEXACT_CONVERSION: &str =
    "frozen value-domain conversion differs from its exact source, target or overload";
const NARROWED_NULLABILITY: &str = "conversion target cannot narrow source nullability";

fn largeint_type(nullable: bool) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        nullable,
        ValueLogicalType::LargeInt,
    )
    .unwrap()
}

fn value_argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

fn conversion_call<'a>(
    name: &'a str,
    catalogue: &'a PureEngineFunctionCatalog,
    function: &'a FunctionId,
    overload: &'a FunctionOverloadId,
    arguments: &'a [FunctionArgument],
    target: &'a FunctionValueType,
) -> CallCase<'a> {
    let mut call = CallCase::scalar(
        name,
        catalogue,
        CallBinding::Exact { function, overload },
        arguments,
    );
    call.request.expected_result_type = Some(target);
    call
}

fn assert_selection(
    selected: &FunctionBindingSelection,
    overload: &str,
    source: &FunctionValueType,
    target: &FunctionValueType,
) -> Result<(), String> {
    if selected.overload.as_str() == overload
        && selected.argument_types.as_ref() == [FunctionArgumentType::Value(source.clone())]
        && selected.result_type == FunctionResultType::Scalar(target.clone())
        && selected.aggregate.is_none()
    {
        Ok(())
    } else {
        Err(format!(
            "expected {overload} for {source:?} -> {target:?}; got {selected:?}"
        ))
    }
}

fn assert_exact_refusal<T: std::fmt::Debug>(
    outcome: &Result<T, FunctionBindingError>,
    expected: &str,
) -> Result<(), String> {
    match outcome {
        Err(FunctionBindingError::InvalidBinding(detail)) if detail.as_ref() == expected => Ok(()),
        other => Err(format!("expected {expected:?} refusal, got {other:?}")),
    }
}

fn assert_binding_replays<T>(report: &CompileCheckReport<T, FunctionBindingError>) {
    let [
        ControlEvent::Compile {
            phase: CompilePhase::FunctionSpecialization,
            units: 0,
        },
        ..,
    ] = report.baseline.events.as_slice()
    else {
        panic!("binding must observe its original specialization entry");
    };
    let positions = report.baseline.injectable_positions().count();
    assert!(positions >= 2, "binding must observe work after its entry");
    assert_eq!(report.replays.len(), positions * 3);
}

#[test]
fn exact_conversion_success_and_ordinary_refusals_keep_every_original_control_prefix() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let function = FunctionId::try_new(VALUE_CONVERSION_FUNCTION_ID).unwrap();
    let signed_to_large = FunctionOverloadId::try_new(SIGNED_LARGEINT).unwrap();
    let opaque = FunctionOverloadId::try_new(OPAQUE_BINARY).unwrap();
    let large_to_signed = FunctionOverloadId::try_new(LARGEINT_SIGNED).unwrap();

    let signed = FunctionValueType::new(DataType::Int64, false);
    let large = largeint_type(false);
    let signed_arguments = [value_argument(signed.clone())];
    let call = conversion_call(
        "exact signed to LARGEINT",
        &catalogue,
        &function,
        &signed_to_large,
        &signed_arguments,
        &large,
    );
    let report = check_compile(
        |control| call.bind(control),
        |outcome| match outcome {
            Ok(bound) => assert_selection(&bound.selected, SIGNED_LARGEINT, &signed, &large),
            Err(error) => Err(format!(
                "expected a signed to LARGEINT binding, got {error:?}"
            )),
        },
    )
    .unwrap();
    assert_binding_replays(&report);
    assert_eq!(report.outcome.unwrap().function_id, function);

    let call = conversion_call(
        "wrong opaque overload",
        &catalogue,
        &function,
        &opaque,
        &signed_arguments,
        &large,
    );
    let report = check_compile(
        |control| call.bind(control),
        |outcome| assert_exact_refusal(outcome, INEXACT_CONVERSION),
    )
    .unwrap();
    assert_binding_replays(&report);

    let nullable_arguments = [value_argument(largeint_type(true))];
    let call = conversion_call(
        "nullable LARGEINT to non-null signed",
        &catalogue,
        &function,
        &large_to_signed,
        &nullable_arguments,
        &signed,
    );
    let report = check_compile(
        |control| call.bind(control),
        |outcome| assert_exact_refusal(outcome, NARROWED_NULLABILITY),
    )
    .unwrap();
    assert_binding_replays(&report);

    // The exact resolver must settle its own work when the directory
    // wrapper is absent and the original request ends in a business refusal.
    let resolver = catalogue
        .metadata()
        .definition_by_id(&function)
        .unwrap()
        .binding_resolver()
        .unwrap();
    let report = check_compile(
        |control| resolver.select_at_overload_observed(&large_to_signed, call.request, control),
        |outcome| assert_exact_refusal(outcome, NARROWED_NULLABILITY),
    )
    .unwrap();
    assert_binding_replays(&report);
    let Some(ControlEvent::Compile {
        phase: CompilePhase::FunctionSpecialization,
        units,
    }) = report.baseline.events.last()
    else {
        panic!("the resolver must publish its original refusal footer");
    };
    assert!(
        *units > 0,
        "the resolver must settle pending work on ordinary refusal"
    );
    let final_position = report.baseline.injectable_positions().count();
    assert!(report.replays.iter().rev().take(3).all(|trace| {
        trace
            .refusal
            .as_ref()
            .is_some_and(|refusal| refusal.position == final_position)
    }));
}

#[test]
fn exact_conversion_wide_opaque_replays_every_position_including_full_work_quanta() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let function = FunctionId::try_new(VALUE_CONVERSION_FUNCTION_ID).unwrap();
    let opaque = FunctionOverloadId::try_new(OPAQUE_BINARY).unwrap();
    let opaque_struct = |variant| {
        let fields = (0..320)
            .map(|index| {
                let mut metadata =
                    HashMap::from([("provider-id".to_owned(), "retained".to_owned())]);
                if variant {
                    metadata.insert(NR_LOGICAL_TYPE_KEY.to_owned(), "variant".to_owned());
                }
                Arc::new(
                    Field::new(format!("c{index}"), DataType::LargeBinary, true)
                        .with_metadata(metadata),
                )
            })
            .collect::<Vec<_>>();
        FunctionValueType::from_legacy_declared_projection(DataType::Struct(fields.into()), true)
    };
    let source = opaque_struct(true);
    let target = opaque_struct(false);
    let arguments = [value_argument(source.clone())];
    let call = conversion_call(
        "wide opaque carrier conversion",
        &catalogue,
        &function,
        &opaque,
        &arguments,
        &target,
    );
    let report = check_compile(
        |control| call.bind(control),
        |outcome| match outcome {
            Ok(bound) => assert_selection(&bound.selected, OPAQUE_BINARY, &source, &target),
            Err(error) => Err(format!(
                "expected exact wide carrier conversion, got {error:?}"
            )),
        },
    )
    .unwrap();
    assert_binding_replays(&report);
    let events = &report.baseline.events;
    assert!(
        events[1..events.len() - 1].iter().any(|event| matches!(
            event,
            ControlEvent::Compile {
                phase: CompilePhase::FunctionSpecialization,
                units: MAX_UNOBSERVED_COMPILE_WORK
            }
        )),
        "the 320-field request must observe a full internal compile quantum"
    );
}

fn utf8_call<'a>(
    name: &'a str,
    catalogue: &'a PureEngineFunctionCatalog,
    function: &'a FunctionId,
    overload: &'a FunctionOverloadId,
    arguments: &'a [FunctionArgument],
    target: &'a FunctionValueType,
) -> CallCase<'a> {
    let mut call = conversion_call(name, catalogue, function, overload, arguments, target);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(41),
        region: EvaluationRegionId::new(7),
        demand: EvaluationDemand::Value,
    };
    call.context = context.into();
    call.argument_uses = CaseArgumentUses::SelectedChannels(vec![Some(ExpressionUseId::new(42))]);
    call.decimal_overflow_policy = DecimalOverflowPolicy::OutputNull;
    call.proof_scope = CallProofScope::Region(context.region);
    call.preparation = PureCallPreparation::Scalar {
        arguments: ScopedExpressionEffects::pure_value(context),
    };
    call
}

fn expected_largeint(values: &[Option<i128>]) -> ArrayRef {
    let mut builder = FixedSizeBinaryBuilder::with_capacity(values.len(), 16);
    for value in values {
        match value {
            Some(value) => builder.append_value(value.to_be_bytes()).unwrap(),
            None => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

#[test]
fn utf8_largeint_dense_sparse_compact_scalar_and_checked_constant_use_exact_original_rows() {
    use ExpectedRow::{SqlNull, Value};

    let source = FunctionValueType::new(DataType::Utf8, true);
    let target = largeint_type(true);
    let catalogue = shared_installed_builtin_owner_catalogue();
    let function = FunctionId::try_new(VALUE_CONVERSION_FUNCTION_ID).unwrap();
    let overload = FunctionOverloadId::try_new(UTF8_LARGEINT).unwrap();
    let arguments = [value_argument(source.clone())];
    let call = |name| utf8_call(name, &catalogue, &function, &overload, &arguments, &target);
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        Some("poison"),
        Some("9223372036854775808"),
        None,
        Some("-170141183460469231731687303715884105728"),
        None,
    ]));
    let runtime = [EvaluatedArgument::Column(&values)];
    let expected_rows = [SqlNull, Value, SqlNull, Value, SqlNull];
    let expected_values =
        expected_largeint(&[None, Some(9223372036854775808), None, Some(i128::MIN), None]);
    let mut case = ScalarCase::new(
        call("UTF-8 LARGEINT selected rows"),
        5,
        &runtime,
        &target,
        Some(&expected_values),
        &expected_rows,
    );
    case.additional_selection = Some(&[1, 2, 3]);
    let report = check_scalar(&case).unwrap();
    let expected_selected = expected_largeint(&[Some(9223372036854775808), None, Some(i128::MIN)]);
    for shape in [RunShape::Original, RunShape::Compact] {
        let run = report
            .runs
            .iter()
            .find(|run| {
                run.coverage.contains(&Coverage::AdditionalSelection)
                    && run.context.shape == Some(shape)
            })
            .unwrap();
        assert_eq!(run.context.selected_rows, [1, 2, 3]);
        assert_eq!(run.values.to_data(), expected_selected.to_data());
    }
    assert!(report.runs.iter().any(|run| {
        run.coverage.contains(&Coverage::DefaultSparse) && run.context.selected_rows == [1, 3, 4]
    }));
    let empty = report
        .runs
        .iter()
        .find(|run| run.coverage.contains(&Coverage::Empty))
        .unwrap();
    assert_eq!(empty.values.data_type(), &DataType::FixedSizeBinary(16));
    assert!(empty.values.is_empty() && empty.errors.is_empty());

    let pool = ConstantPool::try_new(
        Arc::new(source.try_to_field("actual").unwrap()),
        source,
        values.to_data(),
        ConstantPolicy {
            max_rows: 8,
            max_array_nodes: 8,
            max_logical_elements: 64,
            max_retained_buffer_bytes: 4096,
            max_type_depth: 8,
            max_type_nodes: 64,
            max_dictionary_depth: 4,
            max_metadata_bytes: 1024,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        },
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let minimum = pool.value(3).unwrap();
    let null = pool.value(2).unwrap();
    assert_eq!(minimum.ordinal(), 3);
    assert_eq!(null.ordinal(), 2);
    let scalar = values.slice(3, 1);
    let expected_minima = expected_largeint(&[Some(i128::MIN); 4]);
    for (name, argument) in [
        (
            "UTF-8 LARGEINT checked constant",
            EvaluatedArgument::Constant(&minimum),
        ),
        (
            "UTF-8 LARGEINT explicit scalar",
            EvaluatedArgument::Scalar(&scalar),
        ),
    ] {
        let runtime = [argument];
        let rows = [Value, Value, Value, Value];
        check_scalar(&ScalarCase::new(
            call(name),
            4,
            &runtime,
            &target,
            Some(&expected_minima),
            &rows,
        ))
        .unwrap();
    }

    let runtime = [EvaluatedArgument::Constant(&null)];
    let rows = [SqlNull, SqlNull, SqlNull, SqlNull];
    check_scalar(&ScalarCase::new(
        call("UTF-8 LARGEINT checked NULL"),
        4,
        &runtime,
        &target,
        None,
        &rows,
    ))
    .unwrap();
}

#[test]
fn utf8_largeint_every_real_runtime_callback_preserves_first_typed_cause_and_failed_replay() {
    use ExpectedRow::{SqlNull, Value};

    let source = FunctionValueType::new(DataType::Utf8, true);
    let target = largeint_type(true);
    let catalogue = shared_installed_builtin_owner_catalogue();
    let function = FunctionId::try_new(VALUE_CONVERSION_FUNCTION_ID).unwrap();
    let overload = FunctionOverloadId::try_new(UTF8_LARGEINT).unwrap();
    let arguments = [value_argument(source)];
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        Some("  -170141183460469231731687303715884105728  "),
        Some("+"),
        None,
        Some("0"),
    ]));
    let expected = expected_largeint(&[Some(i128::MIN), None, None, Some(0)]);
    let runtime = [EvaluatedArgument::Column(&values)];
    let rows = [Value, SqlNull, SqlNull, Value];
    let call = utf8_call(
        "UTF-8 LARGEINT runtime refusal",
        &catalogue,
        &function,
        &overload,
        &arguments,
        &target,
    );
    let mut case = ScalarCase::new(call, 4, &runtime, &target, Some(&expected), &rows);
    case.runtime_diagnostics = [
        "original invalid",
        "original internal",
        "original operation",
    ];
    let report = check_scalar(&case).unwrap();
    let primary = &report.runs[0];
    let positions = primary.trace.injectable_positions().count();
    assert!(
        positions > 0,
        "UTF-8 kernel must perform observed runtime work"
    );
    assert_eq!(report.evaluation_replays.len(), positions * 7);
    assert!(report.runs.iter().any(|run| {
        run.coverage.contains(&Coverage::DefaultSparse) && run.context.selected_rows == [1, 3]
    }));
}

#[test]
fn utf8_largeint_every_real_binding_callback_preserves_compile_control_cause() {
    let source = FunctionValueType::new(DataType::Utf8, false);
    let target = largeint_type(true);
    let report = check_compile(
        |control| resolve_value_conversion(&source, &target, control),
        |outcome| match outcome {
            Ok(selected) => assert_selection(selected, UTF8_LARGEINT, &source, &target),
            Err(error) => Err(format!(
                "expected exact UTF-8 to LARGEINT selection, got {error:?}"
            )),
        },
    )
    .unwrap();
    assert_binding_replays(&report);
    let resolved = report.outcome.unwrap();

    let catalogue = shared_installed_builtin_owner_catalogue();
    let function = FunctionId::try_new(VALUE_CONVERSION_FUNCTION_ID).unwrap();
    let arguments = [value_argument(source)];
    let call = utf8_call(
        "UTF-8 LARGEINT preparation",
        &catalogue,
        &function,
        &resolved.overload,
        &arguments,
        &target,
    );
    let bound = call.bind(&CompileRecorder::new(None)).unwrap();
    assert_eq!(*bound.selected, resolved);
    let fresh = check_compile(
        |control| call.prepare_fresh(&bound, control),
        |outcome| expect_prepared(outcome, PurePreparationSource::Fresh),
    )
    .unwrap();
    assert!(!fresh.baseline.events.is_empty());
    assert_eq!(
        fresh.replays.len(),
        fresh.baseline.injectable_positions().count() * 3
    );
    let fresh = fresh.outcome.unwrap();
    let frozen = check_compile(
        |control| call.prepare_frozen(&bound, fresh.call_contract().effects(), control),
        |outcome| expect_prepared(outcome, PurePreparationSource::Frozen),
    )
    .unwrap();
    assert!(!frozen.baseline.events.is_empty());
    assert_eq!(
        frozen.replays.len(),
        frozen.baseline.injectable_positions().count() * 3
    );
    novarocks_functions::testkit::PreparedCallPair::try_new(bound, fresh, frozen.outcome.unwrap())
        .unwrap();
}

fn expect_prepared(
    outcome: &Result<
        novarocks_functions::PureCallSpecialization,
        novarocks_functions::FunctionSpecializationFailure,
    >,
    expected: PurePreparationSource,
) -> Result<(), String> {
    match outcome {
        Ok(prepared) if prepared.source() == expected => Ok(()),
        Ok(prepared) => Err(format!(
            "expected preparation source {expected:?}, got {:?}",
            prepared.source()
        )),
        Err(error) => Err(format!(
            "expected {expected:?} preparation to succeed, got {error:?}"
        )),
    }
}
