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

use std::sync::{Arc, LazyLock};

use arrow_array::{Array, ArrayRef, Float64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBundleContributor, FunctionResultType, FunctionValueType, KernelFailure,
    PureCallPreparation, PureEngineFunctionCatalog, PureKernelAbi, ScopedExpressionEffects,
    testkit::{
        CallBinding, CallCase, CaseArgumentUses, CompileRecorder, ControlEvent,
        scalar::{
            ArgumentKind, Coverage, ExpectedRow, RunShape, ScalarCase, ScalarReport, check_scalar,
        },
    },
};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_scalar_types::{
    CallProofScope, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
    ExpressionEffectContext, ExpressionUseId,
};

fn installed_catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOGUE: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        NumericFunctions.contribute(&mut builder).unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata
            .definitions()
            .iter()
            .filter(|d| d.pure_definition_exclusion().is_none())
        {
            builder.register(definition.clone()).unwrap();
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    });
    &CATALOGUE
}

fn check_binary(
    name: &str,
    inputs: [f64; 2],
    expected: f64,
    rows: usize,
    nullable: bool,
) -> ScalarReport {
    let catalogue = installed_catalogue();
    let result = FunctionValueType::new(DataType::Float64, nullable);
    let arguments = [(); 2].map(|_| FunctionArgument::Value {
        value_type: result.clone(),
        constant: None,
    });
    let mut call = CallCase::scalar(name, catalogue, CallBinding::User(name), &arguments);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(41),
        region: EvaluationRegionId::new(7),
        demand: EvaluationDemand::Value,
    };
    call.context = context.into();
    call.argument_uses = CaseArgumentUses::SelectedChannels(vec![
        Some(ExpressionUseId::new(42)),
        Some(ExpressionUseId::new(43)),
    ]);
    call.proof_scope = CallProofScope::Unconditional;
    call.decimal_overflow_policy = DecimalOverflowPolicy::ReportError;
    call.preparation = PureCallPreparation::Scalar {
        arguments: ScopedExpressionEffects::pure_value(context),
    };

    let operands = inputs.map(|input| Arc::new(Float64Array::from(vec![input])) as ArrayRef);
    let runtime = [
        EvaluatedArgument::Scalar(&operands[0]),
        EvaluatedArgument::Scalar(&operands[1]),
    ];
    let expected: ArrayRef = Arc::new(Float64Array::from(vec![expected; rows]));
    let expected_rows = vec![ExpectedRow::Value; rows];
    let mut case = ScalarCase::new(
        call,
        rows,
        &runtime,
        &result,
        Some(&expected),
        &expected_rows,
    );
    case.runtime_diagnostics = [
        "original invalid",
        "original internal",
        "original operational",
    ];
    case.compare_values = Some(float_value_matches);
    let report = check_scalar(&case).unwrap();
    let bound = report.pair.bound();
    assert_eq!(
        bound.function_id.as_str(),
        format!("builtin.scalar/{name}/v1")
    );
    assert_eq!(
        bound.selected.overload.as_str(),
        format!("builtin.scalar/{name}/(f64,f64)->f64")
    );
    let control = CompileRecorder::new(None);
    let installed = catalogue
        .installed_overload_observed(
            &bound.function_id,
            bound.kind,
            &bound.selected.overload,
            &control,
        )
        .unwrap();
    let installation = installed.checked_installation().unwrap();
    assert_eq!(
        installation.support(),
        novarocks_functions::InstallationSupport::RegisteredScalar
    );
    let installed = installation.identity();
    assert_eq!(
        installed.implementation.implementation.as_str(),
        format!("builtin.scalar/{name}/selected-v1")
    );
    assert_eq!(
        report.pair.fresh().implementation(),
        &installed.implementation
    );
    assert_eq!(installed.implementation.abi, PureKernelAbi::ScalarV1);
    let author = &report.runs[0];
    assert_eq!(author.context.selected_rows.len(), rows);
    assert_eq!(author.context.arguments.len(), 2);
    assert!(
        author
            .context
            .arguments
            .iter()
            .all(|argument| { argument.kind == ArgumentKind::Scalar && argument.rows == 1 })
    );
    let positions = author.trace.injectable_positions().count();
    assert!(positions > 0);
    assert_eq!(report.evaluation_replays.len(), positions * 7);

    let empty = report
        .runs
        .iter()
        .find(|run| run.coverage.contains(&Coverage::Empty))
        .unwrap();
    assert!(empty.values.is_empty() && empty.errors.is_empty());
    assert_eq!(empty.values.data_type(), &DataType::Float64);
    report
}

pub(super) fn float_value_matches(
    actual: &dyn Array,
    actual_row: usize,
    expected: &dyn Array,
    expected_row: usize,
) -> bool {
    let actual = actual
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(actual_row);
    let expected = expected
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(expected_row);
    if expected.is_nan() {
        return actual.is_nan();
    }
    if expected == 0.0 || expected.is_infinite() {
        return actual.to_bits() == expected.to_bits();
    }
    (actual - expected).abs() <= expected.abs().max(1.0) * 1e-14
}

#[test]
fn binary_numeric_selected_rows_keep_nulls_and_ieee_values() {
    let catalog = installed_catalogue();
    let ty = FunctionValueType::new(DataType::Float64, true);
    let arguments = [(); 2].map(|_| FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    });
    let first: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(2.0),
        None,
        Some(f64::NAN),
        Some(-0.0),
        Some(f64::INFINITY),
        None,
    ]));
    let second: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(3.0),
        Some(1.0),
        Some(0.0),
        Some(3.0),
        Some(1.0),
        Some(2.0),
    ]));
    let runtime = [
        EvaluatedArgument::Column(&first),
        EvaluatedArgument::Column(&second),
    ];
    for (name, ordinary, nan, infinity) in [
        (
            "atan2",
            0.5880026035475675,
            f64::NAN,
            std::f64::consts::FRAC_PI_2,
        ),
        ("power", 8.0, 1.0, f64::INFINITY),
        ("pow", 8.0, 1.0, f64::INFINITY),
    ] {
        let call = CallCase::scalar(name, catalog, CallBinding::User(name), &arguments);
        let expected: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(ordinary),
            None,
            Some(nan),
            Some(-0.0),
            Some(infinity),
            None,
        ]));
        let rows = [
            ExpectedRow::Value,
            ExpectedRow::SqlNull,
            ExpectedRow::Value,
            ExpectedRow::Value,
            ExpectedRow::Value,
            ExpectedRow::SqlNull,
        ];
        let mut case = ScalarCase::new(call, rows.len(), &runtime, &ty, Some(&expected), &rows);
        let sparse: &[usize] = &[0, 2, 3, 4, 5];
        case.primary_selection = Some(sparse);
        case.additional_selection = Some(sparse);
        let broadcasts = &[(0, 4), (1, 3)];
        case.broadcast_sources = broadcasts;
        case.compare_values = Some(float_value_matches);
        let report = check_scalar(&case).unwrap();
        assert_eq!(report.runs[0].context.selected_rows.as_slice(), sparse);
        for &(argument, source_row) in broadcasts {
            assert!(report.runs.iter().any(|run| {
                run.coverage.contains(&Coverage::Broadcast)
                    && run.context.shape
                        == Some(RunShape::BroadcastScalar {
                            argument,
                            source_row,
                        })
                    && run.context.arguments[argument].kind == ArgumentKind::Scalar
                    && run.context.arguments[1 - argument].kind == ArgumentKind::Column
            }));
        }
    }
}

#[test]
fn power_aliases_keep_nan_infinity_and_sign_of_zero() {
    let samples = [
        (Some(f64::NAN), Some(0.0), Some(1.0)),
        (Some(1.0), Some(f64::NAN), Some(f64::NAN)),
        (Some(f64::INFINITY), Some(0.0), Some(1.0)),
        (Some(-1.0), Some(f64::INFINITY), Some(f64::NAN)),
        (Some(-0.0), Some(3.0), Some(-0.0)),
        (Some(-0.0), Some(2.0), Some(0.0)),
        (Some(-0.0), Some(-1.0), Some(f64::NEG_INFINITY)),
        (Some(-2.0), Some(0.5), Some(f64::NAN)),
        (Some(1e308), Some(2.0), Some(f64::INFINITY)),
        (None, Some(0.0), None),
        (Some(2.0), None, None),
    ];
    let first: ArrayRef = Arc::new(Float64Array::from_iter(samples.iter().map(|row| row.0)));
    let second: ArrayRef = Arc::new(Float64Array::from_iter(samples.iter().map(|row| row.1)));
    let expected: ArrayRef = Arc::new(Float64Array::from_iter(samples.iter().map(|row| row.2)));
    let expected_rows = samples.map(|row| {
        if row.2.is_some() {
            ExpectedRow::Value
        } else {
            ExpectedRow::SqlNull
        }
    });
    let ty = FunctionValueType::new(DataType::Float64, true);
    let arguments = [(); 2].map(|_| FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    });
    let runtime = [
        EvaluatedArgument::Column(&first),
        EvaluatedArgument::Column(&second),
    ];
    for name in ["pow", "power"] {
        let call = CallCase::scalar(
            name,
            installed_catalogue(),
            CallBinding::User(name),
            &arguments,
        );
        let mut case = ScalarCase::new(
            call,
            samples.len(),
            &runtime,
            &ty,
            Some(&expected),
            &expected_rows,
        );
        case.compare_values = Some(float_value_matches);
        check_scalar(&case).unwrap();
    }
}

#[test]
fn numeric_signatures_coerce_to_double_and_preserve_input_nullability() {
    let catalogue = installed_catalogue();
    let public = catalogue
        .public_function_overloads()
        .filter(|row| matches!(row.name, "atan2" | "power" | "pow"))
        .collect::<Vec<_>>();
    assert_eq!(public.len(), 3);
    let control = CompileRecorder::new(None);
    for name in ["atan2", "power", "pow"] {
        let overload = public
            .iter()
            .find(|overload| overload.name == name)
            .unwrap();
        assert_eq!(overload.argument_types, "double, double");
        assert_eq!(overload.return_type, "double");
        assert!(overload.deterministic);
        for flags in [[false, false], [true, false], [false, true], [true, true]] {
            let arguments = [DataType::Int64, DataType::Float32]
                .into_iter()
                .zip(flags)
                .map(|(data_type, nullable)| FunctionArgument::Value {
                    value_type: FunctionValueType::new(data_type, nullable),
                    constant: None,
                })
                .collect::<Vec<_>>();
            let call = CallCase::scalar(name, catalogue, CallBinding::User(name), &arguments);
            let bound = call.bind(&control).unwrap();
            let selected = bound.selected;
            assert_eq!(selected.argument_types.len(), flags.len());
            for (ty, nullable) in selected.argument_types.iter().zip(flags) {
                assert_eq!(
                    ty,
                    &FunctionArgumentType::Value(FunctionValueType::new(
                        DataType::Float64,
                        nullable
                    ))
                );
            }
            assert_eq!(
                selected.result_type,
                FunctionResultType::Scalar(FunctionValueType::new(
                    DataType::Float64,
                    flags[0] || flags[1]
                ))
            );
        }
    }
}

#[test]
fn binary_numeric_loop_reports_work_and_replays_every_callback() {
    for (name, expected) in [("atan2", 0.5880026035475675), ("power", 8.0), ("pow", 8.0)] {
        let report = check_binary(name, [2.0, 3.0], expected, 320, true);
        let work = report.runs[0]
            .trace
            .events
            .iter()
            .map(|event| match event {
                ControlEvent::Checkpoint { units } => u64::from(*units),
                event => panic!("binary numeric work must use checkpoints, got {event:?}"),
            })
            .sum::<u64>();
        // The typed adapter reports loop work even for two scalar inputs.
        assert!(work >= 320, "{name} reported only {work} units");
    }
}

#[test]
fn binary_numeric_replays_keep_all_seven_typed_causes_and_original_diagnostics() {
    for (name, expected) in [("atan2", f64::NAN), ("power", 1.0), ("pow", 1.0)] {
        let report = check_binary(name, [f64::NAN, 0.0], expected, 513, false);
        let (batches, _) = report.evaluation_replays.as_chunks::<7>();
        let last = batches.last().unwrap();
        let diagnostics = last
            .iter()
            .filter_map(|replay| match &replay.injection.cause {
                KernelFailure::InvalidProgram(diagnostic)
                | KernelFailure::Internal(diagnostic)
                | KernelFailure::Operational(diagnostic) => Some(diagnostic.message()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            diagnostics,
            [
                "original invalid",
                "original internal",
                "original operational"
            ]
        );
    }
}
