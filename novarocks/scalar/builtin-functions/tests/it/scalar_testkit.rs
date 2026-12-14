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

mod synthetic;

use std::error::Error;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array};
use arrow_schema::DataType;
use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
use novarocks_functions::testkit::CallBinding;
use novarocks_functions::testkit::CallCase;
use novarocks_functions::testkit::scalar::{
    ArgumentKind, CheckFailure, CheckIssue, CheckOperation, Coverage, ExpectedRow, RunShape,
    ScalarCase, check_scalar,
};
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, EvaluationContractError, FunctionArgument, KernelFailure,
    PurePreparationSource, SelectedValues, Selection,
};
use novarocks_scalar_types::{FunctionValueType, OperatorFunction};

#[test]
fn real_negation_checks_original_rows_in_each_shape() {
    use ExpectedRow::{RowError, SqlNull, Value};
    let input: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(i32::MIN),
        Some(7),
        Some(99),
        None,
        Some(i32::MIN),
        Some(-5),
    ]));
    let values: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        Some(-7),
        Some(-99),
        None,
        None,
        Some(5),
    ]));
    let overflow = RowError {
        reason: DataFailureReason::NumericOutOfRange,
        message: "integer negation overflow: -2147483648",
        public_diagnostic: Some("integer negation overflow: -2147483648"),
    };
    let rows = [overflow.clone(), Value, Value, SqlNull, overflow, Value];
    let result_type = FunctionValueType::new(DataType::Int32, true);
    let arguments = [FunctionArgument::Value {
        value_type: result_type.clone(),
        constant: None,
    }];
    let runtime = [EvaluatedArgument::Column(&input)];
    let catalogue = shared_installed_builtin_owner_catalogue();
    let call = CallCase::scalar(
        "selected integer negation",
        &catalogue,
        CallBinding::Operator(OperatorFunction::Negation),
        &arguments,
    );
    let mut case = ScalarCase::new(call, 6, &runtime, &result_type, Some(&values), &rows);
    case.additional_selection = Some(&[1, 3, 4, 5]);
    let report = check_scalar(&case).unwrap();
    assert_eq!(report.compile.len(), 3);
    for compile in &report.compile {
        assert!(!compile.baseline.is_empty());
        assert_eq!(compile.replays.len(), compile.baseline.len() * 3);
    }
    let primary = &report.runs[0];
    assert_eq!(primary.coverage, [Coverage::Author, Coverage::Full]);
    assert!(!primary.trace.events.is_empty());
    assert_eq!(primary.errors.len(), 2);
    assert_eq!(
        report.evaluation_replays.len(),
        primary.trace.events.len() * 7
    );
    let frozen = report
        .runs
        .iter()
        .find(|run| run.context.source == Some(PurePreparationSource::Frozen))
        .unwrap();
    assert_eq!(frozen.values.to_data(), primary.values.to_data());
    assert_eq!(frozen.errors, primary.errors);
    let sparse = report
        .runs
        .iter()
        .filter(|run| run.coverage.contains(&Coverage::DefaultSparse))
        .collect::<Vec<_>>();
    assert_eq!(sparse.len(), 2);
    for run in &sparse {
        assert_eq!(run.context.selected_rows, [1, 3, 4]);
        assert_eq!(
            run.values.to_data(),
            Int32Array::from(vec![Some(-7), None, None]).into_data()
        );
        assert_eq!(run.errors.len(), 1);
        assert_eq!(run.errors[0].selected_ordinal(), 2);
    }
    assert_eq!(sparse[0].context.arguments[0].kind, ArgumentKind::Column);
    assert_eq!(
        sparse[1].context.arguments[0].kind,
        ArgumentKind::SelectedColumn
    );
    let empty = report
        .runs
        .iter()
        .find(|run| run.coverage.contains(&Coverage::Empty))
        .unwrap();
    assert_eq!(empty.values.data_type(), &DataType::Int32);
    assert!(empty.values.is_empty() && empty.errors.is_empty());
}

#[test]
fn scalar_checks_report_bad_selection_and_production_input_failures() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let ty = FunctionValueType::new(DataType::Int32, true);
    let argument = [FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }];
    let call = || {
        CallCase::scalar(
            "malformed negation input",
            &catalogue,
            CallBinding::Operator(OperatorFunction::Negation),
            &argument,
        )
    };
    let source: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
    let values: ArrayRef = Arc::new(Int32Array::from(vec![-1, -2, -3, -4]));
    let rows = std::array::from_fn::<_, 4, _>(|_| ExpectedRow::Value);
    let args = [EvaluatedArgument::Column(&source)];
    let mut case = ScalarCase::new(call(), 4, &args, &ty, Some(&values), &rows);
    case.primary_selection = Some(&[1, 4]);
    let CheckFailure::Check { context, issue } = check_scalar(&case).unwrap_err() else {
        panic!("expected invalid selection");
    };
    assert!(matches!(*issue, CheckIssue::Input(_)));
    assert_eq!(context.selected_rows, [1, 4]);

    let wrong_type: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3, 4]));
    let compact_contents: ArrayRef = Arc::new(Int32Array::from(vec![2, 4]));
    let compact_selection = Selection::try_sparse(4, &[1, 3]).unwrap();
    let compact = SelectedValues::try_new(
        compact_selection,
        &DataType::Int32,
        compact_contents,
        Box::default(),
    )
    .unwrap();
    for (authored, matches_failure) in [
        (
            EvaluatedArgument::Column(&wrong_type),
            (|failure| matches!(failure, KernelFailure::InvalidProgram(diagnostic) if diagnostic.message() == "evaluated argument differs from its exact selected type"))
                as fn(&KernelFailure) -> bool,
        ),
        (EvaluatedArgument::SelectedColumn(&compact), |failure| {
            matches!(failure, KernelFailure::Source(source)
                if source.source().and_then(|e| e.downcast_ref()) == Some(&EvaluationContractError::ArgumentSelection))
        }),
    ] {
        let authored = [authored];
        let mut case = ScalarCase::new(call(), 4, &args, &ty, Some(&values), &rows);
        case.primary_arguments = Some(&authored);
        let CheckFailure::Check { context, issue } = check_scalar(&case).unwrap_err() else {
            panic!("expected typed evaluation failure");
        };
        assert!(
            matches!(&*issue, CheckIssue::Kernel(error) if matches_failure(error)),
            "{issue:?}"
        );
        assert_eq!(context.operation, CheckOperation::Evaluate);
        assert_eq!(context.shape, Some(RunShape::Authored));
    }
}

#[test]
fn sparse_plan_uses_all_authored_categories_and_explains_missing_rows() {
    use ExpectedRow::{RowError, SqlNull, Value};
    let catalogue = shared_installed_builtin_owner_catalogue();
    let ty = FunctionValueType::new(DataType::Int32, true);
    let argument = [FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }];
    let call = || {
        CallCase::scalar(
            "negation sparse planning",
            &catalogue,
            CallBinding::Operator(OperatorFunction::Negation),
            &argument,
        )
    };
    let overflow = RowError {
        reason: DataFailureReason::NumericOutOfRange,
        message: "integer negation overflow: -2147483648",
        public_diagnostic: Some("integer negation overflow: -2147483648"),
    };

    let input: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(1),
        Some(2),
        None,
        Some(4),
        Some(i32::MIN),
        Some(i32::MIN),
    ]));
    let output: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(-1),
        Some(-2),
        None,
        Some(-4),
        None,
        None,
    ]));
    let args = [EvaluatedArgument::Column(&input)];
    let rows = [
        Value,
        Value,
        SqlNull,
        Value,
        overflow.clone(),
        overflow.clone(),
    ];
    let case = ScalarCase::new(call(), 6, &args, &ty, Some(&output), &rows);
    let report = check_scalar(&case).unwrap();
    let selected = report
        .runs
        .iter()
        .find(|run| run.coverage.contains(&Coverage::DefaultSparse))
        .unwrap();
    assert_eq!(selected.context.selected_rows, [1, 2, 4]);

    for (input, output, rows, indication) in [
        (
            vec![None, Some(2), Some(3), Some(4)],
            vec![None, Some(-2), Some(-3), Some(-4)],
            vec![SqlNull, Value, Value, Value],
            "SqlNull occurs only at row 0",
        ),
        (
            vec![Some(1), Some(2), None, Some(i32::MIN), Some(5)],
            vec![Some(-1), Some(-2), None, None, Some(-5)],
            vec![Value, Value, SqlNull, overflow, Value],
            "append another SqlNull row",
        ),
        (
            vec![Some(1), Some(2), Some(3)],
            vec![Some(-1), Some(-2), Some(-3)],
            vec![Value, Value, Value],
            "at least four",
        ),
    ] {
        let input: ArrayRef = Arc::new(Int32Array::from(input));
        let output: ArrayRef = Arc::new(Int32Array::from(output));
        let args = [EvaluatedArgument::Column(&input)];
        let mut case = ScalarCase::new(call(), rows.len(), &args, &ty, Some(&output), &rows);
        case.additional_selection = Some(&[1, 2]);
        let err = check_scalar(&case).unwrap_err();
        assert!(
            matches!(&err, CheckFailure::Check { issue, .. } if matches!(&**issue, CheckIssue::Input(message) if message.contains(indication))),
            "{err}"
        );
    }
}

#[test]
fn broadcast_source_coordinates_are_checked_before_taking_values() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let ty = FunctionValueType::new(DataType::Int32, true);
    let argument = [FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }];
    let call = CallCase::scalar(
        "negation invalid broadcast coordinate",
        &catalogue,
        CallBinding::Operator(OperatorFunction::Negation),
        &argument,
    );
    let input: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
    let values: ArrayRef = Arc::new(Int32Array::from(vec![-1, -2, -3, -4]));
    let args = [EvaluatedArgument::Column(&input)];
    let rows = std::array::from_fn::<_, 4, _>(|_| ExpectedRow::Value);
    let mut case = ScalarCase::new(call, 4, &args, &ty, Some(&values), &rows);
    case.broadcast_sources = &[(0, 4)];
    let err = check_scalar(&case).unwrap_err();
    assert!(
        matches!(&err, CheckFailure::Check { issue, .. } if matches!(&**issue, CheckIssue::Input(message) if message.contains("broadcast source row 4"))),
        "{err}"
    );
}

#[test]
fn ordinary_executor_reports_the_actual_prepared_variant() {
    use novarocks_functions::PureCallPreparation;

    let catalogue = shared_installed_builtin_owner_catalogue();
    let ty = FunctionValueType::new(DataType::Int32, true);
    let arguments = std::array::from_fn::<_, 2, _>(|_| FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    });
    let mut call = CallCase::scalar(
        "control intrinsic passed to ordinary executor",
        &catalogue,
        CallBinding::User("coalesce"),
        &arguments,
    );
    let PureCallPreparation::Scalar { arguments } = call.preparation else {
        unreachable!("ordinary case uses scalar arguments");
    };
    call.preparation = PureCallPreparation::ControlIntrinsic { arguments };
    let case = ScalarCase::new(call, 0, &[], &ty, None, &[]);
    let CheckFailure::Check { context, issue } = check_scalar(&case).unwrap_err() else {
        panic!("expected a named prepared variant");
    };
    assert!(
        matches!(*issue, CheckIssue::UnexpectedVariant("ControlIntrinsic")),
        "{issue:?}"
    );
    assert_eq!(context.operation, CheckOperation::Prepare);
    assert_eq!(context.source, Some(PurePreparationSource::Fresh));
}
