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
use arrow_array::{StringArray, StringViewArray};
use novarocks_functions::{
    FunctionKind, PreparedPureKernel,
    authoring::{
        ArgumentControl, CallEffects, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, row::FailureReason,
    },
    testkit::{
        ControlEvent, PreparedCallPair,
        scalar::{RunShape, ScalarReport},
    },
};
use novarocks_scalar_types::{
    CallProofScope, CharacterKind, CharacterType, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVolatility,
};

pub(super) fn installed() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    TemporalFunctions
        .contribute_calendar_and_context(&mut builder)
        .unwrap();
    install(builder)
}

pub(super) fn args(types: &[FunctionValueType]) -> Vec<FunctionArgument> {
    types
        .iter()
        .cloned()
        .map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
        .collect()
}

pub(super) fn text(width: u32, layout: DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let kind =
        ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, width).unwrap());
    let value = ValueTypeRef::try_new(kind, true, storage.clone()).unwrap();
    FunctionValueType::try_from_value(value, ValueLayout::try_new(&layout, storage).unwrap())
        .unwrap()
}

pub(super) fn strings(layout: &DataType, values: Vec<Option<&str>>) -> ArrayRef {
    match layout {
        DataType::Utf8 => Arc::new(StringArray::from(values)),
        DataType::Utf8View => Arc::new(StringViewArray::from(values)),
        _ => panic!("expected text layout"),
    }
}

pub(super) fn error(reason: FailureReason, message: &str) -> ExpectedRow<'_> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(reason),
        message,
        public_diagnostic: None,
    }
}

fn verify_pair(pair: &PreparedCallPair, call: &CallCase<'_>) {
    assert_eq!(
        pair.call_effects(),
        &CallEffects {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: FunctionIntrinsicRowError::MayRaise,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::Strict,
            argument_control: ArgumentControl::OrderedNull,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment: call.environment.into(),
            proof_scope: CallProofScope::Unconditional,
        }
    );
    for prepared in [pair.fresh(), pair.frozen()] {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected a scalar kernel")
        };
        assert!(kernel.permits_selected_row_reuse());
        for ordinal in 0..call.request.arguments.len() {
            assert!(kernel.supports_scalar_broadcast(ordinal));
        }
    }
}

pub(super) fn verify(case: ScalarCase<'_>) -> ScalarReport {
    if case.primary_arguments.is_some() || case.batch_rows >= 8 {
        return verify_batch(&case);
    }
    // Preserve the original primary selection and its control trace. Repeat
    // the small fixture so the default sparse run has a positive-row
    // representative of every result category on both sides of a hole.
    let repeat = |a: &ArrayRef| arrow_select::concat::concat(&[a.as_ref(); 4]).unwrap();
    let columns = case
        .arguments
        .iter()
        .map(|arg| {
            let EvaluatedArgument::Column(column) = arg else {
                panic!("expected a column")
            };
            repeat(column)
        })
        .collect::<Vec<_>>();
    let arguments = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let expected = case.expected_values.map(repeat);
    let rows = case
        .expected_rows
        .iter()
        .cycle()
        .take(case.batch_rows * 4)
        .cloned()
        .collect::<Vec<_>>();
    let selected = (0..case.batch_rows).collect::<Vec<_>>();
    verify_batch(&ScalarCase {
        batch_rows: rows.len(),
        arguments: &arguments,
        expected_values: expected.as_ref(),
        primary_selection: Some(case.primary_selection.unwrap_or(&selected)),
        expected_rows: &rows,
        ..case
    })
}

fn verify_batch(case: &ScalarCase<'_>) -> ScalarReport {
    let report = check_scalar(case).unwrap();
    verify_pair(&report.pair, &case.call);
    assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    for ordinal in 0..case.arguments.len() {
        assert!(report.runs.iter().any(|run|matches!(run.context.shape,Some(RunShape::BroadcastScalar {argument,..}) if argument==ordinal)));
        assert!(report.runs.iter().any(|run|matches!(run.context.shape,Some(RunShape::BroadcastColumn {argument,..}) if argument==ordinal)));
    }
    report
}

// Compare otherwise identical one-row calls. The only extra work belongs to
// the additional text bytes. check_scalar replays refusals at every callback.
pub(super) fn borrowed_work(report: &ScalarReport) -> u64 {
    let trace = &report.runs[0].trace;
    assert!(trace.refusal.is_none());
    for position in trace.injectable_positions() {
        assert!(
            report
                .evaluation_replays
                .iter()
                .any(|r| r.injection.position == position
                    && trace.prefix_at(position) == Some(r.events.as_slice()))
        );
    }
    trace
        .events
        .iter()
        .map(|e| match e {
            ControlEvent::Checkpoint { units } => u64::from(*units),
            _ => panic!("expected scalar work"),
        })
        .sum()
}

// Resolve the original call before supplying the converted formals to the
// selected overload, exactly as the expression author does.
pub(super) fn replay(
    catalog: &PureEngineFunctionCatalog,
    name: &str,
    actual: &[FunctionValueType],
    formal: &[FunctionValueType],
    explicit: bool,
    output: &FunctionValueType,
) -> String {
    let control = CompileRecorder::new(None);
    let original = args(actual);
    let mut call = CallCase::scalar(name, catalog, CallBinding::User(name), &original);
    call.request.expected_result_type = explicit.then_some(output);
    let bound = call.bind(&control).unwrap();
    let expected: Vec<_> = formal
        .iter()
        .cloned()
        .map(FunctionArgumentType::Value)
        .collect();
    assert_eq!(
        bound.selected.argument_types.as_ref(),
        expected.as_slice(),
        "{name}"
    );
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(output.clone())
    );
    let converted = args(formal);
    let mut exact = CallCase::scalar(
        name,
        catalog,
        CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        },
        &converted,
    );
    exact.request.expected_result_type = Some(output);
    catalog
        .metadata()
        .validate_frozen_selection(
            &bound.function_id,
            FunctionKind::Scalar,
            &bound.selected,
            exact.request,
            &control,
        )
        .unwrap();
    let rebound = exact.bind(&control).unwrap();
    assert_eq!(rebound.selected, bound.selected);
    let fresh = exact.prepare_fresh(&rebound, &control).unwrap();
    let frozen = exact
        .prepare_frozen(&rebound, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(rebound, fresh, frozen).unwrap();
    verify_pair(&pair, &exact);
    bound.selected.overload.as_str().to_owned()
}
