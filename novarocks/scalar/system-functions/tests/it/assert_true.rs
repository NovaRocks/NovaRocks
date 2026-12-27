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

use std::{num::NonZeroU16, sync::Arc};

use arrow_array::{ArrayRef, BooleanArray, StringArray, StringViewArray};
use arrow_schema::DataType;
use novarocks_failure_types::{DIAGNOSTIC_MAX_BYTES, FailureReason, domain};
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionBindingError,
    FunctionBundleContributor, FunctionId, FunctionIntrinsicRowError, FunctionResultType,
    FunctionValueType, PreparedPureKernel, ScalarEvaluationInstance, SelectedValues, Selection,
    authoring::{ArgumentControl, FunctionNullBehavior},
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        PreparedCallPair, installed_functions,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_system_functions::SystemFunctions;

const FALSE: &str = "assert_true failed due to false value";
const NULL: &str = "assert_true failed due to null value";

fn reason() -> DataFailureReason {
    DataFailureReason::Domain(FailureReason::new(
        domain::KERNEL,
        NonZeroU16::new(422).unwrap(),
    ))
}

fn argument(ty: DataType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::new(ty, true),
        constant: None,
    }
}

#[test]
fn failed_assertion_uses_default_or_first_non_null_message_and_tracks_the_failed_row() {
    let catalog = installed_functions(|builder| SystemFunctions.contribute(builder));
    let id = FunctionId::try_new("builtin.scalar/assert_true/v1").unwrap();
    let conditions: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(false),
        None,
        Some(true),
    ]));
    let messages: ArrayRef = Arc::new(StringArray::from(vec![
        None,
        Some("custom failure"),
        None,
        None,
    ]));
    let values = [
        EvaluatedArgument::Column(&conditions),
        EvaluatedArgument::Column(&messages),
    ];
    let expected: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), None, None, Some(true)]));
    let arguments = [argument(DataType::Boolean), argument(DataType::Utf8)];
    let result = FunctionValueType::new(DataType::Boolean, false);
    let mut keys = Vec::new();
    for argc in 1..=2 {
        let args = &arguments[..argc];
        let control = CompileRecorder::new(None);
        let public = CallCase::scalar(
            "assert_true",
            &catalog,
            CallBinding::User("assert_true"),
            args,
        );
        assert!(matches!(
            public.bind(&control),
            Err(FunctionBindingError::HiddenFunction)
        ));
        let call = CallCase::scalar("assert_true", &catalog, CallBinding::Trusted(&id), args);
        let binding = call.bind(&control).unwrap();
        assert_eq!(
            binding.selected.result_type,
            FunctionResultType::Scalar(result.clone())
        );
        keys.push(binding.selected.overload.clone());
        let failure = |message| ExpectedRow::RowError {
            message,
            public_diagnostic: None,
            reason: reason(),
        };
        check_scalar(&ScalarCase::new(
            call,
            4,
            &values[..argc],
            &result,
            Some(&expected),
            &[
                ExpectedRow::Value,
                failure(if argc == 1 { FALSE } else { "custom failure" }),
                failure(NULL),
                ExpectedRow::Value,
            ],
        ))
        .unwrap();
        assert!(control.snapshot().violation.is_none());
    }
    assert_ne!(keys[0], keys[1]);
}

fn with_message(ty: DataType) -> [ScalarEvaluationInstance; 2] {
    let catalog = installed_functions(|builder| SystemFunctions.contribute(builder));
    let id = FunctionId::try_new("builtin.scalar/assert_true/v1").unwrap();
    let arguments = [argument(DataType::Boolean), argument(ty)];
    let call = CallCase::scalar(
        "assert_true",
        &catalog,
        CallBinding::Trusted(&id),
        &arguments,
    );
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    assert_eq!(
        pair.call_effects().argument_control,
        ArgumentControl::OrderedNull
    );
    assert_eq!(
        pair.call_effects().own_row_error,
        FunctionIntrinsicRowError::MayRaise
    );
    assert_eq!(
        pair.call_effects().null_behavior,
        FunctionNullBehavior::CalledOnNull
    );
    assert!(control.snapshot().violation.is_none());
    [pair.fresh(), pair.frozen()].map(|prepared| {
        let effects = prepared.effects();
        assert!(
            !effects
                .for_use(effects.context())
                .unwrap()
                .may_raise_invocation_data
        );
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected scalar")
        };
        assert!(!kernel.permits_selected_row_reuse());
        assert!(!kernel.supports_scalar_broadcast(0));
        assert!(!kernel.supports_scalar_broadcast(1));
        ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(Arc::new(CountingAllocator::new(usize::MAX))),
        )
        .unwrap()
    })
}

fn check(output: SelectedValues<'_>, values: &[Option<bool>], errors: &[(usize, &str)]) {
    let result = output
        .values()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert_eq!(result.iter().collect::<Vec<_>>(), values);
    assert_eq!(output.errors().len(), errors.len());
    for (actual, &(ordinal, message)) in output.errors().iter().zip(errors) {
        assert_eq!(actual.selected_ordinal(), ordinal);
        assert_eq!(actual.reason(), reason());
        assert_eq!(actual.message(), message);
        assert_eq!(actual.public_diagnostic(), None);
    }
}

#[test]
fn assert_true_preserves_the_whole_selected_message_domain() {
    let conditions: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true, false]));
    let messages: ArrayRef = Arc::new(StringArray::from(vec![
        Some("甲"),
        None,
        Some("乙"),
        Some("丙"),
    ]));
    let arguments = [
        EvaluatedArgument::Column(&conditions),
        EvaluatedArgument::Column(&messages),
    ];
    for mut instance in with_message(DataType::Utf8) {
        let control = EvaluationRecorder::new(false, None);
        check(
            instance
                .evaluate(Selection::all(4), &arguments, &control)
                .unwrap(),
            &[Some(true), None, Some(true), None],
            &[(1, "甲"), (3, "甲")],
        );
        let selection = Selection::try_sparse(4, &[1, 2, 3]).unwrap();
        check(
            instance.evaluate(selection, &arguments, &control).unwrap(),
            &[None, Some(true), None],
            &[(0, "乙"), (2, "乙")],
        );
        assert!(control.snapshot().violation.is_none());
    }
}

#[test]
fn failed_assertion_borrows_the_first_selected_view_message_and_keeps_null_failure() {
    let conditions: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(true),
        Some(false),
        Some(false),
        None,
    ]));
    let messages: ArrayRef = Arc::new(StringViewArray::from(vec![
        None,
        Some("unselected earlier message"),
        Some("Selected Brighton Marina failure"),
        Some("unselected later message"),
        Some("selected null condition uses its own failure"),
    ]));
    let arguments = [
        EvaluatedArgument::Column(&conditions),
        EvaluatedArgument::Column(&messages),
    ];
    let selection = Selection::try_sparse(5, &[0, 2, 4]).unwrap();
    for mut instance in with_message(DataType::Utf8View) {
        let control = EvaluationRecorder::new(false, None);
        check(
            instance.evaluate(selection, &arguments, &control).unwrap(),
            &[Some(true), None, None],
            &[(1, "Selected Brighton Marina failure"), (2, NULL)],
        );
        assert!(control.snapshot().violation.is_none());
    }
}

#[test]
fn empty_text_is_a_message_and_only_all_nulls_mean_default() {
    let conditions: ArrayRef = Arc::new(BooleanArray::from(vec![None, Some(false), Some(false)]));
    let prefix = "x".repeat(DIAGNOSTIC_MAX_BYTES - 1);
    let long = format!("{prefix}界");
    for mut instance in with_message(DataType::Utf8View) {
        for (messages, expected) in [
            ([Some(""), Some("later"), None], ""),
            ([None, None, None], FALSE),
            ([None, None, Some(long.as_str())], prefix.as_str()),
        ] {
            let messages: ArrayRef = Arc::new(StringViewArray::from(messages.to_vec()));
            let arguments = [
                EvaluatedArgument::Column(&conditions),
                EvaluatedArgument::Column(&messages),
            ];
            let control = EvaluationRecorder::new(false, None);
            check(
                instance
                    .evaluate(Selection::all(3), &arguments, &control)
                    .unwrap(),
                &[None, None, None],
                &[(0, NULL), (1, expected), (2, expected)],
            );
            assert!(control.snapshot().violation.is_none());
        }
    }
}

#[test]
fn insert_guard_is_trusted_only_and_fails_both_false_and_unknown() {
    use novarocks_failure_types::kernel_reason::{
        INSERT_ROW_FILTER_MESSAGE, INSERT_ROW_FILTER_VIOLATION,
    };
    let catalog = installed_functions(|builder| SystemFunctions.contribute(builder));
    let id = FunctionId::try_new("builtin.scalar/assert_insert_row/v1").unwrap();
    let args = [argument(DataType::Boolean)];
    let public = CallCase::scalar(
        "assert_insert_row",
        &catalog,
        CallBinding::User("assert_insert_row"),
        &args,
    );
    assert!(matches!(
        public.bind(&CompileRecorder::new(None)),
        Err(FunctionBindingError::HiddenFunction)
    ));
    let call = CallCase::scalar(
        "assert_insert_row",
        &catalog,
        CallBinding::Trusted(&id),
        &args,
    );
    let conditions: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(false),
        Some(true),
        None,
        Some(true),
    ]));
    let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        None,
        Some(true),
        None,
        Some(true),
    ]));
    let denied = || ExpectedRow::RowError {
        message: INSERT_ROW_FILTER_MESSAGE,
        public_diagnostic: None,
        reason: DataFailureReason::Domain(INSERT_ROW_FILTER_VIOLATION),
    };
    check_scalar(&ScalarCase::new(
        call,
        5,
        &[EvaluatedArgument::Column(&conditions)],
        &FunctionValueType::new(DataType::Boolean, false),
        Some(&expected),
        &[
            ExpectedRow::Value,
            denied(),
            ExpectedRow::Value,
            denied(),
            ExpectedRow::Value,
        ],
    ))
    .unwrap();
}
