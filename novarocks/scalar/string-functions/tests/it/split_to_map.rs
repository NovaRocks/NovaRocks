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
use arrow_array::{
    MapArray, StringArray,
    builder::{MapBuilder, StringViewBuilder},
};
use novarocks_functions::{
    DataFailureReason, KernelFailure, ScalarEvaluationInstance, Selection,
    authoring::{
        ArgumentControl, FunctionNullBehavior, row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    },
    testkit::{
        CountingAllocator, EvaluationRecorder,
        scalar::ExpectedRow::{RowError, SqlNull, Value},
    },
};

const NAME: &str = "split_to_map";

fn invalid_row(message: &str) -> ExpectedRow<'_> {
    RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

fn views(array: &ArrayRef) -> &StringViewArray {
    array.as_any().downcast_ref().unwrap()
}

fn map(array: &ArrayRef) -> &MapArray {
    array.as_any().downcast_ref().unwrap()
}

#[test]
fn ordered_delimiters_empty_entries_and_duplicate_keys_keep_original_diagnostics() {
    let inputs = [
        column(StringViewArray::from(vec![
            Some("甲：α※乙：※"),
            Some("甲：α※※"),
            Some(""),
            Some("a:1|a:2|bad"),
            Some("x:1:2"),
            None,
            Some("a"),
            Some("b"),
            Some("c"),
            Some("=1;z="),
            Some("x=1;x=2=3"),
            Some("a=1"),
            Some("a=1"),
        ])),
        column(StringViewArray::from(vec![
            Some("※"),
            Some("※"),
            Some("|"),
            Some("|"),
            Some("|"),
            Some(""),
            Some(""),
            Some("|"),
            Some("※"),
            Some(";"),
            Some(";"),
            None,
            Some(";"),
        ])),
        column(StringViewArray::from(vec![
            Some("："),
            Some("："),
            Some(":"),
            Some(":"),
            Some(":"),
            Some(""),
            Some(""),
            Some(""),
            Some("※"),
            Some("="),
            Some("="),
            Some("="),
            None,
        ])),
    ];
    let mut output = MapBuilder::new(None, StringViewBuilder::new(), StringViewBuilder::new());
    let malformed = invalid_row("Key-value delimiter must appear exactly once in each entry");
    let rows = [
        Value,
        malformed.clone(),
        Value,
        invalid_row("Duplicate keys are not allowed"),
        malformed.clone(),
        SqlNull,
        invalid_row("entryDelimiter is empty"),
        invalid_row("keyValueDelimiter is empty"),
        invalid_row("entryDelimiter and keyValueDelimiter must not be the same"),
        Value,
        malformed,
        SqlNull,
        SqlNull,
    ];
    for (index, row) in rows.iter().enumerate() {
        let items: &[(&str, &str)] = match index {
            0 => &[("甲", "α"), ("乙", "")],
            9 => &[("", "1"), ("z", "")],
            _ => &[],
        };
        for &(key, value) in items {
            output.keys().append_value(key);
            output.values().append_value(value);
        }
        output.append(matches!(row, Value)).unwrap();
    }
    let expected = column(output.finish());
    let args = arguments(&inputs);
    let runtime = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
    let call = CallCase::scalar(NAME, catalogue(), binding(NAME), &args);
    let mut case = ScalarCase::new(
        call,
        rows.len(),
        &runtime,
        &expected.0,
        Some(&expected.1),
        &rows,
    );
    case.broadcast_sources = &[(0, 0), (1, 0), (2, 0)];
    case.additional_selection = Some(&[0, 2, 5, 6]);
    let report = check_scalar(&case).unwrap();
    assert!(report.skipped.is_empty());
    assert_eq!(
        report.pair.call_effects().null_behavior,
        FunctionNullBehavior::Strict
    );
    assert_eq!(
        report.pair.call_effects().argument_control,
        ArgumentControl::OrderedNull
    );
}

#[test]
fn sparse_rows_keep_source_regions_and_selected_error_ordinal() {
    let source = vec![
        Some("long selected key=;b=long selected value"),
        Some("ignored malformed"),
        Some(""),
        None,
        Some("k=v;k=w"),
    ];
    for input in [
        column(StringViewArray::from(source.clone())),
        column(StringArray::from(source)),
    ] {
        let inputs = [
            input,
            column(StringViewArray::from(vec![";"; 5])),
            column(StringViewArray::from(vec!["="; 5])),
        ];
        let args = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            prepare(NAME, &inputs),
            Some(host.clone()),
        )
        .unwrap();
        let output = instance
            .evaluate(
                Selection::try_sparse(5, &[0, 2, 3, 4]).unwrap(),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert_eq!(output.errors().len(), 1);
        assert_eq!(output.errors()[0].selected_ordinal(), 3);
        assert_eq!(
            output.errors()[0].reason(),
            DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
        );
        let result = map(output.values());
        assert_eq!(result.value_offsets(), &[0, 2, 2, 2, 2]);
        assert!(result.is_valid(1) && result.is_null(2) && result.is_null(3));
        let keys = views(result.keys());
        let values = views(result.values());
        assert_eq!(
            keys.iter().collect::<Vec<_>>(),
            [Some("long selected key"), Some("b")]
        );
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some(""), Some("long selected value")]
        );
        drop(output);
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn duplicate_rows_publish_no_pairs_or_sources_and_success_borrows_the_long_region() {
    let long = "界".repeat(4096);
    for duplicate in [true, false] {
        let middle = format!("k={long};{}=2", if duplicate { "k" } else { "z" });
        let inputs = [
            column(StringViewArray::from(vec![
                "a=1;b=2",
                middle.as_str(),
                "x=3",
            ])),
            column(StringViewArray::from(vec![";"; 3])),
            column(StringViewArray::from(vec!["="; 3])),
        ];
        let args = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
        let prepared = prepare(NAME, &inputs);
        let run = |host: Arc<CountingAllocator>| {
            let mut instance =
                ScalarEvaluationInstance::instantiate_with_allocator(prepared.clone(), Some(host))?;
            let output = instance.evaluate(
                Selection::all(3),
                &args,
                &EvaluationRecorder::new(false, None),
            )?;
            Ok::<_, KernelFailure>(output.into_parts())
        };
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let (_, array, errors) = run(host.clone()).unwrap();
        let result = map(&array);
        let keys = views(result.keys());
        let values = views(result.values());
        if duplicate {
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].selected_ordinal(), 1);
            assert_eq!(
                errors[0].reason(),
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
            );
            assert_eq!(errors[0].message(), "Duplicate keys are not allowed");
            assert_eq!(result.value_offsets(), &[0, 2, 2, 3]);
            assert!(result.is_null(1));
            assert_eq!(
                keys.iter().collect::<Vec<_>>(),
                [Some("a"), Some("b"), Some("x")]
            );
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                [Some("1"), Some("2"), Some("3")]
            );
            assert!(keys.data_buffers().is_empty() && values.data_buffers().is_empty());
        } else {
            assert!(errors.is_empty());
            assert_eq!(result.value_offsets(), &[0, 2, 4, 5]);
            assert_eq!(
                keys.iter().collect::<Vec<_>>(),
                [Some("a"), Some("b"), Some("k"), Some("z"), Some("x")]
            );
            assert_eq!(values.value(2), long);
            assert_eq!(
                values.value(2).as_ptr(),
                views(&inputs[0].1).value(1)[2..].as_ptr()
            );
        }
        drop(array);
        assert_eq!(host.outstanding(), 0);
        // Find the first real refusal from the successful allocation path,
        // without assuming that borrowed payload bytes are copied.
        let mut ok = host.reservation_totals().0;
        let mut denied = 0;
        while ok > denied + 1 {
            let limit = denied + (ok - denied) / 2;
            let host = Arc::new(CountingAllocator::new(limit));
            match run(host.clone()).map(drop) {
                Ok(()) => ok = limit,
                Err(KernelFailure::ResourceExhausted) => denied = limit,
                Err(error) => panic!("unexpected allocation failure: {error:?}"),
            }
            assert_eq!(host.outstanding(), 0);
        }
        let host = Arc::new(CountingAllocator::new(denied));
        assert!(matches!(
            run(host.clone()),
            Err(KernelFailure::ResourceExhausted)
        ));
        assert!(host.reservation_totals().0 > 0);
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn split_to_map_checks_control_while_scanning_one_long_entry() {
    let entry = format!("x={}", "y".repeat(4096));
    cancel_long_call(NAME, &[text(&entry), text(","), text("=")]);
}

const MULTI: &str = "split_to_multimap";

#[test]
fn multimap_keeps_interleaved_values_and_rejects_whole_bad_rows() {
    use arrow_array::builder::ListBuilder;
    let inputs = [
        column(StringViewArray::from(vec![
            Some("猫:1,b:0,猫:2,猫:2,"),
            Some("x:1,x:2,bad"),
            Some("猫=>三||猫=>四"),
            Some("aaa"),
            Some("aaaa"),
            Some(""),
            Some(":,k:"),
            Some(""),
            Some(""),
            Some(""),
            None,
        ])),
        column(StringViewArray::from(vec![
            ",", ",", "||", ",", ",", ",", ",", "", ",", ",", "",
        ])),
        column(StringViewArray::from(vec![
            ":", ":", "=>", "aa", "aa", ":", ":", "", "", ",", "",
        ])),
    ];
    let malformed = invalid_row("Key-value delimiter must appear exactly once in each entry");
    let rows = [
        Value,
        malformed.clone(),
        Value,
        Value,
        malformed,
        Value,
        Value,
        invalid_row("entryDelimiter is empty"),
        invalid_row("keyValueDelimiter is empty"),
        invalid_row("entryDelimiter and keyValueDelimiter must not be the same"),
        SqlNull,
    ];
    let mut output = MapBuilder::new(
        None,
        StringViewBuilder::new(),
        ListBuilder::new(StringViewBuilder::new()),
    );
    for (i, row) in rows.iter().enumerate() {
        let entries: &[(&str, &[&str])] = match i {
            0 => &[("猫", &["1", "2", "2"]), ("b", &["0"])],
            2 => &[("猫", &["三", "四"])],
            3 => &[("", &["a"])],
            6 => &[("", &[""]), ("k", &[""])],
            _ => &[],
        };
        for &(key, items) in entries {
            output.keys().append_value(key);
            for value in items {
                output.values().values().append_value(value);
            }
            output.values().append(true);
        }
        output.append(matches!(row, Value)).unwrap();
    }
    let expected = column(output.finish());
    let args = arguments(&inputs);
    let runtime = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
    let call = CallCase::scalar(MULTI, catalogue(), binding(MULTI), &args);
    let mut case = ScalarCase::new(
        call,
        rows.len(),
        &runtime,
        &expected.0,
        Some(&expected.1),
        &rows,
    );
    case.broadcast_sources = &[(0, 0), (1, 0), (2, 0)];
    case.additional_selection = Some(&[0, 1, 2, 5, 10]);
    assert!(check_scalar(&case).unwrap().skipped.is_empty());
}

#[test]
fn multimap_borrows_values_and_propagates_allocation_failure_and_cancellation() {
    use arrow_array::ListArray;
    let source = format!("key={};other=1;key=end", "界".repeat(128));
    let inputs = [text(&source), text(";"), text("=")];
    let args = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
    let prepared = prepare(MULTI, &inputs);
    for budget in [usize::MAX, 0] {
        let host = Arc::new(CountingAllocator::new(budget));
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            prepared.clone(),
            Some(host.clone()),
        )
        .unwrap();
        let output = instance.evaluate(
            Selection::try_sparse(5, &[0]).unwrap(),
            &args,
            &EvaluationRecorder::new(false, None),
        );
        if budget == 0 {
            assert!(matches!(output, Err(KernelFailure::ResourceExhausted)));
        } else {
            let output = output.unwrap();
            let lists = map(output.values())
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            let values = views(lists.values());
            assert_eq!(
                values.value(0).as_ptr(),
                views(&inputs[0].1).value(0)[4..].as_ptr()
            );
            assert_eq!(values.value(1), "end");
        }
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
    cancel_long_call(
        MULTI,
        &[text(&"a:1,b:2,".repeat(512)), text(","), text(":")],
    );
}
