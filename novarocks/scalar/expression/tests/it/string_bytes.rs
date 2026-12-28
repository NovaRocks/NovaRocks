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
//! Selected expression execution for the installed byte, URI and regexp functions.

use crate::catalogue::{Text, Value, installed};
use crate::root_output::{assert_root, root_type};
use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BinaryViewArray, Int64Array, StringArray, StringViewArray,
    },
    datatypes::{DataType, Schema},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use novarocks_expression::{
    CompiledExprSet, CompiledExpressionInstance, EvaluationInput, ExprEvaluationFailure,
    ScopeLayouts, compile_expr_set_pure,
    testkit::{
        CallbackControl, CountingAllocator, HarnessControl, PassThroughCallHost, callback_causes,
        constant_policy,
        expression_text::{TextColumn, TextContext, TextError, type_expression_text},
    },
};
use novarocks_expression_types::{RootOrdinal, ValueId};
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, KernelEvaluationControl, KernelFailure, ScalarInvocationActivation,
    ScalarInvocationScope, SelectedValues, Selection,
};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, CompileCheckpoints, CompilePhase, DecimalOverflowPolicy,
    FunctionValueType, SemanticParameters, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use std::{convert::Infallible, sync::Arc};

const ROOT: RootOrdinal = RootOrdinal::new(0);

fn varchar_kind(width: u32) -> ValueKind {
    ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, width).unwrap())
}

fn varchar(name: &str, ordinal: u32, width: u32) -> TextColumn {
    let value =
        ValueTypeRef::try_new(varchar_kind(width), true, ValueTypeStorageLifetime::pure()).unwrap();
    let layout =
        ValueLayout::try_from_normalized_arrow(DataType::Utf8, ValueTypeStorageLifetime::pure())
            .unwrap();
    TextColumn {
        name: name.to_owned(),
        value: ValueId::new(ordinal),
        value_type: FunctionValueType::try_from_value(value, layout).unwrap(),
    }
}

fn batch(columns: &[TextColumn], arrays: Vec<ArrayRef>) -> RecordBatch {
    let fields = columns
        .iter()
        .map(|col| col.value_type.try_to_field(&col.name).unwrap())
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn text_program(
    sql: &str,
    columns: &[TextColumn],
) -> Result<(Arc<CompiledExprSet>, FunctionValueType), TextError> {
    text_program_with(sql, columns, installed(&[&Text, &Value]))
}

fn text_program_with(
    sql: &str,
    columns: &[TextColumn],
    functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
) -> Result<(Arc<CompiledExprSet>, FunctionValueType), TextError> {
    let parameters = SemanticParameters::default();
    let context = TextContext {
        functions: &functions,
        constant_policy: constant_policy(),
        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        parameters: &parameters,
    };
    let typed = type_expression_text(sql, columns, &context, &HarnessControl)?;
    let unit = typed.unit();
    let result = unit
        .definition(unit.root(ROOT).unwrap().definition)
        .unwrap()
        .ty
        .clone();
    let mut work =
        CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
    let program = compile_expr_set_pure(
        unit,
        typed.environment(),
        ScopeLayouts {
            ports: typed.layout().map_or(&[], std::slice::from_ref),
            all_ports: None,
        },
        context.constant_policy,
        &functions,
        &mut work,
    )
    .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    work.finish().unwrap();
    Ok((program, result))
}

struct Evaluator {
    instance: CompiledExpressionInstance,
    declared: FunctionValueType,
}

fn instance(program: &Arc<CompiledExprSet>, allocation: &Arc<CountingAllocator>) -> Evaluator {
    let instance = CompiledExpressionInstance::try_new_with_allocator(
        Arc::clone(program),
        ROOT,
        &HarnessControl,
        Some(allocation.clone()),
    )
    .unwrap();
    Evaluator {
        instance,
        declared: root_type(program, ROOT),
    }
}

fn evaluate<'a>(
    evaluator: &mut Evaluator,
    batch: &RecordBatch,
    selection: Selection<'a>,
    control: &dyn KernelEvaluationControl,
) -> Result<SelectedValues<'a>, ExprEvaluationFailure<Infallible>> {
    let output = evaluator.instance.evaluate(
        EvaluationInput::Batch {
            batch,
            source: None,
        },
        ScalarInvocationScope::new(selection, selection),
        ScalarInvocationActivation::Activated,
        control,
        &mut PassThroughCallHost,
    )?;
    assert_root(&evaluator.declared, &output);
    Ok(output)
}

fn view_strings(out: &SelectedValues<'_>) -> Vec<Option<String>> {
    out.values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap()
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

#[test]
fn base64_uses_the_original_binary_carrier_through_selected_calls() {
    let columns = [TextColumn {
        name: "b".to_owned(),
        value: ValueId::new(11),
        value_type: FunctionValueType::new(DataType::Binary, true),
    }];
    let array: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&b"guard"[..]),
        Some(&[0xff, 0x00][..]),
        Some(&b"unselected"[..]),
        None,
        Some(&b""[..]),
    ]));
    let batch = batch(&columns, vec![array.slice(1, 4)]);
    let selected = Selection::try_sparse(4, &[0, 2, 3]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    let (encode, ty) = text_program("to_base64(b)", &columns).unwrap();
    assert_eq!(ty.value_type().kind(), &ValueKind::String);
    let encoded = evaluate(
        &mut instance(&encode, &allocation),
        &batch,
        selected,
        &HarnessControl,
    )
    .unwrap();
    assert_eq!(encoded.selection(), selected);
    assert_eq!(
        view_strings(&encoded),
        [Some("/wA=".into()), None, Some(String::new())]
    );
    assert!(encoded.errors().is_empty());

    let (round_trip, ty) = text_program("from_base64(to_base64(b))", &columns).unwrap();
    assert_eq!(ty.value_type().kind(), &ValueKind::Binary);
    let decoded = evaluate(
        &mut instance(&round_trip, &allocation),
        &batch,
        selected,
        &HarnessControl,
    )
    .unwrap();
    assert_eq!(
        decoded
            .values()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(&[0xff, 0x00][..]), None, Some(&b""[..])]
    );
    assert!(decoded.errors().is_empty());
    assert!(matches!(
        text_program("to_base64('abc')", &[]),
        Err(TextError::Typing { .. })
    ));

    let (literal, ty) = text_program("to_base64(X'FF00')", &[]).unwrap();
    assert_eq!(ty.data_type(), &DataType::Utf8View);
    let unit = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .unwrap();
    let actual = evaluate(
        &mut instance(&literal, &allocation),
        &unit,
        Selection::all(1),
        &HarnessControl,
    )
    .unwrap();
    assert_eq!(view_strings(&actual), [Some("/wA=".into())]);
}

#[test]
fn url_extraction_keeps_declared_width_and_compares_raw_parameter_keys() {
    let source = varchar("uri", 11, 128);
    let uri: ArrayRef = Arc::new(StringArray::from(vec![
        Some("/a?%71=first+name&q=second%26name"),
        Some("unselected"),
        Some("HTTP://ExAmPle.test:80/a/../b"),
        Some("http://["),
        None,
    ]));
    let key = varchar("key", 12, 16);
    let keys: ArrayRef = Arc::new(StringArray::from(vec![
        Some("q"),
        None,
        Some("q"),
        Some("q"),
        Some("q"),
    ]));
    let selection = Selection::try_sparse(5, &[0, 2, 3, 4]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, columns, arrays, expected) in [
        (
            "url_extract_host(uri)",
            vec![source.clone()],
            vec![uri.clone()],
            [Some(""), Some("ExAmPle.test"), None, None],
        ),
        (
            "url_extract_path(uri)",
            vec![source.clone()],
            vec![uri.clone()],
            [Some("/a"), Some("/a/../b"), None, None],
        ),
        (
            "url_extract_parameter(uri,key)",
            vec![source.clone(), key],
            vec![uri.clone(), keys],
            [Some("second&name"), None, None, None],
        ),
        (
            "url_extract_parameter(uri,'%71')",
            vec![source],
            vec![uri],
            [Some("first name"), None, None, None],
        ),
    ] {
        let (program, ty) = text_program(sql, &columns).unwrap();
        assert_eq!(ty.value_type().kind(), &varchar_kind(128), "{sql}");
        assert_eq!(ty.data_type(), &DataType::Utf8View, "{sql}");
        let actual = evaluate(
            &mut instance(&program, &allocation),
            &batch(&columns, arrays),
            selection,
            &HarnessControl,
        )
        .unwrap();
        assert_eq!(actual.selection(), selection);
        let decoded = view_strings(&actual);
        assert_eq!(
            decoded,
            expected.map(|value| value.map(str::to_owned)),
            "{sql}"
        );
        assert!(actual.errors().is_empty(), "{sql}");
    }
}

#[test]
fn regexp_literal_and_column_patterns_have_the_same_data_error_policy() {
    let source = varchar("s", 11, 16);
    let pattern = varchar("p", 12, 4);
    let input: ArrayRef = Arc::new(StringArray::from(vec![
        None,
        Some("éé"),
        Some("ababa"),
        Some("ignored"),
    ]));
    let patterns: ArrayRef = Arc::new(StringArray::from(vec![
        Some("["),
        Some("["),
        Some("["),
        Some("["),
    ]));
    let selection = Selection::try_sparse(4, &[0, 1, 2]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, columns, arrays) in [
        (
            "regexp_count(s,'[')",
            vec![source.clone()],
            vec![input.clone()],
        ),
        (
            "regexp_count(s,p)",
            vec![source.clone(), pattern],
            vec![input.clone(), patterns],
        ),
    ] {
        let (program, ty) = text_program(sql, &columns).unwrap();
        assert_eq!(ty.data_type(), &DataType::Int64);
        let mut evaluator = instance(&program, &allocation);
        let batch = batch(&columns, arrays);
        let result = evaluate(&mut evaluator, &batch, selection, &HarnessControl).unwrap();
        assert_eq!(result.values().null_count(), 3);
        assert_eq!(
            result
                .errors()
                .iter()
                .map(|error| (error.selected_ordinal(), error.reason()))
                .collect::<Vec<_>>(),
            [
                (1, DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)),
                (2, DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT))
            ]
        );
        let empty = evaluate(
            &mut evaluator,
            &batch,
            Selection::try_sparse(4, &[]).unwrap(),
            &HarnessControl,
        )
        .unwrap();
        assert_eq!(empty.values().len(), 0);
        assert_eq!(empty.values().data_type(), &DataType::Int64);
        assert!(empty.errors().is_empty());
    }
    let (program, _) = text_program("regexp_count(s,'.')", std::slice::from_ref(&source)).unwrap();
    let actual = evaluate(
        &mut instance(&program, &allocation),
        &batch(&[source], vec![input]),
        selection,
        &HarnessControl,
    )
    .unwrap();
    assert_eq!(
        actual
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [None, Some(2), Some(5)]
    );
}

#[test]
fn regexp_replace_preserves_selected_row_order_and_try_scope() {
    let columns = [
        varchar("s", 11, 16),
        varchar("p", 12, 8),
        varchar("r", 13, 8),
    ];
    let batch = batch(
        &columns,
        vec![
            Arc::new(StringArray::from(vec![
                Some("unselected"),
                None,
                Some("a"),
                Some("abc"),
                Some("a"),
                Some("a"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("["),
                Some("["),
                Some("["),
                Some("z"),
                Some("(a)"),
                Some("(a)"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("$2"),
                Some("$2"),
                None,
                Some("$2"),
                Some("$2"),
                Some("$1x"),
            ])),
        ],
    );
    let selection = Selection::try_sparse(6, &[1, 2, 3, 4, 5]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, error_ordinals) in [
        ("regexp_replace(s,p,r)", &[1, 3][..]),
        ("TRY(regexp_replace(s,p,r))", &[][..]),
    ] {
        let (program, _) = text_program(sql, &columns).unwrap();
        let result = evaluate(
            &mut instance(&program, &allocation),
            &batch,
            selection,
            &HarnessControl,
        )
        .unwrap();
        assert_eq!(result.selection(), selection);
        assert_eq!(
            view_strings(&result),
            [None, None, Some("abc".into()), None, Some("ax".into())]
        );
        assert_eq!(
            result
                .errors()
                .iter()
                .map(|error| error.selected_ordinal())
                .collect::<Vec<_>>(),
            error_ordinals
        );
        assert!(result.errors().iter().all(|error| error.reason() == DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)));
    }
    let (budget, _) = text_program("TRY(regexp_replace(s,p,r))", &columns).unwrap();
    let allocation = Arc::new(CountingAllocator::new(0));
    assert!(matches!(
        evaluate(
            &mut instance(&budget, &allocation),
            &batch,
            selection,
            &HarnessControl
        ),
        Err(ExprEvaluationFailure::Kernel(
            KernelFailure::ResourceExhausted
        ))
    ));
    assert_eq!(allocation.outstanding(), 0);
}

#[test]
fn ordered_regexp_uses_sliced_cells_and_preserves_capability_failures() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_function_types::kernel_failure::UNSUPPORTED_REGEXP_PATTERN;
    let columns = [
        varchar("s", 11, 16),
        varchar("p", 12, 8),
        varchar("r", 13, 8),
    ];
    let input = batch(
        &columns,
        vec![
            Arc::new(StringArray::from(vec![
                Some("before"),
                None,
                Some("x"),
                Some("aa"),
                Some("a"),
                Some("ba"),
                Some("after"),
            ])),
            Arc::new(StringArray::from(vec![
                "(?=x)", "(?=x)", "(?=x)", "(a)", "[", "(a)", "(?=x)",
            ])),
            Arc::new(StringArray::from(vec![
                Some("before"),
                Some("x"),
                None,
                None,
                None,
                Some("$1!"),
                Some("after"),
            ])),
        ],
    )
    .slice(1, 5);
    let selection = Selection::try_sparse(5, &[0, 2, 3, 4]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    let (program, _) = text_program("regexp_replace(s,p,r)", &columns).unwrap();
    let result = evaluate(
        &mut instance(&program, &allocation),
        &input,
        selection,
        &HarnessControl,
    )
    .unwrap();
    assert_eq!(
        view_strings(&result),
        [None, None, None, Some("ba!".into())]
    );
    assert_eq!(result.errors().len(), 1);
    assert_eq!(result.errors()[0].selected_ordinal(), 2);
    assert_eq!(
        result.errors()[0].reason(),
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
    );

    let (program, _) = text_program("TRY(regexp_replace(s,p,r))", &columns).unwrap();
    let Err(ExprEvaluationFailure::Kernel(error)) = evaluate(
        &mut instance(&program, &allocation),
        &input,
        Selection::try_sparse(5, &[1]).unwrap(),
        &HarnessControl,
    ) else {
        panic!("unsupported pattern must precede NULL replacement and escape TRY");
    };
    assert_eq!(error.failure_fact().class(), FailureClass::Unsupported);
    assert_eq!(error.failure_fact().reason(), UNSUPPORTED_REGEXP_PATTERN);
}

#[test]
fn ordered_regexp_keeps_the_first_checkpoint_failure_and_releases_its_allocations() {
    let columns = [
        varchar("s", 11, 1024),
        varchar("p", 12, 8),
        varchar("r", 13, 8),
    ];
    let source = "x".repeat(700);
    let batch = batch(
        &columns,
        vec![
            Arc::new(StringArray::from(vec![source.as_str()])),
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(StringArray::from(vec!["b"])),
        ],
    );
    let (program, _) = text_program("regexp_replace(s,p,r)", &columns).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    let trace_control = CallbackControl::new(KernelFailure::Cancelled, usize::MAX);
    let all = Selection::all(1);
    evaluate(
        &mut instance(&program, &allocation),
        &batch,
        all,
        &trace_control,
    )
    .unwrap();
    assert_eq!(allocation.outstanding(), 0);
    let trace = trace_control.trace();
    assert!(trace.contains(&256));
    assert!(trace.iter().all(|units| *units <= 256));
    let causes = callback_causes([
        "guarded-origin-invalid",
        "guarded-origin-internal",
        "guarded-origin-operational",
    ]);
    for index in 1..=trace.len() {
        for cause in &causes {
            let mut evaluator = instance(&program, &allocation);
            let control = CallbackControl::new(cause.clone(), index);
            assert!(matches!(
                evaluate(&mut evaluator, &batch, all, &control),
                Err(ExprEvaluationFailure::Kernel(actual)) if &actual == cause
            ));
            assert_eq!(control.trace(), trace[..index]);
            assert_eq!(allocation.outstanding(), 0);
            let after = CallbackControl::new(KernelFailure::Cancelled, usize::MAX);
            assert!(matches!(
                evaluate(&mut evaluator, &batch, all, &after),
                Err(ExprEvaluationFailure::Kernel(KernelFailure::InstanceFailed))
            ));
            assert!(after.trace().is_empty());
        }
    }
    let (reserved, refunded) = allocation.reservation_totals();
    assert!(reserved > 0);
    assert_eq!(reserved, refunded);
}

#[test]
fn normalize_replays_row_errors_to_every_demanded_dictionary_occurrence() {
    use arrow::array::{DictionaryArray, Int32Array, StringViewArray, types::Int32Type};

    let columns = [("s", 0), ("form", 1)].map(|(name, ordinal)| TextColumn {
        name: name.to_owned(),
        value: ValueId::new(ordinal),
        value_type: FunctionValueType::new(DataType::Utf8View, true),
    });
    let dictionary = |keys, bottom| -> ArrayRef {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(bottom)),
            )
            .unwrap(),
        )
    };
    let data = vec![
        dictionary(
            vec![Some(0), Some(0), Some(1), Some(0), None],
            vec![
                Some("e\u{301} and Brighton Marina"),
                None,
                Some("unreferenced long value"),
            ],
        ),
        dictionary(
            vec![Some(0), Some(1), Some(2), Some(1), Some(0)],
            vec![
                Some("NFC"),
                Some("invalid"),
                Some("NFC"),
                Some("unused form"),
            ],
        ),
    ];
    let fields = columns
        .iter()
        .zip(&data)
        .map(|(column, array)| {
            column
                .value_type
                .try_to_field(&column.name)
                .unwrap()
                .with_data_type(array.data_type().clone())
        })
        .collect::<Vec<_>>();
    let input = RecordBatch::try_new(Arc::new(Schema::new(fields)), data).unwrap();
    let (program, result) = text_program(r#""normalize"(s, form)"#, &columns).unwrap();
    assert_eq!(result.data_type(), &DataType::Utf8View);
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let mut evaluator = instance(&program, &allocator);
    let output = evaluate(&mut evaluator, &input, Selection::all(5), &HarnessControl).unwrap();
    let values = output
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("é and Brighton Marina"), None, None, None, None]
    );
    assert_eq!(
        output
            .errors()
            .iter()
            .map(|error| error.selected_ordinal())
            .collect::<Vec<_>>(),
        [1, 3]
    );

    let sparse = Selection::try_sparse(5, &[0, 3, 4]).unwrap();
    let one_error = evaluate(&mut evaluator, &input, sparse, &HarnessControl).unwrap();
    assert_eq!(one_error.errors().len(), 1);
    assert_eq!(one_error.errors()[0].selected_ordinal(), 1);

    let (guarded, _) = text_program(r#"TRY("normalize"(s, form))"#, &columns).unwrap();
    let mut guarded = instance(&guarded, &allocator);
    let caught = evaluate(&mut guarded, &input, Selection::all(5), &HarnessControl).unwrap();
    assert!(caught.errors().is_empty());
    assert_eq!(
        caught
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some("é and Brighton Marina"), None, None, None, None]
    );

    let refusal = Arc::new(CountingAllocator::new(0));
    let mut refused = instance(&program, &refusal);
    assert!(matches!(
        evaluate(&mut refused, &input, Selection::all(5), &HarnessControl),
        Err(ExprEvaluationFailure::Kernel(
            KernelFailure::ResourceExhausted
        ))
    ));
    assert_eq!(refusal.outstanding(), 0);

    drop((caught, one_error, output, guarded, evaluator));
    assert_eq!(allocator.outstanding(), 0);
}

#[test]
fn cast_view_dictionary_preserves_original_row_errors_and_try_nulls() {
    use arrow::array::{DictionaryArray, Int32Array, types::Int32Type};

    let col = TextColumn {
        name: "s".into(),
        value: ValueId::new(0),
        value_type: FunctionValueType::new(DataType::Utf8View, true),
    };
    let data: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(2), Some(0), Some(1), None]),
            Arc::new(StringArray::from(vec![
                Some("invalid selected integer"),
                None,
                Some("184"),
                Some("invalid unreferenced integer"),
            ])),
        )
        .unwrap(),
    );
    let field = col
        .value_type
        .try_to_field(&col.name)
        .unwrap()
        .with_data_type(data.data_type().clone());
    let input = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![data]).unwrap();
    let selection = Selection::all(5);
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, expected_errors) in [
        ("CAST(s AS BIGINT)", &[0, 2][..]),
        ("TRY_CAST(s AS BIGINT)", &[][..]),
    ] {
        let (program, _) = text_program(sql, std::slice::from_ref(&col)).unwrap();
        let mut evaluator = instance(&program, &allocation);
        let output = evaluate(&mut evaluator, &input, selection, &HarnessControl).unwrap();
        assert_eq!(
            output
                .errors()
                .iter()
                .map(|error| error.selected_ordinal())
                .collect::<Vec<_>>(),
            expected_errors
        );
        assert_eq!(
            output
                .values()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [None, Some(184), None, None, None],
        );
    }
    assert_eq!(allocation.outstanding(), 0);
}

#[test]
fn strpos_third_argument_reports_the_selected_ordinal_and_try_catches_only_that_row() {
    let columns = [
        varchar("haystack", 11, 3),
        varchar("needle", 12, 1),
        TextColumn {
            name: "occurrence".into(),
            value: ValueId::new(13),
            value_type: FunctionValueType::new(DataType::Int64, true),
        },
    ];
    let input = batch(
        &columns,
        vec![
            Arc::new(StringArray::from(vec!["abc"; 8])),
            Arc::new(StringArray::from(vec!["b"; 8])),
            Arc::new(Int64Array::from(vec![
                Some(0),
                Some(1),
                None,
                None,
                Some(0),
                Some(0),
                None,
                None,
            ])),
        ],
    );
    let selection = Selection::try_sparse(8, &[1, 4, 7]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, expected, errors) in [
        ("strpos(haystack,needle)", [Some(2); 3], 0usize),
        (
            "strpos(haystack,needle,occurrence)",
            [Some(2), None, None],
            1,
        ),
        (
            "try(strpos(haystack,needle,occurrence))",
            [Some(2), None, None],
            0,
        ),
    ] {
        let arity = if sql == "strpos(haystack,needle)" {
            2
        } else {
            3
        };
        let (program, _) = text_program(sql, &columns[..arity]).unwrap();
        let selected = batch(&columns[..arity], input.columns()[..arity].to_vec());
        let mut instance = instance(&program, &allocation);
        let output = evaluate(&mut instance, &selected, selection, &HarnessControl).unwrap();
        assert_eq!(
            output
                .values()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            expected,
            "{sql}"
        );
        assert_eq!(output.errors().len(), errors);
        if let [error] = output.errors() {
            assert_eq!(error.selected_ordinal(), 1);
            assert_eq!(
                error.reason(),
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
            );
        }
    }
    assert_eq!(allocation.outstanding(), 0);
}

#[test]
fn guarded_binary_arguments_preserve_errors_on_repeated_dictionary_rows() {
    use arrow::array::{DictionaryArray, Int32Array, types::Int32Type};
    let columns = [TextColumn {
        name: "d".into(),
        value: ValueId::new(0),
        value_type: FunctionValueType::new(DataType::Utf8View, true),
    }];
    let bottom = Arc::new(StringArray::from(vec!["ok", "bad", "unused"]));
    let data = Arc::new(
        DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1, 0, 1, 0]), bottom)
            .unwrap(),
    );
    let field = columns[0]
        .value_type
        .try_to_field("d")
        .unwrap()
        .with_data_type(data.data_type().clone());
    let input = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![data]).unwrap();
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, len) in [
        ("hmac_md5(X'61',IF(d='bad',X'',X'6263'))", 16),
        ("hmac_sha1(X'61',IF(d='bad',X'',X'6263'))", 20),
        ("hmac_sha256(X'61',IF(d='bad',X'',X'6263'))", 32),
        ("hmac_sha512(X'61',IF(d='bad',X'',X'6263'))", 64),
        ("from_utf8(X'FF',IF(d='bad',BIGINT '-1',BIGINT '65'))", 1),
    ] {
        for masked in [false, true] {
            let expr = if masked {
                format!("length(TRY({sql}))")
            } else {
                format!("length({sql})")
            };
            let (program, _) = text_program(&expr, &columns).unwrap();
            let mut evaluator = instance(&program, &allocation);
            for rows in [
                &[0, 1, 2, 3, 4][..],
                &[2, 3, 4],
                &[0, 2, 4],
                &[0, 1, 2, 3, 4],
            ] {
                let selection = Selection::try_sparse(5, rows).unwrap();
                let output = evaluate(&mut evaluator, &input, selection, &HarnessControl).unwrap();
                let values = output
                    .values()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(
                    values.iter().collect::<Vec<_>>(),
                    rows.iter()
                        .map(|row| (row % 2 == 0).then_some(len))
                        .collect::<Vec<_>>(),
                    "{expr}"
                );
                let failed = rows
                    .iter()
                    .enumerate()
                    .filter_map(|(i, row)| (!masked && row % 2 == 1).then_some(i))
                    .collect::<Vec<_>>();
                assert_eq!(
                    output
                        .errors()
                        .iter()
                        .map(|e| e.selected_ordinal())
                        .collect::<Vec<_>>(),
                    failed,
                    "{expr}"
                );
                assert!(output.errors().iter().all(|e|e.reason()==DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)));
            }
        }
    }
    assert_eq!(allocation.outstanding(), 0);
}

#[test]
fn beta_after_dictionary_cast_matches_expanded_values_and_error_positions() {
    use crate::catalogue::{Conversion, Numeric};
    use arrow::array::{DictionaryArray, Float64Array, Int32Array, types::Int32Type};
    let col = TextColumn {
        name: "s".into(),
        value: ValueId::new(0),
        value_type: FunctionValueType::new(DataType::Utf8View, true),
    };
    let dict: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(2), Some(0), Some(1), None, Some(3)]),
            Arc::new(StringArray::from(vec![
                Some("0.5"),
                None,
                Some("1"),
                Some("0"),
            ])),
        )
        .unwrap(),
    );
    let expanded: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("0.5"),
        Some("1"),
        Some("0.5"),
        None,
        None,
        Some("0"),
    ]));
    let alloc = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, errors) in [
        ("beta_cdf(infinity(),1e0,CAST(s AS DOUBLE))", &[0, 2][..]),
        ("TRY(beta_cdf(infinity(),1e0,CAST(s AS DOUBLE)))", &[][..]),
    ] {
        let (program, _) = text_program_with(
            sql,
            std::slice::from_ref(&col),
            installed(&[&Numeric, &Conversion, &Value]),
        )
        .unwrap();
        let mut evaluator = instance(&program, &alloc);
        for values in [&dict, &expanded] {
            let field = col
                .value_type
                .try_to_field(&col.name)
                .unwrap()
                .with_data_type(values.data_type().clone());
            let input =
                RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![values.clone()])
                    .unwrap();
            let out = evaluate(&mut evaluator, &input, Selection::all(6), &HarnessControl).unwrap();
            assert_eq!(
                out.errors()
                    .iter()
                    .map(|e| e.selected_ordinal())
                    .collect::<Vec<_>>(),
                errors
            );
            assert_eq!(
                out.values()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                [None, Some(1.), None, None, None, Some(0.)]
            );
        }
    }
    assert_eq!(alloc.outstanding(), 0);
}

#[test]
fn soundex_keeps_its_width_and_try_catches_only_the_selected_bad_letter() {
    let columns = [varchar("s", 0, 12)];
    let input = batch(
        &columns,
        vec![Arc::new(StringArray::from(vec![
            Some("猫"),
            Some("Robert猫"),
            Some("猫"),
            None,
            Some("ß"),
        ]))],
    );
    let selection = Selection::try_sparse(5, &[1, 2, 3, 4]).unwrap();
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, errors) in [("soundex(s)", 1), ("TRY(soundex(s))", 0)] {
        let (program, ty) = text_program(sql, &columns).unwrap();
        assert_eq!(ty.value_type().kind(), &varchar_kind(4));
        let output = evaluate(
            &mut instance(&program, &host),
            &input,
            selection,
            &HarnessControl,
        )
        .unwrap();
        assert_eq!(
            view_strings(&output),
            [Some("R163".into()), None, None, Some("S000".into())]
        );
        assert_eq!(output.errors().len(), errors);
        if let [error] = output.errors() {
            assert_eq!(error.selected_ordinal(), 1);
            assert_eq!(
                error.reason(),
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
            );
        }
    }
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn try_does_not_hide_edit_distance_scratch_refusal() {
    let columns = [varchar("s", 0, 1000)];
    let value = "a".repeat(1000);
    let input = batch(
        &columns,
        vec![Arc::new(StringArray::from(vec!["b", &value]))],
    );
    let (program, _) = text_program("TRY(levenshtein_distance(s,s))", &columns).unwrap();
    let host = Arc::new(CountingAllocator::new(4096));
    let mut evaluator = instance(&program, &host);
    evaluate(
        &mut evaluator,
        &input,
        Selection::try_sparse(2, &[0]).unwrap(),
        &HarnessControl,
    )
    .unwrap();
    assert!(matches!(
        evaluate(
            &mut evaluator,
            &input,
            Selection::try_sparse(2, &[1]).unwrap(),
            &HarnessControl
        ),
        Err(ExprEvaluationFailure::Kernel(
            KernelFailure::ResourceExhausted
        ))
    ));
    drop(evaluator);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn ordered_regexp_predicate_and_split_preserve_sparse_error_ordinals() {
    use arrow::array::{BooleanArray, ListArray};
    let columns = [varchar("s", 11, 16), varchar("p", 12, 8)];
    let input = batch(
        &columns,
        vec![
            Arc::new(StringArray::from(vec![
                Some("before"),
                None,
                Some("skip"),
                Some("a,b,"),
                Some("bad"),
                Some("xy"),
                Some("tail"),
            ])),
            Arc::new(StringArray::from(vec![
                "[", "[", "[", ",{1,2}", "a{2,1}", "(?=z)", "[",
            ])),
        ],
    )
    .slice(1, 5);
    let allocation = Arc::new(CountingAllocator::new(usize::MAX));
    for (sql, errors) in [
        ("regexp_like(s,p)", 1),
        ("TRY(regexp_like(s,p))", 0),
        ("regexp_split(s,p)", 1),
        ("TRY(regexp_split(s,p))", 0),
    ] {
        let (program, _) = text_program(sql, &columns).unwrap();
        let result = evaluate(
            &mut instance(&program, &allocation),
            &input,
            Selection::try_sparse(5, &[0, 2, 3, 4]).unwrap(),
            &HarnessControl,
        )
        .unwrap();
        assert_eq!(result.errors().len(), errors);
        if errors != 0 {
            assert_eq!(result.errors()[0].selected_ordinal(), 2);
            assert_eq!(
                result.errors()[0].reason(),
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
            );
        }
        if let Some(values) = result.values().as_any().downcast_ref::<BooleanArray>() {
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                [None, Some(true), None, Some(false)]
            );
        } else {
            let values = result
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert!(values.is_null(0) && values.is_null(2));
            assert_eq!(values.value_offsets(), &[0, 0, 3, 3, 4]);
            let fields = values
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(
                fields.iter().collect::<Vec<_>>(),
                [Some("a"), Some("b"), Some(""), Some("xy")]
            );
        }
    }
}
