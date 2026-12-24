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
use crate::compiler::lambda::LambdaReuseScope;
use crate::test_catalogue::{Collection, Numeric, Text, Value as ValueBundle, installed};
use crate::testkit::{
    CountingAllocator, HarnessControl, PassThroughCallHost, constant_policy,
    expression_text::{TextColumn, TextContext, type_expression_text},
};
use arrow::{
    array::{Array, ListArray},
    datatypes::{Int32Type, Schema},
    record_batch::RecordBatch,
};
use novarocks_expression_types::ValueId;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, FunctionValueType, SemanticParameters,
};
use std::cell::RefCell;

pub(super) enum Event {
    Collection {
        ordinal: usize,
        rows: Vec<usize>,
    },
    Body {
        ordinal: usize,
        parents: Vec<usize>,
    },
    ScalarLeaf {
        rows: usize,
        broadcast: Vec<usize>,
    },
    Gather {
        is_collection: bool,
        new_stock: usize,
    },
    Reuse {
        scope: LambdaReuseScope,
        use_id: ExpressionUseId,
        rows: Vec<usize>,
    },
}

thread_local! {
    static EVENTS: RefCell<Option<Vec<Event>>> = const { RefCell::new(None) };
}

pub(super) fn record(event: impl FnOnce() -> Event) {
    EVENTS.with_borrow_mut(|events| {
        if let Some(events) = events {
            events.push(event());
        }
    });
}

fn observe<T>(run: impl FnOnce() -> T) -> (T, Vec<Event>) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            EVENTS.with_borrow_mut(|events| *events = None);
        }
    }
    EVENTS.with_borrow_mut(|events| assert!(events.replace(Vec::new()).is_none()));
    let _reset = Reset;
    (
        run(),
        EVENTS.with_borrow_mut(|events| events.take().unwrap()),
    )
}

fn program(text: &str, columns: &[(&str, ArrayRef, bool)]) -> (Arc<CompiledExprSet>, RecordBatch) {
    let typed_columns = columns
        .iter()
        .enumerate()
        .map(|(i, (name, array, nullable))| TextColumn {
            name: name.to_string(),
            value: ValueId::new(i as u32),
            value_type: FunctionValueType::new(array.data_type().clone(), *nullable),
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(
            typed_columns
                .iter()
                .map(|column| column.value_type.try_to_field(&column.name).unwrap())
                .collect::<Vec<_>>(),
        )),
        columns
            .iter()
            .map(|(_, value, _)| Arc::clone(value))
            .collect(),
    )
    .unwrap();
    let functions = installed(&[
        &Numeric,
        &Collection,
        &ValueBundle,
        &novarocks_conversion_functions::ConversionFunctions,
    ]);
    let parameters = SemanticParameters::default();
    let typed = type_expression_text(
        text,
        &typed_columns,
        &TextContext {
            functions: &functions,
            constant_policy: constant_policy(),
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            parameters: &parameters,
        },
        &HarnessControl,
    )
    .unwrap();
    let layout = typed.layout().unwrap();
    assert_eq!(
        layout.schema(),
        &batch.schema(),
        "fixture demands every original column"
    );
    let mut work =
        CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
    let compiled = crate::compile_expr_set_pure(
        typed.unit(),
        typed.environment(),
        crate::ScopeLayouts {
            ports: std::slice::from_ref(layout),
            all_ports: None,
        },
        constant_policy(),
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    (compiled, batch)
}

fn lists(values: impl IntoIterator<Item = Option<Vec<Option<i32>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(values))
}

#[test]
fn fallible_body_borrows_wide_guarded_captures_at_each_required_element() {
    let alternating = |a, b| {
        (0..20000)
            .map(|i| Some(if i % 2 == 0 { a } else { b }))
            .collect()
    };
    let wide = |key| {
        std::iter::once(Some(key))
            .chain(std::iter::repeat_n(Some(-1), 19999))
            .collect()
    };
    let inputs = [
        (
            "a",
            lists([Some(alternating(1, 2)), Some(alternating(2, 1))]),
            false,
        ),
        ("b", lists([Some(wide(1)), None]), true),
        ("c", lists([None, Some(wide(2))]), true),
        ("d", lists([Some(wide(2)), Some(wide(1))]), false),
    ];
    let (compiled, batch) = program(
        "filter(a, x -> contains(COALESCE(IF(x = 1, b, c), d), x))",
        &inputs,
    );
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let host: Arc<dyn novarocks_functions::AggregateStateAllocator> = allocator.clone();
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(host),
    )
    .unwrap();
    let selection = Selection::all(2);
    let (output, events) = observe(|| {
        evaluator
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                novarocks_functions::ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut PassThroughCallHost,
            )
            .unwrap()
    });
    assert!(output.errors().is_empty());
    let actual = output
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let original = inputs[0].1.as_any().downcast_ref::<ListArray>().unwrap();
    for row in 0..2 {
        assert_eq!(actual.value(row).to_data(), original.value(row).to_data());
    }
    let mut body_rows = 0;
    let mut batches = 0;
    let mut leaf_rows = 0;
    let mut capture_copy = 0;
    for event in events {
        match event {
            Event::Body { parents, .. } => {
                body_rows += parents.len();
                batches += 1;
                assert_eq!(parents, [0, 1]);
            }
            Event::ScalarLeaf { rows, broadcast } => {
                assert_eq!(broadcast, [0]);
                leaf_rows += rows;
            }
            Event::Gather {
                is_collection: true,
                new_stock,
            } => capture_copy += new_stock,
            _ => {}
        }
    }
    assert_eq!(body_rows, 40000);
    assert_eq!(batches, 20000);
    assert!(leaf_rows > 0 && leaf_rows <= body_rows);
    assert!(
        capture_copy <= (4 * 20000 * size_of::<i32>()),
        "capture copy was {capture_copy}"
    );
    let alias = actual.value(0);
    drop(output);
    drop(evaluator);
    assert!(allocator.outstanding() > 0);
    drop(alias);
    assert_eq!(allocator.outstanding(), 0);
}

#[test]
fn scalar_call_protocol_borrows_repeated_variable_width_capture() {
    use arrow::array::{ListBuilder, StringBuilder};

    let needles = 64;
    let payload = "a".repeat(32 * 1024);
    let mut left = ListBuilder::new(StringBuilder::new());
    for ordinal in 0..needles {
        left.values().append_value(format!(
            "a distinct needle wider than the grouping metadata threshold {ordinal}"
        ));
    }
    left.append(true);
    let mut right = ListBuilder::new(StringBuilder::new());
    right.values().append_value(&payload);
    right.append(true);
    let inputs = [
        ("a", Arc::new(left.finish()) as ArrayRef, false),
        ("b", Arc::new(right.finish()) as ArrayRef, false),
    ];
    let (compiled, batch) = program("filter(a, x -> contains(b, x))", &inputs);
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(allocator.clone()),
    )
    .unwrap();
    let selection = Selection::all(1);
    let (output, events) = observe(|| {
        evaluator
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                novarocks_functions::ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut PassThroughCallHost,
            )
            .unwrap()
    });
    assert!(output.errors().is_empty());
    let values = output
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(!values.is_null(0));
    assert_eq!(values.value_length(0), 0);

    let mut body_rows = 0;
    let mut capture_copy = 0;
    for event in events {
        match event {
            Event::Body { parents, .. } => {
                assert_eq!(parents, [0]);
                body_rows += parents.len();
            }
            Event::Gather {
                is_collection: true,
                new_stock,
            } => capture_copy += new_stock,
            _ => {}
        }
    }
    assert_eq!(body_rows, needles);
    assert!(
        capture_copy <= payload.len(),
        "capture copy was {capture_copy} bytes"
    );
    drop(output);
    drop(evaluator);
    assert_eq!(allocator.outstanding(), 0);
}

#[test]
fn array_invocation_frames_reuse_actual_ancestor_rows_across_intermediate_calls() {
    let inputs = [
        (
            "a",
            lists([Some(vec![Some(1), Some(2), Some(3)]), Some(vec![])]),
            false,
        ),
        (
            "bias",
            Arc::new(arrow::array::Int32Array::from(vec![5, 10])),
            false,
        ),
    ];
    let (compiled, batch) = program(
        "transform(a, x -> transform(a, y -> transform(a, z -> bitwise_xor(bitwise_xor(z, bitwise_and(x, bias)), bitwise_and(bias, BIGINT '7')))))",
        &inputs,
    );
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(allocator.clone()),
    )
    .unwrap();
    let selection = Selection::all(2);
    let (output, events) = observe(|| {
        evaluator
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                novarocks_functions::ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut PassThroughCallHost,
            )
            .unwrap()
    });
    assert!(output.errors().is_empty());
    let actual = output
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(actual.value_length(0), 3);
    assert_eq!(actual.value_length(1), 0);
    let mut top = BTreeMap::new();
    let mut ancestor = BTreeMap::new();
    for event in events {
        if let Event::Reuse {
            scope,
            use_id,
            rows,
        } = event
        {
            let target = match scope {
                LambdaReuseScope::TopLevel => &mut top,
                LambdaReuseScope::Ancestor(_) => &mut ancestor,
            };
            target.entry(use_id).or_insert_with(Vec::new).extend(rows);
        }
    }
    assert!(top.values().any(|rows| rows == &[0]));
    assert!(
        ancestor.values().any(|rows| rows == &[0, 1, 2]),
        "actual ancestor source positions: {ancestor:?}"
    );
    for rows in top.values().chain(ancestor.values()) {
        let unique = rows.iter().collect::<BTreeSet<_>>();
        assert_eq!(
            unique.len(),
            rows.len(),
            "computed the same logical use more than once: {rows:?}"
        );
    }
    drop(output);
    drop(evaluator);
    assert_eq!(allocator.outstanding(), 0);

    // Neither body reads a parameter. The outer one is evaluated once for its
    // parent row, and the inner one inside that nested evaluation.
    let (compiled, batch) = program(
        "any_match(a, x -> any_match(a, y -> bias > INTEGER '7'))",
        &inputs,
    );
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(allocator.clone()),
    )
    .unwrap();
    let (output, events) = observe(|| {
        evaluator
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                novarocks_functions::ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut PassThroughCallHost,
            )
            .unwrap()
    });
    assert_eq!(
        output.values().as_ref(),
        &arrow::array::BooleanArray::from(vec![false, false])
    );
    let reused = events
        .into_iter()
        .filter_map(|event| match event {
            Event::Reuse {
                scope: LambdaReuseScope::TopLevel,
                use_id,
                rows,
            } => Some((use_id, rows)),
            _ => None,
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(reused.into_values().collect::<Vec<_>>(), [[0], [0]]);
}

#[test]
fn scalar_call_protocol_keeps_required_match_refusal_after_an_independent_parent_stops() {
    struct RefuseRequiredBody(bool);
    impl ScalarCallHost for RefuseRequiredBody {
        type Refusal = &'static str;

        fn begin_call(&mut self) {}

        fn run_admitted(
            &mut self,
            phase: ScalarCallPhase,
            _: ScalarCallRequestFacts,
            run: &mut dyn FnMut() -> Result<(), ScalarCallFailure<Self::Refusal>>,
        ) -> Result<(), ScalarCallFailure<Self::Refusal>> {
            let after_first_batch = EVENTS.with_borrow(|slot| {
                slot.as_ref().is_some_and(|events| {
                    events
                        .iter()
                        .filter(|event| matches!(event, Event::Body { .. }))
                        .count()
                        == 2
                })
            });
            if self.0 && phase == ScalarCallPhase::Body && after_first_batch {
                return Err(ScalarCallFailure::Host("required body allocation refused"));
            }
            run()
        }

        fn callback_request_facts(
            &mut self,
            _: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        ) -> Result<ScalarCallRequestFacts, ScalarCallFailure<Self::Refusal>> {
            Ok(ScalarCallRequestFacts::default())
        }
    }

    let inputs = [(
        "a",
        lists([
            Some(vec![Some(2), Some(1), Some(0)]),
            Some(vec![Some(1), Some(0), Some(0)]),
        ]),
        false,
    )];
    let (compiled, batch) = program(
        "TRY(any_match(a, x -> bitwise_and(CAST(x AS BIGINT), BIGINT '1') > BIGINT '0'))",
        &inputs,
    );
    for refuse in [false, true] {
        let allocator = Arc::new(CountingAllocator::new(usize::MAX));
        let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
            Arc::clone(&compiled),
            RootOrdinal::new(0),
            &HarnessControl,
            Some(allocator.clone()),
        )
        .unwrap();
        let selection = Selection::all(2);
        let (result, events) = observe(|| {
            evaluator.evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                novarocks_functions::ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut RefuseRequiredBody(refuse),
            )
        });
        match (refuse, result) {
            (true, Err(ExprEvaluationFailure::Host("required body allocation refused"))) => {}
            (false, Ok(result)) => {
                let array = result
                    .values()
                    .as_any()
                    .downcast_ref::<arrow::array::BooleanArray>()
                    .unwrap();
                assert_eq!(array.iter().collect::<Vec<_>>(), [Some(true), Some(true)]);
            }
            (_, other) => panic!("incorrect required body refusal or MATCH result: {other:?}"),
        }
        let parent_batches = events
            .into_iter()
            .filter_map(|event| match event {
                Event::Body { parents, .. } => Some(parents),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(parent_batches, [vec![0, 1], vec![0]]);
        drop(evaluator);
        assert_eq!(allocator.outstanding(), 0);
    }
}

#[test]
fn array_invocation_frames_leave_inherited_row_errors_out_of_body_demand() {
    let inputs = [
        (
            "a",
            lists([Some(vec![Some(1)]), Some(vec![Some(2)])]),
            false,
        ),
        (
            "d",
            Arc::new(arrow::array::Int32Array::from(vec![1, 0])),
            false,
        ),
    ];
    let (compiled, batch) = program("TRY(transform(IF(1 / d > 0, a, a), x -> x + 1))", &inputs);
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(allocator.clone()),
    )
    .unwrap();
    let selection = Selection::all(2);
    let (result, events) = observe(|| {
        evaluator
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                novarocks_functions::ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut PassThroughCallHost,
            )
            .unwrap()
    });
    assert!(result.errors().is_empty());
    let array = result
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(array.value_length(0), 1);
    assert!(array.is_null(1));
    let positions = events
        .into_iter()
        .filter_map(|event| match event {
            Event::Body { parents, .. } => Some(parents),
            _ => None,
        })
        .flatten()
        .collect::<Vec<_>>();
    assert_eq!(positions, [0]);
    drop(result);
    drop(evaluator);
    assert_eq!(allocator.outstanding(), 0);
}

#[test]
fn numeric_rows_replay_equal_addresses_and_broadcast_only_wide_mapped_values() {
    use arrow::array::{Decimal128Array, Int64Array, StringArray, StringViewArray};

    use novarocks_failure_types::kernel_reason::NUMERIC_OUT_OF_RANGE;
    use novarocks_functions::{
        DataFailureReason, FunctionArgument, PreparedPureKernel, ScalarInvocationActivation,
        testkit::{CallBinding, CallCase, CompileRecorder},
    };
    use scalar_invocation::{LeafCallObservation, PreparedCall, observe_calls};

    let catalog = installed(&[&Numeric]);
    let wide = format!("{}1536B", "0".repeat(512));
    let bad = "170141183460469231731687303715884105728B";
    let values = [wide.as_str(), bad, "0.9B"];
    let numbers = [1500_i64, -1, 0];
    let indices = [0, 1, 0, 1, 2];
    let selection = Selection::try_sparse(12, &[0, 2, 4, 8, 11]).unwrap();
    for name in ["parse_data_size", "parse_presto_data_size", "format_number"] {
        let formatting = name == "format_number";
        let ty = if formatting {
            DataType::Int64
        } else {
            DataType::Utf8
        };
        let arguments = [FunctionArgument::Value {
            value_type: FunctionValueType::new(ty.clone(), true),
            constant: None,
        }];
        let input = |source: &[usize]| -> ArrayRef {
            if formatting {
                Arc::new(Int64Array::from_iter_values(
                    source.iter().map(|&i| numbers[i]),
                ))
            } else {
                Arc::new(StringArray::from_iter_values(
                    source.iter().map(|&i| values[i]),
                ))
            }
        };
        let control = CompileRecorder::new(None);
        let case = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
        let bound = case.bind(&control).unwrap();
        let call = case.prepare_fresh(&bound, &control).unwrap();
        let PreparedPureKernel::Scalar(kernel) = call.prepared() else {
            panic!("expected the selected scalar ABI");
        };
        assert!(kernel.permits_selected_row_reuse());
        assert!(kernel.supports_scalar_broadcast(0));
        let allocator: Arc<dyn novarocks_functions::AggregateStateAllocator> =
            Arc::new(CountingAllocator::new(usize::MAX));
        let run = |mapped_input: bool, grouped: bool| {
            let child = if mapped_input {
                let mut mapped =
                    mapped::MappedValues::new(&ty, 1, indices.len(), Some(&allocator)).unwrap();
                let source = mapped.push_source(input(&[0, 1, 2])).unwrap();
                for index in indices {
                    mapped.push(Some((source, index))).unwrap();
                }
                Value::Mapped(mapped)
            } else {
                let column = input(&indices);
                Value::Selected(
                    SelectedValues::try_new(selection, &ty, column, Box::new([])).unwrap(),
                )
            };
            let mut host = PassThroughCallHost;
            let observed = ObservedControl {
                original: &crate::testkit::rng_fixture::RuntimeControl,
                refused: AtomicBool::new(false),
                operation_aborted: AtomicBool::new(false),
            };
            let mut work = Work {
                control: &observed,
                pending: 0,
                scalar_host: Some(&mut host),
            };
            let parent = |row: usize| Ok(usize::from(row == 11));
            let ((result, calls), events) = observe(|| {
                observe_calls(|| {
                    evaluate_scalar(
                        0,
                        PreparedCall::Kernel(kernel),
                        &[child],
                        selection,
                        ScalarInvocationActivation::Activated,
                        if grouped { Some(&parent) } else { None },
                        &mut BTreeMap::new(),
                        Some(&allocator),
                        &mut work,
                    )
                    .unwrap()
                })
            });
            let rows = calls
                .into_iter()
                .filter_map(|call| match call {
                    LeafCallObservation::Rows { actual, .. } => Some(actual),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let groups = events
                .into_iter()
                .filter_map(|event| match event {
                    Event::ScalarLeaf { rows, broadcast } => Some((rows, broadcast)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if formatting {
                let output = result
                    .values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                assert_eq!(
                    output.iter().collect::<Vec<_>>(),
                    [
                        Some("1.5K"),
                        Some("-1"),
                        Some("1.5K"),
                        Some("-1"),
                        Some("0")
                    ]
                );
                assert!(result.errors().is_empty());
            } else {
                let output = result
                    .values()
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .unwrap();
                assert_eq!(
                    output.iter().collect::<Vec<_>>(),
                    [Some(1536), None, Some(1536), None, Some(0)]
                );
                assert_eq!(result.errors().len(), 2);
                for (error, ordinal) in result.errors().iter().zip([1, 3]) {
                    assert_eq!(error.selected_ordinal(), ordinal);
                    assert_eq!(
                        error.reason(),
                        DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE)
                    );
                }
            }
            (
                rows,
                groups,
                result.values().to_data(),
                result.errors().to_vec(),
            )
        };
        let (all, none, expected, errors) = run(false, false);
        assert_eq!(all, [vec![0, 2, 4, 8, 11]]);
        assert!(none.is_empty());
        let (representatives, none, replayed, repeated_errors) = run(true, false);
        assert_eq!(representatives, [vec![0, 2, 11]]);
        assert!(none.is_empty());
        assert_eq!(replayed, expected);
        assert_eq!(repeated_errors, errors);
        let (actual, groups, broadcast, grouped_errors) = run(true, true);
        if formatting {
            // A fixed-width number is cheaper to copy than to group.
            assert_eq!(actual, all);
            assert!(groups.is_empty());
        } else {
            assert_eq!(actual, [vec![0, 4], vec![2, 8], vec![11]]);
            assert_eq!(groups, [(2, vec![0]), (2, vec![0]), (1, vec![0])]);
        }
        assert_eq!(broadcast, expected);
        assert_eq!(grouped_errors, errors);
    }
}

#[test]
fn split_selected_addresses_and_parent_groups_preserve_child_errors() {
    use arrow::array::{Int64Array, StringViewArray};
    use novarocks_functions::{
        FunctionArgument, PreparedPureKernel, ScalarInvocationActivation,
        testkit::{CallBinding, CallCase, CompileRecorder},
    };
    use scalar_invocation::{LeafCallObservation, PreparedCall, observe_calls};
    let catalog = installed(&[&Text]);
    let wide = format!("{},x", "a".repeat(128));
    let texts = [wide.as_str(), "bad", "a:b"];
    let separators = [",", "", ":"];
    let indices = [0, 1, 0, 1, 2];
    let selection = Selection::try_sparse(12, &[0, 2, 4, 8, 11]).unwrap();
    let allocator: Arc<dyn novarocks_functions::AggregateStateAllocator> =
        Arc::new(CountingAllocator::new(usize::MAX));
    for limited in [false, true] {
        let mut types = vec![DataType::Utf8View; 2];
        if limited {
            types.push(DataType::Int64);
        }
        let arguments = types
            .iter()
            .map(|t| FunctionArgument::Value {
                value_type: FunctionValueType::new(t.clone(), true),
                constant: None,
            })
            .collect::<Vec<_>>();
        let control = CompileRecorder::new(None);
        let case = CallCase::scalar("split", &catalog, CallBinding::User("split"), &arguments);
        let bound = case.bind(&control).unwrap();
        let call = case.prepare_fresh(&bound, &control).unwrap();
        let PreparedPureKernel::Scalar(kernel) = call.prepared() else {
            panic!()
        };
        assert!(kernel.permits_selected_row_reuse());
        for i in 0..types.len() {
            assert!(kernel.supports_scalar_broadcast(i));
        }
        let run = |mapped_input: bool, grouped: bool| {
            let mut children = Vec::new();
            for (i, ty) in types.iter().enumerate() {
                let input = |source: &[usize]| -> ArrayRef {
                    if i == 2 {
                        Arc::new(Int64Array::from(vec![2; source.len()]))
                    } else {
                        let values = if i == 0 { texts } else { separators };
                        Arc::new(StringViewArray::from_iter_values(
                            source.iter().map(|&j| values[j]),
                        ))
                    }
                };
                children.push(if mapped_input {
                    let mut mapped =
                        mapped::MappedValues::new(ty, 1, indices.len(), Some(&allocator)).unwrap();
                    let slot = mapped.push_source(input(&[0, 1, 2])).unwrap();
                    for index in indices {
                        mapped.push(Some((slot, index))).unwrap();
                    }
                    Value::Mapped(mapped)
                } else {
                    Value::Selected(
                        SelectedValues::try_new(selection, ty, input(&indices), Box::new([]))
                            .unwrap(),
                    )
                });
            }
            let mut host = PassThroughCallHost;

            let observed = ObservedControl {
                original: &crate::testkit::rng_fixture::RuntimeControl,
                refused: AtomicBool::new(false),
                operation_aborted: AtomicBool::new(false),
            };
            let mut work = Work {
                control: &observed,
                pending: 0,
                scalar_host: Some(&mut host),
            };
            let parent = |row: usize| Ok(usize::from(row == 11));
            let ((result, calls), events) = observe(|| {
                observe_calls(|| {
                    evaluate_scalar(
                        0,
                        PreparedCall::Kernel(kernel),
                        &children,
                        selection,
                        ScalarInvocationActivation::Activated,
                        if grouped { Some(&parent) } else { None },
                        &mut BTreeMap::new(),
                        Some(&allocator),
                        &mut work,
                    )
                    .unwrap()
                })
            });
            let rows = calls
                .into_iter()
                .filter_map(|call| match call {
                    LeafCallObservation::Rows { actual, .. } => Some(actual),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let groups = events
                .into_iter()
                .filter_map(|event| match event {
                    Event::ScalarLeaf { rows, broadcast } => Some((rows, broadcast)),
                    _ => None,
                })
                .collect::<Vec<_>>();

            let lists = result
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(lists.value_offsets(), [0, 2, 2, 4, 4, 6]);
            assert_eq!(
                result
                    .errors()
                    .iter()
                    .map(|error| error.selected_ordinal())
                    .collect::<Vec<_>>(),
                [1, 3]
            );
            (
                rows,
                groups,
                result.values().to_data(),
                result.errors().to_vec(),
            )
        };
        let (all, none, expected, errors) = run(false, false);
        assert_eq!(all, [vec![0, 2, 4, 8, 11]]);
        assert!(none.is_empty());
        for grouped in [false, true] {
            let (actual, groups, replayed, repeated) = run(true, grouped);
            assert_eq!(replayed, expected);
            assert_eq!(repeated, errors);
            if grouped {
                assert_eq!(actual, [vec![0, 4], vec![2, 8], vec![11]]);
                // Both mapped View columns repeat within a parent. The
                // fixed-width limit stays in the selected column.
                assert_eq!(groups, [(2, vec![0, 1]), (2, vec![0, 1]), (1, vec![0, 1])]);
            } else {
                assert_eq!(actual, [vec![0, 2, 11]]);
                assert!(groups.is_empty());
            }
        }
    }
}

#[test]
fn zip_with_visits_only_demanded_right_parents_and_keeps_original_error_ordinals() {
    let inputs = [
        (
            "a",
            lists([
                None,
                Some(vec![Some(1)]),
                None,
                Some(vec![]),
                Some(vec![Some(3)]),
            ]),
            true,
        ),
        (
            "d",
            Arc::new(arrow::array::Int32Array::from(vec![0, 1, 0, 0, 2])),
            false,
        ),
    ];
    // Row four has one array position, but two distinct map keys (3 and 1).
    for (text, expected_calls) in [
        ("zip_with(a,repeat(2 / d,1),(x,y)->x+y+d)", 1),
        (
            "map_zip_with(map(a,a),map(repeat(1,1),repeat(2/d,1)),(k,x,y)->x+y+d)",
            2,
        ),
    ] {
        let (compiled, batch) = program(text, &inputs);
        let allocator = Arc::new(CountingAllocator::new(usize::MAX));
        let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
            compiled,
            RootOrdinal::new(0),
            &HarnessControl,
            Some(allocator.clone()),
        )
        .unwrap();
        for selected in [&[0, 2][..], &[0, 2, 3, 4][..]] {
            let selection = Selection::try_sparse(5, selected).unwrap();
            let (result, events) = observe(|| {
                evaluator
                    .evaluate(
                        EvaluationInput::Batch {
                            batch: &batch,
                            source: None,
                        },
                        ScalarInvocationScope::new(selection, selection),
                        novarocks_functions::ScalarInvocationActivation::Activated,
                        &HarnessControl,
                        &mut PassThroughCallHost,
                    )
                    .unwrap()
            });
            let right = events
                .iter()
                .filter_map(|event| match event {
                    Event::Collection { ordinal: 1, rows } => Some(rows.as_slice()),
                    _ => None,
                })
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            let callbacks = events
                .iter()
                .map(|event| match event {
                    Event::Body { parents, .. } => parents.len(),
                    _ => 0,
                })
                .sum::<usize>();
            if selected.len() == 2 {
                assert!(right.is_empty() && result.errors().is_empty());
                assert_eq!(callbacks, 0);
            } else {
                assert_eq!(right, [3, 4]);
                assert_eq!(callbacks, expected_calls, "{text}");
                assert_eq!(result.errors().len(), 1);
                assert_eq!(result.errors()[0].selected_ordinal(), 2);
            }
        }
        drop(evaluator);
        assert_eq!(allocator.outstanding(), 0);
    }
}

#[test]
fn reduce_evaluates_nullable_seeds_only_on_demand_and_tracks_each_body() {
    let inputs: [(&str, ArrayRef, bool); 2] = [
        (
            "a",
            lists([None, Some(vec![]), Some(vec![Some(2)]), Some(vec![])]),
            true,
        ),
        (
            "d",
            Arc::new(arrow::array::Int32Array::from(vec![
                Some(0),
                Some(0),
                Some(1),
                None,
            ])),
            true,
        ),
    ];
    let (compiled, batch) = program("reduce(a,1/d,(s,x)->s+x,s->coalesce(s,7))", &inputs);
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(allocator.clone()),
    )
    .unwrap();
    for rows in [&[0, 1, 2, 3][..], &[0, 2, 3][..]] {
        let selection = Selection::try_sparse(4, rows).unwrap();
        let (output, events) = observe(|| {
            evaluator
                .evaluate(
                    EvaluationInput::Batch {
                        batch: &batch,
                        source: None,
                    },
                    ScalarInvocationScope::new(selection, selection),
                    novarocks_functions::ScalarInvocationActivation::Activated,
                    &HarnessControl,
                    &mut PassThroughCallHost,
                )
                .unwrap()
        });
        let visited = events
            .iter()
            .filter_map(|event| match event {
                Event::Collection { ordinal: 1, rows } => Some(rows.as_slice()),
                _ => None,
            })
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(visited, &rows[1..]);
        let requests = events
            .iter()
            .filter_map(|event| match event {
                Event::Body { ordinal, parents } => Some((*ordinal, parents.clone())),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(requests, [(2, vec![0]), (3, vec![0]), (3, vec![1])]);
        let expected = [None, None, Some(3), Some(7)];
        assert_eq!(
            output
                .values()
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            rows.iter().map(|&r| expected[r]).collect::<Vec<_>>()
        );
        assert_eq!(
            output
                .errors()
                .iter()
                .map(|e| e.selected_ordinal())
                .collect::<Vec<_>>(),
            if rows.len() == 4 { vec![1] } else { vec![] }
        );
    }
    drop(evaluator);
    assert_eq!(allocator.outstanding(), 0);
}

#[test]
fn reduce_keeps_distinct_compiled_roots_and_captures_for_equal_return_types() {
    use crate::compiler::lambda::LambdaCaptureSource;
    use arrow::array::Int32Array;
    let columns: [(&str, ArrayRef, bool); 3] = [
        ("a", lists([Some(vec![Some(1), Some(2)])]), false),
        ("k", Arc::new(Int32Array::from(vec![10])), false),
        ("b", Arc::new(Int32Array::from(vec![3])), false),
    ];
    let (compiled, batch) = program("reduce(a,0,(s,x)->s*k+x,s->s+b)", &columns);
    let call = compiled
        .effects()
        .keys()
        .copied()
        .find(|&id| compiled.higher_order_body(id, 2).is_some())
        .unwrap();
    let update = compiled.higher_order_body(call, 2).unwrap();
    let finish = compiled.higher_order_body(call, 3).unwrap();
    assert_ne!(update.lambda_definition, finish.lambda_definition);
    assert_ne!(update.body_use, finish.body_use);
    assert_ne!(
        update.contract.call().body_edge_use(2),
        finish.contract.call().body_edge_use(3)
    );
    for (body, source) in [(update, 1), (finish, 2)] {
        assert_eq!(body.captures.len(), 1);
        assert_eq!(
            body.captures[0].source,
            LambdaCaptureSource::Input(ValueId::new(source))
        );
    }
    let allocator = Arc::new(CountingAllocator::new(usize::MAX));
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        compiled,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(allocator.clone()),
    )
    .unwrap();
    let selection = Selection::all(1);
    let result = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &batch,
                source: None,
            },
            ScalarInvocationScope::new(selection, selection),
            novarocks_functions::ScalarInvocationActivation::Activated,
            &HarnessControl,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert!(result.errors().is_empty());
    assert_eq!(result.values().as_ref(), &Int32Array::from(vec![15]));
    drop(result);
    drop(evaluator);
    assert_eq!(allocator.outstanding(), 0);
}
