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

//! Public binding, specialization, source retention and selected ROW output.

use super::Control;
use crate::catalogue::builtin_engine_function_catalog;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float64Array, Int32Array, LargeBinaryArray,
    LargeListArray, ListArray, StringArray, StructArray, types::Int32Type,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::output_contract::{Stage, assert_values, assert_window};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CallProofScope, DecimalOverflowPolicy, ExpressionUseId, Number, NumberError, RelationCallId,
    RelationEffectContext, SemanticParameters, ValueKind, ValueLogicalType, WindowFrameExclusion,
};
use std::{ops::Range, sync::Arc};

fn prepare(name: &str, ty: FunctionValueType, distinct: bool) -> Arc<dyn PreparedWindowKernel> {
    let catalog = builtin_engine_function_catalog();
    let args = [FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Aggregate, request, &Control)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let result = ty.with_nullable(true).unwrap();
    assert_eq!(
        selected.result_type,
        FunctionResultType::Scalar(result.clone())
    );
    let exact = catalog
        .resolve_bound_trusted_at_overload(
            &bound.function_id,
            bound.kind,
            &selected.overload,
            request,
            &Control,
        )
        .unwrap();
    assert_eq!(exact.selected, *selected);
    let installed = catalog
        .pure_overload_declaration_observed(
            &bound.function_id,
            bound.kind,
            &selected.overload,
            &Control,
        )
        .unwrap();
    for (lifecycle, ok) in [
        (PureCallLifecycle::Aggregate, false),
        (
            PureCallLifecycle::AggregateWindow {
                distinct: false,
                ordered: false,
            },
            true,
        ),
        (
            PureCallLifecycle::AggregateWindow {
                distinct: true,
                ordered: false,
            },
            true,
        ),
        (
            PureCallLifecycle::AggregateWindow {
                distinct: false,
                ordered: true,
            },
            false,
        ),
    ] {
        assert_eq!(
            installed
                .admit_selected_lifecycle_observed(&selected, 1, lifecycle, &Control)
                .is_ok(),
            ok,
            "{lifecycle:?}"
        );
    }
    let context = RelationEffectContext::call(RelationCallId::new(1));
    let uses = [Some(ExpressionUseId::new(1))];
    let input = CallEffectInput {
        function_id: &bound.function_id,
        kind: FunctionKind::Aggregate,
        selected: &selected,
        request,
        argument_uses: CallArgumentUses::SelectedChannels(&uses),
        context: context.into(),
        parameters: &SemanticParameters::try_new([]).unwrap(),
        environment: &[],
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        proof_scope: CallProofScope::Relation(context.identity),
    };
    let arguments = ScopedRelationalEffects::pure_value(context);
    let options = AggregatePreparationOptions {
        state_interpretation: None,
        phase: AggregateKernelPhase::Single,
        distinct: false,
        order_keys: Arc::from([]),
        state_input_type: None,
    };
    let plain = PureCallPreparation::Aggregate {
        arguments,
        options: options.clone(),
    };
    assert!(
        catalog
            .prepare_fresh_selected(input, selected.clone(), plain, &Control)
            .is_err()
    );
    let preparation = PureCallPreparation::AggregateWindow {
        arguments,
        options: AggregateWindowPreparationOptions {
            aggregate: AggregatePreparationOptions {
                distinct,
                ..options
            },
            window: WindowCallOptions::try_new(None, false, &Control).unwrap(),
        },
    };
    let fresh = catalog
        .prepare_fresh_selected(input, selected.clone(), preparation.clone(), &Control)
        .unwrap();
    let frozen = catalog
        .prepare_frozen_selected(
            input,
            selected.clone(),
            fresh.call_contract().effects(),
            preparation,
            &Control,
        )
        .unwrap();
    assert_eq!(fresh.implementation(), frozen.implementation());
    let PreparedPureKernel::Window(kernel) = frozen.into_prepared() else {
        panic!("expected a window")
    };
    assert_eq!(kernel.access(), WindowAccess::Frame);
    assert_eq!(kernel.contract().result_type(), &result);
    kernel
}

struct Batches(Vec<ArrayRef>);
impl WindowInputView for Batches {
    fn rows(&self) -> usize {
        self.0.len()
    }
    fn source(&self, position: usize) -> Result<WindowSourceRow, KernelFailure> {
        Ok(WindowSourceRow {
            batch: position,
            row: 0,
        })
    }
    fn segment(
        &self,
        channel: WindowArgument,
        position: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure> {
        assert_eq!(channel, WindowArgument::Logical(0));
        Ok(WindowSegment {
            rows: WindowRowRange {
                start: position,
                end: position + 1,
            },
            argument: EvaluatedArgument::Column(&self.0[position]),
            ordinal: 0,
            batch_row: 0,
        })
    }
}

fn check(name: &str, input: &ArrayRef, frames: &[(Range<usize>, Option<usize>)]) {
    let ty = FunctionValueType::from_legacy_declared_projection(
        input.data_type().clone(),
        input.null_count() != 0,
    );
    check_typed(name, input, ty, frames);
}

fn check_typed(
    name: &str,
    input: &ArrayRef,
    ty: FunctionValueType,
    frames: &[(Range<usize>, Option<usize>)],
) {
    for distinct in [false, true] {
        check_frames(prepare(name, ty.clone(), distinct), input, frames);
    }
}

fn check_frames(
    kernel: Arc<dyn PreparedWindowKernel>,
    input: &ArrayRef,
    frames: &[(Range<usize>, Option<usize>)],
) {
    let host = Arc::new(testkit::CountingAllocator::new(usize::MAX));
    let batches = Batches((0..input.len()).map(|i| input.slice(i, 1)).collect());
    let mut cursor = kernel
        .clone()
        .start_stream(
            WindowInvocationContext::partition(0, 0),
            WindowClass::Peer,
            host.clone(),
            &Control,
        )
        .unwrap();
    let mut raw = Vec::new();
    for (position, (frame, expected)) in frames.iter().enumerate() {
        let peer = WindowRowRange {
            start: position,
            end: position + 1,
        };
        let range = WindowRowRange {
            start: frame.start,
            end: frame.end,
        };
        raw.push(range);
        let current = WindowRow {
            position,
            peer,
            peer_ordinal: position,
            frame: WindowFrameRows::resolve(range, peer, position, WindowFrameExclusion::NoOthers),
        };
        let mut attempts = 0;
        let selected = loop {
            let mut budget = usize::from(attempts > 0);
            let mut take = |n: usize| {
                let grant = n.min(budget);
                budget -= grant;
                grant
            };
            match cursor
                .advance(&batches, current, &mut WindowWork::new(&mut take), &Control)
                .unwrap()
            {
                WindowProgress::Pending => {
                    attempts += 1;
                    assert!(attempts <= frame.len());
                }
                WindowProgress::Complete(WindowRowResult::Null) => break None,
                WindowProgress::Complete(WindowRowResult::Source {
                    channel: WindowArgument::Logical(0),
                    position,
                }) => {
                    // The declared value is read here, not through the
                    // counted view.
                    assert_values(
                        Stage::Window,
                        kernel.contract().call().function_id(),
                        &input.slice(position, 1),
                        kernel.contract().result_type(),
                    );
                    break Some(position);
                }
                _ => panic!("expected the original row or NULL"),
            }
        };
        assert_eq!(selected, *expected);
        assert_eq!(
            cursor.history(WindowArgument::Logical(0)).selected,
            selected
        );
    }
    drop(cursor);
    assert_eq!(host.outstanding(), 0);
    assert_eq!(frames.len(), input.len());
    let arguments = [EvaluatedArgument::Column(input)];
    let full = FullPartitionWindowInput::try_new(
        kernel.contract(),
        input.len(),
        &arguments,
        &[],
        &Control,
    )
    .unwrap();
    let peers = [WindowRowRange {
        start: 0,
        end: input.len(),
    }];
    let partition = WindowPartitionInput::try_new(full, &peers, &raw, &Control).unwrap();
    let mut part = kernel.clone().begin_partition(partition, &Control).unwrap();
    let output = part
        .evaluate(Selection::all(input.len()), input.len(), &Control)
        .inspect(|out| assert_window(kernel.contract(), out))
        .unwrap();
    assert_eq!(output.values().data_type(), input.data_type());
    for (row, (_, expected)) in frames.iter().enumerate() {
        match *expected {
            Some(source) => assert_eq!(
                output.values().slice(row, 1).to_data(),
                input.slice(source, 1).to_data()
            ),
            None => assert!(output.values().is_null(row)),
        }
    }
    part.finish(&Control).unwrap();
}

fn record(fields: Vec<(&str, ArrayRef, bool)>, valid: Option<Vec<bool>>) -> ArrayRef {
    let schema: Vec<_> = fields
        .iter()
        .map(|(name, array, nullable)| {
            Arc::new(Field::new(*name, array.data_type().clone(), *nullable))
        })
        .collect();
    let values = fields.into_iter().map(|(_, array, _)| array).collect();
    Arc::new(StructArray::new(
        schema.into(),
        values,
        valid.map(NullBuffer::from),
    ))
}

#[test]
fn leading_fields_decide_the_whole_row_across_segments_and_rebuilds() {
    let rows = record(
        vec![
            ("key", Arc::new(Int32Array::from(vec![1, 2, 2, 99])), false),
            (
                "name",
                Arc::new(StringArray::from(vec!["z", "a", "b", "hidden"])),
                true,
            ),
        ],
        Some(vec![true, true, true, false]),
    );
    check(
        "max",
        &rows,
        &[
            (0..2, Some(1)),
            (0..3, Some(2)),
            (1..4, Some(2)),
            (3..4, None),
        ],
    );
    check(
        "min",
        &rows,
        &[
            (0..2, Some(0)),
            (0..2, Some(0)),
            (1..4, Some(1)),
            (4..4, None),
        ],
    );
}

#[test]
fn unordered_fields_lose_in_both_directions_and_equal_fields_continue() {
    let rows = record(
        vec![
            (
                "value",
                Arc::new(Float64Array::from(vec![
                    Some(f64::from_bits(0x7ff8_0000_0000_0011)),
                    Some(f64::from_bits(0x7ff8_0000_0000_0022)),
                    None,
                    None,
                    Some(-0.0),
                    Some(0.0),
                ])),
                true,
            ),
            (
                "key",
                Arc::new(Int32Array::from(vec![2, 1, 4, 5, 0, 0])),
                false,
            ),
        ],
        None,
    );
    for (name, nan, null) in [("min", 1, 2), ("max", 0, 3)] {
        check(
            name,
            &rows,
            &[
                (0..2, Some(nan)),
                (2..4, Some(null)),
                (0..6, Some(4)),
                (2..6, Some(4)),
                (4..6, Some(4)),
                (6..6, None),
            ],
        );
    }
}

#[test]
fn arrays_inside_a_nested_row_compare_elements_before_lengths() {
    let unequal = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(4)]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![Some(1)]),
    ]);
    let nested = record(vec![("items", Arc::new(unequal), false)], None);
    let rows = record(vec![("details", nested, true)], None);
    for (name, expected) in [("min", [1, 2, 2]), ("max", [0, 0, 1])] {
        check(
            name,
            &rows,
            &[
                (0..2, Some(expected[0])),
                (0..3, Some(expected[1])),
                (1..3, Some(expected[2])),
            ],
        );
    }
    let arrays = [
        Some(vec![Some(1), None]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![Some(1), Some(3)]),
    ];
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        arrays.clone(),
    ));
    let large: ArrayRef = Arc::new(LargeListArray::from_iter_primitive::<Int32Type, _, _>(
        arrays,
    ));
    let fixed: ArrayRef = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        2,
        Arc::new(Int32Array::from(vec![
            Some(1),
            None,
            Some(1),
            Some(2),
            Some(1),
            Some(3),
        ])),
        None,
    ));
    for array in [list, large, fixed] {
        let nested = record(vec![("items", array, false)], None);
        let rows = record(vec![("details", nested, true)], None);
        for (name, winner) in [("min", 1), ("max", 2)] {
            check(
                name,
                &rows,
                &[(0..3, Some(winner)), (0..3, Some(winner)), (0..1, Some(0))],
            );
        }
    }
}

#[test]
fn number_keeps_its_declared_domain_without_widening_scalar_extrema() {
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Number,
    )
    .unwrap();
    let field = Arc::new(ty.try_to_field("amount").unwrap());
    let numbers = ["NaN", "10", "2"]
        .map(|text| Number::parse_observed::<NumberError>(text, || Ok(())).unwrap());
    let values = Arc::new(LargeBinaryArray::from_iter_values(
        numbers.iter().map(Number::as_bytes),
    ));
    let source = FunctionValueType::from_legacy_declared_projection(
        DataType::Struct(vec![field].into()),
        false,
    );
    let DataType::Struct(layout) = source.data_type() else {
        panic!("expected a ROW")
    };
    let rows: ArrayRef = Arc::new(StructArray::new(layout.clone(), vec![values], None));
    assert!(matches!(
        source.value_type().child_type_at(0).unwrap().kind(),
        ValueKind::Nominal(ValueLogicalType::Number)
    ));
    assert!(
        !ExtremaOrder::supports::<KernelFailure>(
            source.value_type(),
            source.data_type(),
            || Ok(())
        )
        .unwrap()
    );
    for (name, winner) in [("min", 2), ("max", 1)] {
        check_typed(
            name,
            &rows,
            source.clone(),
            &[
                (0..3, Some(winner)),
                (0..3, Some(winner)),
                (0..3, Some(winner)),
            ],
        );
    }
}

#[test]
fn nested_map_is_rejected_by_the_selected_window_lifecycle() {
    let fields = vec![
        Field::new("key", DataType::Int32, false),
        Field::new("value", DataType::Int32, true),
    ];
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(fields.into()),
            false,
        )),
        false,
    );
    let nested = DataType::List(Arc::new(Field::new("item", map, true)));
    let ty = FunctionValueType::from_legacy_declared_projection(
        DataType::Struct(vec![Field::new("child", nested, true)].into()),
        true,
    );
    let catalog = builtin_engine_function_catalog();
    let args = [FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    for name in ["min", "max"] {
        let bound = catalog
            .resolve_bound_user(name, FunctionKind::Aggregate, request, &Control)
            .unwrap();
        let installed = catalog
            .pure_overload_declaration_observed(
                &bound.function_id,
                bound.kind,
                &bound.selected.overload,
                &Control,
            )
            .unwrap();
        for distinct in [false, true] {
            assert!(matches!(
                installed.admit_selected_lifecycle_observed(
                    &bound.selected,
                    1,
                    PureCallLifecycle::AggregateWindow {
                        distinct,
                        ordered: false
                    },
                    &Control
                ),
                Err(FunctionBindingError::UnavailableImplementation(_))
            ));
        }
    }
}
