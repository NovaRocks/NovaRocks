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

use crate::catalogue::builtin_engine_function_catalog;
use arrow_schema::DataType;
use novarocks_functions::testkit::output_contract::assert_aggregate;
use novarocks_functions::{
    FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionValueType, PureCallLifecycle,
    ResolvedFunctionBinding,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn select(name: &str, types: &[DataType]) -> ResolvedFunctionBinding {
    let arguments = types
        .iter()
        .map(|data_type| FunctionArgument::Value {
            value_type: FunctionValueType::new(data_type.clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    builtin_engine_function_catalog()
        .resolve_bound_user(
            name,
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            &Control,
        )
        .unwrap()
}

#[test]
fn approximate_aggregates_distinct_installed_overloads_share_state_formats() {
    let catalog = builtin_engine_function_catalog();
    for (input, state, default, explicit) in [
        (
            DataType::Null,
            "unknown-v2",
            "(unknown)->i64",
            "(unknown,f64)->i64",
        ),
        (
            DataType::Boolean,
            "boolean-set-v2",
            "(bool)->i64",
            "(bool,f64)->i64",
        ),
        (
            DataType::Int64,
            "hll-xxhash64-parameterized-v2",
            "(any)->i64",
            "(any,f64)->i64",
        ),
    ] {
        let bound = select("approx_distinct", std::slice::from_ref(&input));
        assert_eq!(
            bound.selected.overload.as_str(),
            format!("builtin.aggregate/approx_distinct/{default}")
        );
        let installed = catalog
            .pure_overload_declaration_observed(
                &bound.function_id,
                bound.kind,
                &bound.selected.overload,
                &Control,
            )
            .unwrap();
        installed
            .admit_selected_lifecycle_observed(
                &bound.selected,
                1,
                PureCallLifecycle::Aggregate,
                &Control,
            )
            .unwrap();
        let state = format!("novarocks/approx_distinct/{state}");
        assert_eq!(
            bound.selected.aggregate.unwrap().state_format.as_str(),
            state
        );
        let epsilon = select("approx_distinct", &[input, DataType::Float64]);
        assert_eq!(
            epsilon.selected.overload.as_str(),
            format!("builtin.aggregate/approx_distinct/{explicit}")
        );
        catalog
            .pure_overload_declaration_observed(
                &epsilon.function_id,
                epsilon.kind,
                &epsilon.selected.overload,
                &Control,
            )
            .unwrap()
            .admit_selected_lifecycle_observed(
                &epsilon.selected,
                2,
                PureCallLifecycle::Aggregate,
                &Control,
            )
            .unwrap();
        assert_eq!(
            epsilon.selected.aggregate.unwrap().state_format.as_str(),
            state
        );
    }
}

use arrow_array::types::Float64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int64Array, ListArray, MapArray,
    StringArray, StringViewArray,
};
use arrow_schema::Field;
use novarocks_functions::{
    AggregateKernelPhase, AggregatePreparationOptions, AggregateStateColumn, CallArgumentUses,
    CallEffectInput, EvaluatedArgument, KernelEvaluationControl, KernelFailure, PreparedPureKernel,
    PureCallPreparation, ScopedRelationalEffects, SelectedAggregateUpdateInput, Selection,
    UnaccountedAggregateStateAllocator,
};
use novarocks_scalar_types::{
    CallProofScope, DecimalOverflowPolicy, ExpressionUseId, RelationCallId, RelationEffectContext,
    SemanticParameters,
};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("approximate aggregates never wait")
    }
}

pub(super) fn prepare_handle(
    name: &str,
    values: &[ArrayRef],
) -> novarocks_functions::PreparedAggregateHandle {
    let catalog = builtin_engine_function_catalog();
    let arguments = values
        .iter()
        .map(|value| FunctionArgument::Value {
            value_type: FunctionValueType::new(value.data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    };
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Aggregate, request, &Control)
        .unwrap();
    prepare_bound_handle(bound, request)
}

pub(super) fn prepare_bound_handle(
    bound: ResolvedFunctionBinding,
    request: FunctionBindingRequest<'_>,
) -> novarocks_functions::PreparedAggregateHandle {
    let catalog = builtin_engine_function_catalog();
    let selected = Arc::new(bound.selected);
    let context = RelationEffectContext::call(RelationCallId::new(17));
    let uses = (0..request.arguments.len())
        .map(|index| Some(ExpressionUseId::new(index as u32 + 1)))
        .collect::<Vec<_>>();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let prepared = catalog
        .prepare_fresh_selected(
            CallEffectInput {
                function_id: &bound.function_id,
                kind: FunctionKind::Aggregate,
                selected: &selected,
                request,
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                context: context.into(),
                parameters: &parameters,
                environment: &[],
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            selected.clone(),
            PureCallPreparation::Aggregate {
                arguments: ScopedRelationalEffects::pure_value(context),
                options: AggregatePreparationOptions {
                    state_interpretation: None,
                    phase: AggregateKernelPhase::Single,
                    distinct: false,
                    order_keys: Arc::from([]),
                    state_input_type: None,
                },
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Aggregate(handle) = prepared.prepared() else {
        panic!("selected aggregate");
    };
    handle.clone()
}

#[test]
fn aggregate_column_requests_exact_backing_only_at_block_boundaries() {
    let handle = prepare_handle("approx_distinct", &[Arc::new(Int64Array::from(vec![1]))]);
    let layout = handle.state_layout();
    let mut states = AggregateStateColumn::try_new(
        handle,
        Arc::new(UnaccountedAggregateStateAllocator),
        NonZeroUsize::new(2).unwrap(),
    )
    .unwrap();
    let expected =
        std::alloc::Layout::from_size_align(2 * layout.pad_to_align().size(), layout.align())
            .unwrap();
    assert!(expected.size() > 0);
    assert_eq!(states.next_block_layout(), Some(expected));
    assert_eq!(states.push(&Control).unwrap(), 0);
    assert_eq!(states.next_block_layout(), None);
    assert_eq!(states.push(&Control).unwrap(), 1);
    assert_eq!(states.backing_bytes(), expected.size());
    assert_eq!(states.next_block_layout(), Some(expected));
    assert_eq!(states.push(&Control).unwrap(), 2);
    assert_eq!(states.backing_bytes(), 2 * expected.size());
    assert_eq!(states.next_block_layout(), None);
}

pub(super) fn evaluate(
    name: &str,
    values: &[ArrayRef],
    selected_rows: &[usize],
) -> Result<ArrayRef, KernelFailure> {
    let handle = prepare_handle(name, values);
    let mut states = AggregateStateColumn::try_new(
        handle.clone(),
        Arc::new(UnaccountedAggregateStateAllocator),
        NonZeroUsize::MIN,
    )?;
    states.push(&Control)?;
    let arguments = values
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let selection = Selection::try_sparse(values[0].len(), selected_rows).unwrap();
    let input = SelectedAggregateUpdateInput::try_new(
        handle.contract(),
        selection,
        &arguments,
        &[],
        &Control,
    )?;
    let mapping = vec![0; selected_rows.len()];
    states
        .prepare_update_batch(&mapping, input, &Control)?
        .run(&Control)?;
    states
        .emit(&[0], 1, &Control)
        .inspect(|out| assert_aggregate(states.handle().contract(), out))
}

#[test]
fn approximate_aggregates_distinct_uses_first_selected_contribution_accuracy() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;

    let inputs: &[ArrayRef] = &[
        Arc::new(Int64Array::from(vec![
            Some(10),
            None,
            Some(11),
            Some(12),
            Some(13),
            Some(14),
            Some(15),
        ])),
        Arc::new(Float64Array::from(vec![
            Some(-1.0),
            Some(-1.0),
            None,
            Some(0.023),
            Some(f64::NAN),
            Some(-1.0),
            None,
        ])),
    ];
    let value = evaluate("approx_distinct", inputs, &[1, 2, 3, 4, 5, 6]).unwrap();
    let result = value.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(result.value(0), 3);

    // Selecting the invalid row before any eligible contribution is an error
    // with the same installed overload.
    let failure = evaluate("approx_distinct", inputs, &[0, 3, 4]).unwrap_err();
    assert_eq!(failure.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
}

#[test]
fn approximate_aggregates_distinct_boolean_ignores_non_null_accuracy_value() {
    let inputs: &[ArrayRef] = &[
        Arc::new(BooleanArray::from(vec![
            Some(false),
            Some(true),
            None,
            Some(true),
            Some(false),
        ])),
        Arc::new(Float64Array::from(vec![
            None,
            Some(f64::NAN),
            Some(-1.0),
            None,
            Some(-1.0),
        ])),
    ];
    for (rows, expected) in [
        (&[0, 2, 3][..], 0),
        (&[0, 1, 2, 3][..], 1),
        (&[0, 1, 2, 3, 4][..], 2),
    ] {
        let value = evaluate("approx_distinct", inputs, rows).unwrap();
        let result = value.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(result.value(0), expected);
    }
}

#[test]
fn approximate_aggregates_percentile_preserves_types_fractional_weights_and_null_selection() {
    let result = evaluate(
        "approx_percentile",
        &[
            Arc::new(Int64Array::from(vec![
                Some(0),
                Some(10),
                Some(20),
                Some(30),
                None,
                Some(42),
                Some(42),
            ])),
            Arc::new(Float64Array::from(vec![1.1, 1.9, 1.1, 1.9, 0.0, 0.0, 0.0])),
            Arc::new(Float64Array::from(vec![
                Some(0.5),
                Some(0.5),
                Some(0.5),
                Some(0.5),
                Some(5.0),
                None,
                Some(5.0),
            ])),
        ],
        &[0, 1, 2, 3, 4, 5],
    )
    .unwrap();
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        16
    );

    let result = evaluate(
        "approx_percentile",
        &[
            Arc::new(Float32Array::from(vec![1.0, 4.0])),
            Arc::new(Float64Array::from(vec![0.5, 0.5])),
        ],
        &[0, 1],
    )
    .unwrap();
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(0),
        4.0
    );

    for sample in [i64::MIN, i64::MAX, 9_007_199_254_740_994] {
        let result = evaluate(
            "approx_percentile",
            &[
                Arc::new(Int64Array::from(vec![sample])),
                Arc::new(Float64Array::from(vec![0.5])),
            ],
            &[0],
        )
        .unwrap();
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            sample
        );
    }
    let invalid = evaluate(
        "approx_percentile",
        &[
            Arc::new(Int64Array::from(vec![9_007_199_254_740_993])),
            Arc::new(Float64Array::from(vec![0.5])),
        ],
        &[0],
    )
    .unwrap_err();
    assert!(
        invalid
            .to_string()
            .contains("cannot be represented exactly")
    );
}

#[test]
fn approximate_aggregates_percentile_array_has_no_4096_target_limit() {
    let targets = (0..4097)
        .map(|index| Some(f64::from(index % 2)))
        .collect::<Vec<_>>();
    let result = evaluate(
        "approx_percentile",
        &[
            Arc::new(Float64Array::from(vec![2.0, 6.0])),
            Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
                Some(targets),
                Some(vec![None]),
            ])),
        ],
        &[0, 1],
    )
    .unwrap();
    let result = result
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap()
        .value(0);
    let result = result.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(result.len(), 4097);
    let (pairs, _) = result.values().as_chunks::<2>();
    assert!(pairs.iter().all(|pair| *pair == [2.0, 6.0]));
    assert_eq!(result.value(4096), 2.0);

    let invalid = evaluate(
        "approx_percentile",
        &[
            Arc::new(Float64Array::from(vec![2.0])),
            Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(
                vec![None],
            )])),
        ],
        &[0],
    )
    .unwrap_err();
    assert!(invalid.to_string().contains("cannot contain NULL"));
}

#[test]
fn approximate_aggregates_frequency_uses_first_options_and_typed_map() {
    let inputs: &[ArrayRef] = &[
        Arc::new(Int64Array::from(vec![0, 5, 0, -1])),
        Arc::new(StringArray::from(vec![
            None,
            Some("x"),
            Some("x"),
            Some("z"),
        ])),
        Arc::new(Int64Array::from(vec![0, 100001, -1, 0])),
    ];
    let result = evaluate("approx_most_frequent", inputs, &[0, 1, 2, 3]).unwrap();
    let result = result.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(
        result
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("x"), Some("z")]
    );
    assert_eq!(
        result
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[2, 1]
    );
    assert!(
        evaluate("approx_most_frequent", inputs, &[0])
            .unwrap()
            .is_null(0)
    );
    assert!(
        evaluate("approx_most_frequent", inputs, &[2])
            .unwrap_err()
            .to_string()
            .contains("bucket count")
    );

    let result = evaluate(
        "approx_most_frequent",
        &[
            Arc::new(Int64Array::from(vec![5, 5, 5])),
            Arc::new(Int64Array::from(vec![1, 1, 2])),
            Arc::new(Int64Array::from(vec![1, 1, 1])),
        ],
        &[0, 1, 2],
    )
    .unwrap();
    let result = result.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(
        result
            .keys()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[2]
    );
    assert_eq!(
        result
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[3]
    );
}

#[test]
fn approximate_aggregates_frequency_retains_varchar_view_keys() {
    let binding = select(
        "approx_most_frequent",
        &[DataType::Int64, DataType::Utf8View, DataType::Int64],
    );
    assert_eq!(
        binding.selected.overload.as_str(),
        "builtin.aggregate/approx_most_frequent/(i64,varchar,i64)->map<varchar,i64>"
    );

    let frequent = "arrow view key with a long payload";
    let rare = "another arrow view key";
    let inputs: &[ArrayRef] = &[
        Arc::new(Int64Array::from(vec![2; 5])),
        Arc::new(StringViewArray::from(vec![
            Some(frequent),
            None,
            Some(rare),
            Some(frequent),
            Some("excluded"),
        ])),
        Arc::new(Int64Array::from(vec![10; 5])),
    ];
    let result = evaluate("approx_most_frequent", inputs, &[0, 1, 2, 3]).unwrap();
    let result = result.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(
        result
            .keys()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(frequent), Some(rare)]
    );
    assert_eq!(
        result
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[2, 1]
    );
    assert!(
        evaluate("approx_most_frequent", inputs, &[1])
            .unwrap()
            .is_null(0)
    );
}

#[test]
fn approximate_aggregates_percentile_installed_matrix_and_accuracy_declarations() {
    let catalog = builtin_engine_function_catalog();
    let array = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));
    for data_type in [DataType::Int64, DataType::Float32, DataType::Float64] {
        for target in [DataType::Float64, array.clone()] {
            for weighted in [false, true] {
                let mut args = vec![data_type.clone()];
                if weighted {
                    args.push(DataType::Float64);
                }
                args.push(target.clone());
                let bound = select("approx_percentile", &args);
                let admission = catalog
                    .pure_overload_declaration_observed(
                        &bound.function_id,
                        bound.kind,
                        &bound.selected.overload,
                        &Control,
                    )
                    .unwrap();
                admission
                    .admit_selected_lifecycle_observed(
                        &bound.selected,
                        args.len(),
                        PureCallLifecycle::Aggregate,
                        &Control,
                    )
                    .unwrap();
                let result = if target == array {
                    DataType::List(Arc::new(Field::new("item", data_type.clone(), true)))
                } else {
                    data_type.clone()
                };
                assert_eq!(
                    bound.selected.result_type,
                    novarocks_functions::FunctionResultType::Scalar(FunctionValueType::new(
                        result, true
                    ))
                );
            }
        }
        let accuracy = select(
            "approx_percentile",
            &[
                data_type,
                DataType::Float64,
                DataType::Float64,
                DataType::Float64,
            ],
        );
        assert!(
            catalog
                .definition_by_id(&accuracy.function_id)
                .unwrap()
                .is_declared_only_pure_overload(&accuracy.selected.overload)
        );
    }
}

#[test]
fn approximate_aggregates_checked_percentile_keeps_one_exact_selected_overload_across_shapes() {
    use novarocks_functions::{EngineFunctionCatalogBuilder, FunctionBindingError, PureKernelAbi};

    let builtin = builtin_engine_function_catalog();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            builtin
                .definition("approx_percentile", FunctionKind::Aggregate)
                .unwrap()
                .clone(),
        )
        .unwrap();
    let supported = select(
        "approx_percentile",
        &[DataType::Int64, DataType::Float64, DataType::Float64],
    );
    let seal = builder
        .seal_checked_pure(
            builtin
                .checked_pure_installations()
                .filter(|entry| entry.identity().function == supported.function_id),
        )
        .unwrap();
    let entry = seal
        .installed_overload_observed(
            &supported.function_id,
            supported.kind,
            &supported.selected.overload,
            &Control,
        )
        .unwrap();
    let record = entry.checked_installation().unwrap().identity();
    assert_eq!(record.implementation.abi, PureKernelAbi::AggregateV1);
    assert_eq!(
        record.aggregate_state_format.as_ref(),
        supported
            .selected
            .aggregate
            .as_ref()
            .map(|state| &state.state_format)
    );
    assert_eq!(
        supported.selected.overload.as_str(),
        "builtin.aggregate/approx_percentile/(i64,f64,f64)->i64"
    );
    entry
        .admit_selected_lifecycle_observed(
            &supported.selected,
            3,
            PureCallLifecycle::AggregateModifiers {
                distinct: false,
                ordered: false,
            },
            &Control,
        )
        .unwrap();
    for lifecycle in [
        PureCallLifecycle::AggregateModifiers {
            distinct: true,
            ordered: false,
        },
        PureCallLifecycle::AggregateModifiers {
            distinct: false,
            ordered: true,
        },
    ] {
        assert!(matches!(
            entry.admit_selected_lifecycle_observed(&supported.selected, 3, lifecycle, &Control),
            Err(FunctionBindingError::UnavailableImplementation(id))
                if id == supported.selected.overload
        ));
    }
}

#[test]
fn aggregate_maintenance_sketch_matches_ordinary_distinct_across_positive_windows_and_restarts() {
    use novarocks_functions::{
        AggregateMaintenanceContract, AggregateMaintenanceUpdate, AggregateMaintenanceValue,
    };
    let input = Arc::new(Int64Array::from_iter((0..12_000).map(Some).chain([None]))) as ArrayRef;
    let bound = select("approx_distinct", &[DataType::Int64]);
    let contract = AggregateMaintenanceContract::for_binding(
        &bound,
        false,
        DecimalOverflowPolicy::ReportError,
        None,
    )
    .unwrap();
    let program = contract.sketch_program(&Control).unwrap();
    let allocator = Arc::new(UnaccountedAggregateStateAllocator);

    let empty = program
        .create_state(allocator.clone(), None, &Control)
        .unwrap();
    let AggregateMaintenanceUpdate::Ready(empty) = empty.finish(&Control).unwrap() else {
        panic!("empty sketch initializes without recompute");
    };
    assert_eq!(empty.estimate, 0);

    let mut first = program
        .create_state(allocator.clone(), Some(empty.encoded.value(0)), &Control)
        .unwrap();
    for row in 0..64 {
        first
            .add(
                AggregateMaintenanceValue::try_new(&input, row).unwrap(),
                1,
                &Control,
            )
            .unwrap();
    }
    let AggregateMaintenanceUpdate::Ready(first) = first.finish(&Control).unwrap() else {
        panic!("inserts return a ready sketch");
    };
    let mut partial = program
        .create_state(allocator.clone(), None, &Control)
        .unwrap();
    for row in 64..input.len() {
        partial
            .add(
                AggregateMaintenanceValue::try_new(&input, row).unwrap(),
                1,
                &Control,
            )
            .unwrap();
    }
    let AggregateMaintenanceUpdate::Ready(partial) = partial.finish(&Control).unwrap() else {
        panic!("insert-only partial state");
    };
    let mut restarted = program
        .create_state(allocator.clone(), Some(first.encoded.value(0)), &Control)
        .unwrap();
    restarted
        .merge_insertions(partial.encoded.value(0), &Control)
        .unwrap();
    let AggregateMaintenanceUpdate::Ready(restarted) = restarted.finish(&Control).unwrap() else {
        panic!("positive partial merges advance the sketch");
    };
    let oracle = evaluate(
        "approx_distinct",
        std::slice::from_ref(&input),
        &(0..input.len()).collect::<Vec<_>>(),
    )
    .unwrap();
    let oracle = oracle.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(restarted.estimate, oracle.value(0));

    let mut deleted = program
        .create_state(
            allocator.clone(),
            Some(restarted.encoded.value(0)),
            &Control,
        )
        .unwrap();
    deleted
        .add(
            AggregateMaintenanceValue::try_new(&input, input.len() - 1).unwrap(),
            -1,
            &Control,
        )
        .unwrap();
    let AggregateMaintenanceUpdate::Ready(without_null) = deleted.finish(&Control).unwrap() else {
        panic!("NULL does not contribute to distinct");
    };
    assert_eq!(restarted.estimate, without_null.estimate);
    let mut deleted = program
        .create_state(
            allocator.clone(),
            Some(restarted.encoded.value(0)),
            &Control,
        )
        .unwrap();
    deleted
        .add(
            AggregateMaintenanceValue::try_new(&input, 0).unwrap(),
            -1,
            &Control,
        )
        .unwrap();
    assert!(matches!(
        deleted.finish(&Control).unwrap(),
        AggregateMaintenanceUpdate::NeedsRecompute
    ));

    let foreign_contract = AggregateMaintenanceContract::for_binding(
        &select("approx_distinct", &[DataType::Float64]),
        false,
        DecimalOverflowPolicy::ReportError,
        None,
    )
    .unwrap();
    let foreign = foreign_contract.sketch_program(&Control).unwrap();
    assert!(
        foreign
            .create_state(allocator, Some(restarted.encoded.value(0)), &Control)
            .is_err()
    );
}
