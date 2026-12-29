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

use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int64Array, ListArray, MapArray, NullArray,
    StructArray, types::Int64Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{Field, Fields};
use novarocks_functions::PureKernelAbi;
use novarocks_functions::testkit::output_contract::{
    DeliveredOutput, assert_higher_order, check_output,
};
use novarocks_scalar_types::{CallProofScope, FunctionIntrinsicRowError, ObservableEffects};
use novarocks_scalar_types::{
    CompileControlError, DecimalOverflowPolicy, EvaluationRegionId, ExpressionEffectContext,
    ExpressionEffects, ExpressionUseId, SemanticParameters,
};

use arrow_schema::DataType;
use novarocks_functions::{
    AggregateStateAllocator, CallArgumentUses, DataFailureReason, EvaluatedArgument,
    HigherOrderEvaluationInstance, HigherOrderEvaluationStep, HigherOrderPreparationOptions,
    KernelEvaluationControl, LambdaBodyBatch, RowDataError, ScopedExpressionEffects,
    SelectedValues, Selection, UnaccountedAggregateStateAllocator,
    opaque_memory::{OpaqueAllocationHost, OpaqueRetainedCharge},
};
use novarocks_functions::{
    CallEffectInput, FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionKind,
    FunctionResultType, FunctionValueType, KernelFailure, PreparedHigherOrderKernel,
    ResolvedFunctionBinding,
};
use novarocks_scalar_types::{
    CompilePhase, EvaluationDemand, PureCompileControl, ValueLogicalType,
};
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        assert!(work <= 256);
        Ok(())
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, work: u32) -> Result<(), KernelFailure> {
        assert!(work <= 256);
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("collection lambda evaluation must use the original control checkpoints")
    }
}

#[derive(Default)]
struct Ledger {
    live: AtomicUsize,
    peak: AtomicUsize,
    refuse_opaque_bytes: Option<usize>,
    refusals: AtomicUsize,
}
impl Ledger {
    fn charge(&self, bytes: usize) {
        let total = self.live.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(total, Ordering::Relaxed);
    }
    fn refund(&self, bytes: usize) {
        let old = self.live.fetch_sub(bytes, Ordering::Relaxed);
        assert!(old >= bytes);
    }
}
impl AggregateStateAllocator for Ledger {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let block = UnaccountedAggregateStateAllocator.allocate(layout)?;
        self.charge(layout.size());
        Ok(block)
    }
    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: the caller returns the exact block and originating layout.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) };
        self.refund(layout.size());
    }
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }
}
impl OpaqueAllocationHost for Ledger {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        if self.refuse_opaque_bytes == Some(bytes) {
            self.refusals.fetch_add(1, Ordering::Relaxed);
            return Err(KernelFailure::ResourceExhausted);
        }
        self.charge(bytes);
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        self.refund(bytes);
    }
}

fn prepared(
    name: &str,
    collection: &ArrayRef,
    result_type: FunctionValueType,
    effects: ExpressionEffects,
) -> Arc<dyn PreparedHigherOrderKernel> {
    prepared_inputs(name, &[collection], result_type, effects)
}
fn prepared_inputs(
    name: &str,
    collections: &[&ArrayRef],
    result_type: FunctionValueType,
    effects: ExpressionEffects,
) -> Arc<dyn PreparedHigherOrderKernel> {
    let inputs = collections
        .iter()
        .map(|array| FunctionValueType::new(array.data_type().clone(), true))
        .collect::<Vec<_>>();
    prepared_types(name, &inputs, result_type, effects)
}

fn prepared_types(
    name: &str,
    inputs: &[FunctionValueType],
    result_type: FunctionValueType,
    effects: ExpressionEffects,
) -> Arc<dyn PreparedHigherOrderKernel> {
    let catalog = super::catalogue();
    let arity = match name {
        "reduce" | "array_sort" | "map_filter" | "transform_keys" | "transform_values"
        | "zip_with" => 2,
        "map_zip_with" => 3,
        _ => 1,
    };
    let mut arguments = inputs
        .iter()
        .map(|ty| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        })
        .collect::<Vec<_>>();
    let arities: &[usize] = if name == "reduce" { &[2, 1] } else { &[arity] };
    let candidate = catalog
        .metadata()
        .begin_higher_order_binding(name, &arguments, arguments.len(), arities, &Control)
        .unwrap();
    arguments.push(FunctionArgument::Lambda {
        parameter_types: candidate.parameter_types().clone(),
        result_type: if name == "reduce" {
            inputs[1].clone()
        } else {
            result_type.clone()
        },
    });
    if let Some(parameters) = candidate.result_parameters() {
        arguments.push(FunctionArgument::Lambda {
            parameter_types: parameters.clone(),
            result_type,
        });
    }
    let uses = (1..=arguments.len())
        .map(|id| Some(ExpressionUseId::new(id as u32)))
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        logical_argument_count: arguments.len(),
        arguments: &arguments,
        expected_result_type: None,
    };
    let resolved = catalog
        .metadata()
        .resolve_bound_user(name, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let selected = Arc::new(resolved.selected);
    let outer = ExpressionEffectContext {
        use_id: ExpressionUseId::new(0),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let bodies = (inputs.len()..arguments.len())
        .enumerate()
        .map(|(index, ordinal)| {
            let inner = ExpressionEffectContext {
                use_id: ExpressionUseId::new((uses.len() + index + 1) as u32),
                region: EvaluationRegionId::new((index + 1) as u32),
                demand: EvaluationDemand::Value,
            };
            novarocks_functions::LambdaBodyPreparation {
                ordinal,
                body_context: inner,
                body_effects: ScopedExpressionEffects::primitive(inner, effects),
            }
        })
        .collect();
    let parameters = SemanticParameters::default();
    let prepared = catalog
        .prepare_fresh(
            CallEffectInput {
                context: outer.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                function_id: &resolved.function_id,
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Region(outer.region),
            },
            Arc::clone(&selected),
            novarocks_functions::PureCallPreparation::HigherOrder(HigherOrderPreparationOptions {
                arguments: ScopedExpressionEffects::primitive(outer, ExpressionEffects::PURE_VALUE),
                bodies,
            }),
            &Control,
        )
        .unwrap();
    assert_eq!(prepared.implementation().abi, PureKernelAbi::HigherOrderV1);
    let novarocks_functions::PreparedPureKernel::HigherOrder(kernel) = prepared.into_prepared()
    else {
        panic!("expected the sealed higher-order implementation");
    };
    kernel
}

type BatchRecord = Vec<(usize, Vec<usize>)>;
struct Trial {
    output: ArrayRef,
    errors: Box<[RowDataError]>,
    batches: Vec<BatchRecord>,
    ledger: Arc<Ledger>,
}
impl Trial {
    fn check_release(self) {
        assert!(self.ledger.live.load(Ordering::Relaxed) > 0);
        assert!(self.ledger.peak.load(Ordering::Relaxed) > 0);
        let ledger = Arc::clone(&self.ledger);
        let alias = self.output.slice(0, self.output.len());
        drop(self);
        assert!(ledger.live.load(Ordering::Relaxed) > 0);
        drop(alias);
        assert_eq!(ledger.live.load(Ordering::Relaxed), 0);
    }
}

fn run(
    kernel: Arc<dyn PreparedHigherOrderKernel>,
    input: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    evaluate: impl FnMut(&LambdaBodyBatch) -> Result<(ArrayRef, Vec<RowDataError>), KernelFailure>,
) -> Result<Trial, KernelFailure> {
    run_controlled(
        kernel,
        input,
        selection,
        Arc::new(Ledger::default()),
        &Control,
        evaluate,
    )
}

fn run_controlled(
    kernel: Arc<dyn PreparedHigherOrderKernel>,
    input: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    ledger: Arc<Ledger>,
    control: &dyn KernelEvaluationControl,
    evaluate: impl FnMut(&LambdaBodyBatch) -> Result<(ArrayRef, Vec<RowDataError>), KernelFailure>,
) -> Result<Trial, KernelFailure> {
    run_inputs(kernel, &[input], selection, ledger, control, evaluate)
}
fn run_inputs(
    kernel: Arc<dyn PreparedHigherOrderKernel>,
    arguments: &[EvaluatedArgument<'_>],
    selection: Selection<'_>,
    ledger: Arc<Ledger>,
    control: &dyn KernelEvaluationControl,
    mut evaluate: impl FnMut(&LambdaBodyBatch) -> Result<(ArrayRef, Vec<RowDataError>), KernelFailure>,
) -> Result<Trial, KernelFailure> {
    let bodies = Arc::clone(kernel.body_contracts());
    let contract = Arc::clone(kernel.contract());
    let mut instance = HigherOrderEvaluationInstance::instantiate(kernel, control)?;
    let host: Arc<dyn AggregateStateAllocator> = ledger.clone();
    let mut execution = instance.begin(selection, arguments, &host, control)?;
    let mut batches = vec![];
    loop {
        match execution.advance(control)? {
            HigherOrderEvaluationStep::Request(obligation) => {
                obligation.run_with::<KernelFailure>(control, |demand| {
                    let body = Arc::clone(demand.contract());
                    assert!(bodies.iter().any(|original| Arc::ptr_eq(original, &body)));
                    let batch = demand.batch();
                    batches.push(
                        batch
                            .parent_ordinals()
                            .iter()
                            .enumerate()
                            .map(|(row, &parent)| {
                                let positions = (0..batch.parameter_sources().len())
                                    .map(|param| batch.parameter_position(param, row).unwrap())
                                    .collect();
                                (parent, positions)
                            })
                            .collect(),
                    );
                    let (values, errors) = evaluate(batch)?;
                    let selected = SelectedValues::try_new(
                        demand.row_map().all_elements(),
                        body.result_type().data_type(),
                        values,
                        errors.into_boxed_slice(),
                    )
                    .map_err(KernelFailure::from)?;
                    let checked = check_output(
                        DeliveredOutput {
                            values: selected.values(),
                            errors: selected.errors(),
                            original_rows: None,
                        },
                        body.result_type(),
                        FunctionIntrinsicRowError::MayRaise,
                    );
                    let completed = demand.complete(&body, selected)?;
                    // The kernel accepted this body result.
                    checked.unwrap();
                    Ok(completed)
                })?
            }
            HigherOrderEvaluationStep::Complete(output) => {
                assert_higher_order(&contract, &output);
                let (_, output, errors) = output.into_parts();
                return Ok(Trial {
                    output,
                    errors,
                    batches,
                    ledger,
                });
            }
        }
    }
}

fn list(rows: impl IntoIterator<Item = Option<Vec<Option<i64>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(rows))
}

fn row(values: impl IntoIterator<Item = i64>) -> Option<Vec<Option<i64>>> {
    Some(values.into_iter().map(Some).collect())
}

fn value(batch: &LambdaBodyBatch, parameter: usize, row: usize) -> Option<i64> {
    let values = batch.parameter_sources()[parameter]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let physical = batch.parameter_position(parameter, row).unwrap();
    (!values.is_null(physical)).then(|| values.value(physical))
}

/// Whether a container declares a value at every position inside it.
fn required_children(ty: &DataType) -> bool {
    match ty {
        DataType::List(item) => !item.is_nullable(),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => fields.iter().all(|field| !field.is_nullable()),
            _ => false,
        },
        _ => true,
    }
}

#[test]
fn required_inputs_and_bodies_deliver_required_results_at_every_level() {
    let lists = |lengths: [usize; 3]| -> ArrayRef {
        let count = lengths.iter().sum::<usize>() as i64;
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Int64, false)),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(Int64Array::from_iter_values(1..=count)),
            None,
        ))
    };
    let (items, other) = (lists([2, 0, 3]), lists([1, 2, 3]));
    let seeds: ArrayRef = Arc::new(Int64Array::from(vec![7, 8, 9]));
    let fields = Fields::from(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]);
    let map: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(fields.clone()),
            false,
        )),
        OffsetBuffer::from_lengths([2, 0, 1]),
        StructArray::new(
            fields,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
            None,
        ),
        None,
        false,
    ));
    for (name, inputs, body) in [
        ("any_match", vec![&items], DataType::Boolean),
        ("all_match", vec![&items], DataType::Boolean),
        ("none_match", vec![&items], DataType::Boolean),
        ("filter", vec![&items], DataType::Boolean),
        ("transform", vec![&items], DataType::Int64),
        ("zip_with", vec![&items, &other], DataType::Int64),
        ("reduce", vec![&items, &seeds], DataType::Int64),
        ("map_filter", vec![&map], DataType::Boolean),
        ("transform_keys", vec![&map], DataType::Int64),
        ("transform_values", vec![&map], DataType::Int64),
        ("map_zip_with", vec![&map, &map], DataType::Int64),
    ] {
        let types = inputs
            .iter()
            .map(|array| FunctionValueType::new(array.data_type().clone(), false))
            .collect::<Vec<_>>();
        let kernel = prepared_types(
            name,
            &types,
            FunctionValueType::new(body.clone(), false),
            ExpressionEffects::PURE_VALUE,
        );
        let result = kernel.contract().result_type();
        assert!(!result.nullable(), "{name}");
        assert!(required_children(result.data_type()), "{name}: {result:?}");
        let arguments = inputs
            .iter()
            .map(|array| EvaluatedArgument::Column(array))
            .collect::<Vec<_>>();
        let trial = run_inputs(
            kernel,
            &arguments,
            Selection::all(3),
            Arc::new(Ledger::default()),
            &Control,
            |batch| {
                // Padding reaches the bodies of the zip functions as NULL.
                let sums = (0..batch.parent_ordinals().len()).map(|row| {
                    (0..batch.parameter_sources().len())
                        .filter_map(|parameter| value(batch, parameter, row))
                        .sum::<i64>()
                });
                let output: ArrayRef = if body == DataType::Boolean {
                    Arc::new(sums.map(|sum| Some(sum % 2 == 0)).collect::<BooleanArray>())
                } else {
                    Arc::new(Int64Array::from_iter_values(sums))
                };
                Ok((output, vec![]))
            },
        )
        .unwrap();
        assert!(!trial.batches.is_empty(), "{name}");
        assert!(trial.errors.is_empty(), "{name}");
        assert_eq!(trial.output.len(), 3, "{name}");
        assert_eq!(trial.output.null_count(), 0, "{name}");
    }
}

#[test]
fn array_and_map_construction_preserve_shape_nulls_and_entry_identity() {
    let array = list([row([99]), None, row([]), Some(vec![Some(1), None, Some(2)])]).slice(1, 3);
    let transformed = run(
        prepared(
            "transform",
            &array,
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&array),
        Selection::all(3),
        |batch| {
            Ok((
                Arc::new(Int64Array::from_iter(
                    (0..batch.parent_ordinals().len())
                        .map(|row| value(batch, 0, row).map(|x| x * 2)),
                )),
                vec![],
            ))
        },
    )
    .unwrap();
    assert_eq!(
        &*transformed.output,
        &*list([None, row([]), Some(vec![Some(2), None, Some(4)])])
    );
    assert_eq!(
        transformed.batches[0],
        vec![(2, vec![1]), (2, vec![2]), (2, vec![3])]
    );
    transformed.check_release();

    let array = array.slice(2, 1);
    let filtered = run(
        prepared(
            "filter",
            &array,
            FunctionValueType::new(DataType::Boolean, true),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Scalar(&array),
        Selection::all(2),
        |batch| {
            Ok((
                Arc::new(BooleanArray::from_iter(
                    (0..batch.parent_ordinals().len())
                        .map(|row| value(batch, 0, row).map(|x| x % 2 == 0)),
                )),
                vec![],
            ))
        },
    )
    .unwrap();
    assert_eq!(&*filtered.output, &*list([row([2]), row([2])]));
    assert_eq!(
        filtered.batches[0]
            .iter()
            .map(|entry| entry.0)
            .collect::<Vec<_>>(),
        [0, 0, 0, 1, 1, 1]
    );
    filtered.check_release();

    let map = source_map();
    let filtered = run(
        prepared(
            "map_filter",
            &map,
            FunctionValueType::new(DataType::Boolean, true),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |batch| {
            Ok((
                Arc::new(BooleanArray::from_iter(
                    (0..batch.parent_ordinals().len())
                        .map(|row| value(batch, 1, row).map(|x| x > 10)),
                )),
                vec![],
            ))
        },
    )
    .unwrap();
    let actual = filtered.output.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(actual.data_type(), map.data_type());
    assert_eq!(actual.value_offsets(), [0, 1, 1, 1]);
    assert!(actual.is_null(1) && !actual.is_null(2));
    assert_eq!(actual.keys().as_ref(), &Int64Array::from(vec![3]));
    assert_eq!(actual.values().as_ref(), &Int64Array::from(vec![30]));
    filtered.check_release();

    let transformed = run(
        prepared(
            "transform_values",
            &map,
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |batch| {
            Ok((
                Arc::new(Int64Array::from_iter(
                    (0..batch.parent_ordinals().len())
                        .map(|row| value(batch, 1, row).map(|x| x + value(batch, 0, row).unwrap())),
                )),
                vec![],
            ))
        },
    )
    .unwrap();
    let actual = transformed
        .output
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    assert_eq!(actual.data_type(), map.data_type());
    assert_eq!(actual.value_offsets(), [0, 3, 3, 3]);
    assert!(actual.is_null(1) && !actual.is_null(2));
    assert_eq!(actual.keys().as_ref(), &Int64Array::from(vec![1, 2, 3]));
    assert_eq!(
        actual.values().as_ref(),
        &Int64Array::from(vec![Some(11), None, Some(33)])
    );
    transformed.check_release();
}

fn source_map() -> ArrayRef {
    let fields = Fields::from(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, true),
    ]);
    let map = MapArray::try_new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(fields.clone()),
            false,
        )),
        OffsetBuffer::new(vec![0, 3, 3, 3].into()),
        StructArray::try_new(
            fields,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])),
            ],
            None,
        )
        .unwrap(),
        Some(NullBuffer::from(vec![true, false, true])),
        false,
    )
    .unwrap();
    Arc::new(map)
}

#[test]
fn matches_batch_demanded_positions_and_stop_at_each_parents_first_value_or_error() {
    let array = list([
        row([0, 1, 2, 3, 4, 5]),
        row([2, 1, 0]),
        None,
        row([]),
        row([6]),
    ]);
    for (name, decisive) in [("any_match", true), ("all_match", false)] {
        let kernel = prepared(
            name,
            &array,
            FunctionValueType::new(DataType::Boolean, true),
            ExpressionEffects {
                may_raise_row_error: true,
                ..ExpressionEffects::PURE_VALUE
            },
        );
        let trial = run(
            kernel,
            EvaluatedArgument::Column(&array),
            Selection::all(5),
            |batch| {
                let mut errors = vec![];
                let values =
                    BooleanArray::from_iter((0..batch.parent_ordinals().len()).map(|row| {
                        match value(batch, 0, row).unwrap() {
                            2 => {
                                errors.push(RowDataError::with_reason(
                                    row,
                                    DataFailureReason::DivisionByZero,
                                    "actual body zero divisor",
                                ));
                                None
                            }
                            1 => Some(decisive),
                            6 => None,
                            _ => Some(!decisive),
                        }
                    }));
                Ok((Arc::new(values), errors))
            },
        )
        .unwrap();
        let actual = trial
            .output
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!(
            actual.iter().collect::<Vec<_>>(),
            [Some(decisive), None, None, Some(!decisive), None]
        );
        assert_eq!(trial.errors.len(), 1);
        assert_eq!(trial.errors[0].selected_ordinal(), 1);
        assert_eq!(trial.errors[0].reason(), DataFailureReason::DivisionByZero);
        assert_eq!(
            trial.batches[0]
                .iter()
                .map(|(parent, _)| *parent)
                .collect::<Vec<_>>(),
            [0, 1, 4]
        );
        assert_eq!(trial.batches[1], [(0, vec![1])]);
        assert_eq!(trial.batches.len(), 2);
        trial.check_release();
    }
}

#[test]
fn only_a_required_match_element_can_request_a_refused_host_reservation() {
    const BODY_BYTES: usize = 16_777_317;
    let array = list([row([0, 1, 2, 3]), row([4, 5, 6])]);
    for first_match in [1, 3] {
        let ledger = Arc::new(Ledger {
            refuse_opaque_bytes: Some(BODY_BYTES),
            ..Ledger::default()
        });
        let host = OpaqueRetainedCharge::try_new(ledger.clone()).unwrap();
        let mut visited = Vec::new();
        let result = run_controlled(
            prepared(
                "any_match",
                &array,
                FunctionValueType::new(DataType::Boolean, true),
                ExpressionEffects::PURE_VALUE,
            ),
            EvaluatedArgument::Column(&array),
            Selection::all(2),
            Arc::clone(&ledger),
            &Control,
            |batch| {
                let mut output = Vec::new();
                for ordinal in 0..batch.parent_ordinals().len() {
                    let element = value(batch, 0, ordinal).unwrap();
                    visited.push(element);
                    if element == 2 {
                        let _reservation = host.reserve_operation(BODY_BYTES)?;
                    }
                    output.push(element == first_match || element == 5);
                }
                Ok((Arc::new(BooleanArray::from(output)), vec![]))
            },
        );
        if first_match == 1 {
            let trial = result.unwrap();
            assert_eq!(trial.output.as_ref(), &BooleanArray::from(vec![true, true]));
            assert!(trial.errors.is_empty());
            assert_eq!(
                trial.batches,
                [
                    vec![(0, vec![0]), (1, vec![4])],
                    vec![(0, vec![1]), (1, vec![5])]
                ]
            );
            assert_eq!(visited, [0, 4, 1, 5]);
            assert_eq!(ledger.refusals.load(Ordering::Relaxed), 0);
            trial.check_release();
        } else {
            assert_eq!(result.err().unwrap(), KernelFailure::ResourceExhausted);
            assert_eq!(visited, [0, 4, 1, 5, 2]);
            assert_eq!(ledger.refusals.load(Ordering::Relaxed), 1);
            assert_eq!(ledger.live.load(Ordering::Relaxed), 0);
        }
    }
}

#[test]
fn key_transform_uses_identical_and_defers_duplicates_until_body_completion() {
    let map = source_map();
    let row_fields = Fields::from(vec![
        Field::new("actual", DataType::Int64, false),
        Field::new("nullable", DataType::Int64, true),
    ]);
    let row_type = FunctionValueType::new(DataType::Struct(row_fields.clone()), false);
    let trial = run(
        prepared(
            "transform_keys",
            &map,
            row_type.clone(),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |batch| {
            let size = batch.parent_ordinals().len();
            let keys = Int64Array::from_iter_values(
                (0..size).map(|ordinal| value(batch, 0, ordinal).unwrap()),
            );
            let array = StructArray::try_new(
                row_fields.clone(),
                vec![Arc::new(keys), Arc::new(Int64Array::new_null(size))],
                None,
            )
            .unwrap();
            Ok((Arc::new(array), vec![]))
        },
    )
    .unwrap();
    let actual = trial.output.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(actual.value_offsets(), [0, 3, 3, 3]);
    assert_eq!(actual.keys().data_type(), row_type.data_type());
    assert!(actual.is_null(1) && !actual.is_null(2));
    trial.check_release();

    let trial = run(
        prepared(
            "transform_keys",
            &map,
            row_type,
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |batch| {
            let size = batch.parent_ordinals().len();
            let array = StructArray::try_new(
                row_fields.clone(),
                vec![
                    Arc::new(Int64Array::from_value(0, size)),
                    Arc::new(Int64Array::new_null(size)),
                ],
                None,
            )
            .unwrap();
            Ok((Arc::new(array), vec![]))
        },
    )
    .unwrap();
    assert_eq!(
        trial.errors[0].message(),
        "Duplicate map keys are not allowed"
    );
    trial.check_release();

    let trial = run(
        prepared(
            "transform_keys",
            &map,
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects {
                may_raise_row_error: true,
                ..ExpressionEffects::PURE_VALUE
            },
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |batch| {
            let mut errors = vec![];
            let output = Int64Array::from_iter((0..batch.parent_ordinals().len()).map(|row| {
                if value(batch, 0, row) == Some(3) {
                    errors.push(RowDataError::with_reason(
                        row,
                        DataFailureReason::DivisionByZero,
                        "later actual body error",
                    ));
                    None
                } else {
                    Some(1)
                }
            }));
            Ok((Arc::new(output), errors))
        },
    )
    .unwrap();
    assert_eq!(trial.errors[0].reason(), DataFailureReason::DivisionByZero);
    trial.check_release();
}

#[test]
fn effectful_keys_stop_at_null_and_unknown_keys_have_no_demand() {
    let map = source_map();
    let trial = run(
        prepared(
            "transform_keys",
            &map,
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects {
                observable_effects: ObservableEffects {
                    warnings: true,
                    ..ObservableEffects::NONE
                },
                ..ExpressionEffects::PURE_VALUE
            },
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |batch| {
            assert_eq!(batch.parent_ordinals(), [0]);
            assert_eq!(batch.parameter_position(0, 0), Some(0));
            Ok((Arc::new(Int64Array::new_null(1)), vec![]))
        },
    )
    .unwrap();
    assert_eq!(trial.batches.len(), 1);
    assert_eq!(trial.errors[0].message(), "map key cannot be null");
    trial.check_release();

    let unknown = run(
        prepared(
            "transform_keys",
            &map,
            FunctionValueType::new(DataType::Null, true),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&map),
        Selection::all(3),
        |_| -> Result<(ArrayRef, Vec<RowDataError>), KernelFailure> {
            panic!("an unknown map key has no body demand")
        },
    )
    .unwrap();
    let actual = unknown.output.as_any().downcast_ref::<MapArray>().unwrap();
    assert!(actual.is_null(0) && actual.is_null(1) && !actual.is_null(2));
    assert_eq!(actual.value_offsets(), [0, 0, 0, 0]);
    assert!(actual.keys().as_any().is::<NullArray>());
    assert_eq!(unknown.errors[0].message(), "map key cannot be null");
    unknown.check_release();
}

#[test]
fn comparator_batches_across_parents_and_keeps_ties_stable() {
    let values = (0..129).rev().collect::<Vec<_>>();
    let input = list([row(values.iter().copied()), row(values.iter().copied())]);
    let trial = run(
        prepared(
            "array_sort",
            &input,
            FunctionValueType::new(DataType::Int32, false),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&input),
        Selection::all(2),
        |batch| {
            let results =
                Int32Array::from_iter_values((0..batch.parent_ordinals().len()).map(|row| {
                    (value(batch, 0, row).unwrap() % 7).cmp(&(value(batch, 1, row).unwrap() % 7))
                        as i32
                }));
            Ok((Arc::new(results), vec![]))
        },
    )
    .unwrap();
    let mut expected = values;
    expected.sort_by_key(|value| value % 7);
    assert_eq!(
        &*trial.output,
        &*list([row(expected.iter().copied()), row(expected.iter().copied())])
    );
    assert_eq!(trial.batches[0], [(0, vec![0, 1]), (1, vec![129, 130])]);
    assert!(trial.batches.iter().all(|batch| batch.len() == 2));
    trial.check_release();
}

#[test]
fn comparator_does_not_request_tail_after_invalid_result() {
    let array = list([row(0..30)]);
    for has_instance_state in [false, true] {
        let trial = run(
            prepared(
                "array_sort",
                &array,
                FunctionValueType::new(DataType::Int32, true),
                ExpressionEffects {
                    has_instance_state,
                    ..ExpressionEffects::PURE_VALUE
                },
            ),
            EvaluatedArgument::Column(&array),
            Selection::all(1),
            |batch| {
                assert_eq!(batch.parent_ordinals(), &[0]);
                Ok((Arc::new(Int32Array::from(vec![Some(2)])), vec![]))
            },
        )
        .unwrap();
        assert_eq!(trial.batches, [vec![(0, vec![0, 1])]]);
        assert_eq!(
            trial.errors[0].reason(),
            DataFailureReason::Domain(
                novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT
            )
        );
        assert!(trial.output.is_null(0));
        trial.check_release();
    }
}

#[test]
fn rotating_requests_preserve_selected_parent_order_and_all_values() {
    let input = list((0..100).map(|index| row(index * 10..index * 10 + 9)));
    let trial = run(
        prepared(
            "transform",
            &input,
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects::PURE_VALUE,
        ),
        EvaluatedArgument::Column(&input),
        Selection::all(100),
        |batch| {
            let result = Int64Array::from_iter_values(
                (0..batch.parent_ordinals().len()).map(|ordinal| value(batch, 0, ordinal).unwrap()),
            );
            Ok((Arc::new(result), vec![]))
        },
    )
    .unwrap();
    assert_eq!(&*trial.output, &*input);
    assert_eq!(trial.batches[0].len(), 256);
    assert!(trial.batches[0].last().unwrap().0 < 99);
    assert_eq!(trial.batches[1].first().unwrap().0, 0);
    assert!(trial.batches[1].iter().any(|(parent, _)| *parent == 99));
    trial.check_release();
}

#[test]
fn long_match_requests_exactly_through_its_first_decisive_element() {
    let input = list([row(0..129)]);
    let trial = run(
        prepared(
            "any_match",
            &input,
            FunctionValueType::new(DataType::Boolean, true),
            ExpressionEffects {
                may_raise_row_error: true,
                ..ExpressionEffects::PURE_VALUE
            },
        ),
        EvaluatedArgument::Column(&input),
        Selection::all(1),
        |batch| {
            let mut errors = Vec::new();
            let result =
                BooleanArray::from_iter((0..batch.parent_ordinals().len()).map(|ordinal| {
                    let value = value(batch, 0, ordinal).unwrap();
                    if value == 20 {
                        errors.push(RowDataError::with_reason(
                            ordinal,
                            DataFailureReason::DivisionByZero,
                            "irrelevant later element error",
                        ));
                        None
                    } else {
                        Some(value == 17)
                    }
                }));
            Ok((Arc::new(result), errors))
        },
    )
    .unwrap();
    assert_eq!(
        trial.batches,
        (0..=17)
            .map(|position| vec![(0, vec![position])])
            .collect::<Vec<_>>()
    );
    assert_eq!(trial.output.as_ref(), &BooleanArray::from(vec![true]));
    assert!(trial.errors.is_empty());
    trial.check_release();
}

#[test]
fn whole_invocation_failure_policy_keeps_each_demand_and_its_nominal_cause() {
    let array = list([row(0..30), row(30..60)]);
    let kernel = prepared(
        "filter",
        &array,
        FunctionValueType::new(DataType::Boolean, false),
        ExpressionEffects {
            may_raise_invocation_data: true,
            ..ExpressionEffects::PURE_VALUE
        },
    );
    let original = KernelFailure::Operational(novarocks_functions::KernelDiagnostic::new(
        "original whole body refusal",
    ));
    let mut calls = 0;
    let result = run(
        kernel,
        EvaluatedArgument::Column(&array),
        Selection::all(2),
        |batch| {
            calls += 1;
            assert_eq!(batch.parent_ordinals(), [0]);
            assert_eq!(batch.parameter_position(0, 0), Some(0));
            Err(original.clone())
        },
    );
    assert_eq!(calls, 1);
    assert_eq!(result.err().unwrap(), original);
}

struct Stop(AtomicBool);
impl KernelEvaluationControl for Stop {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        if self.0.load(Ordering::Relaxed) {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        unreachable!()
    }
}

#[test]
fn cancellation_while_a_body_request_is_live_refunds_its_actual_host() {
    let input = list([row(0..129)]);
    let kernel = prepared(
        "any_match",
        &input,
        FunctionValueType::new(DataType::Boolean, false),
        ExpressionEffects::PURE_VALUE,
    );
    let ledger = Arc::new(Ledger::default());
    let control = Stop(AtomicBool::new(false));
    let result = run_controlled(
        kernel,
        EvaluatedArgument::Column(&input),
        Selection::all(1),
        Arc::clone(&ledger),
        &control,
        |_| {
            control.0.store(true, Ordering::Relaxed);
            Ok((Arc::new(BooleanArray::from(vec![false])), vec![]))
        },
    );
    assert_eq!(result.err().unwrap(), KernelFailure::Cancelled);
    assert!(ledger.peak.load(Ordering::Relaxed) > 0);
    assert_eq!(ledger.live.load(Ordering::Relaxed), 0);
}

fn value_argument(ty: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }
}
fn physical(carrier: DataType) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(carrier, true)
}
fn logical(carrier: DataType, domain: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap()
}
fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}
fn output(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    let FunctionResultType::Scalar(output) = &binding.selected.result_type else {
        panic!("scalar result");
    };
    output
}
fn json() -> FunctionValueType {
    logical(DataType::LargeBinary, ValueLogicalType::Json)
}

fn json_item(nullable: bool) -> Arc<Field> {
    Arc::new(
        Field::new("item", DataType::LargeBinary, nullable).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_string(),
                "json".to_string(),
            )]),
        ),
    )
}

#[test]
fn transform_keeps_the_installed_lambda_and_arity_refusals_distinct() {
    let catalog = super::catalogue().metadata();
    let source = value_argument(physical(DataType::List(json_item(true))));
    let lambda = |parameters: Vec<FunctionValueType>| FunctionArgument::Lambda {
        parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
            parameters.into_boxed_slice(),
        ),
        result_type: json(),
    };
    let arguments = [source.clone(), lambda(vec![json()])];
    let control = &Control;
    let binding = catalog
        .resolve_bound_user(
            "transform",
            FunctionKind::Scalar,
            request(&arguments),
            control,
        )
        .unwrap();
    assert_eq!(
        binding.selected.overload.as_str(),
        "builtin.scalar/transform/(array(T),function(T,U))->array(U)"
    );
    let installed = catalog
        .pure_overload_declaration_observed(
            &binding.function_id,
            FunctionKind::Scalar,
            &binding.selected.overload,
            control,
        )
        .unwrap();
    assert_eq!(
        installed.implementation().abi,
        novarocks_functions::PureKernelAbi::HigherOrderV1
    );
    assert!(matches!(
        catalog.resolve_bound_user(
            "array_map",
            FunctionKind::Scalar,
            request(&arguments),
            control
        ),
        Err(FunctionBindingError::UnknownFunction)
    ));
    let wrong_arity = [source, lambda(vec![json(), json()])];
    assert!(matches!(
        catalog.resolve_bound_user(
            "transform",
            FunctionKind::Scalar,
            request(&wrong_arity),
            control
        ),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

#[test]
fn higher_order_binding_retains_generic_body_and_collection_members_at_finish() {
    let catalog = super::catalogue().metadata();
    let control = &Control;
    let input = physical(DataType::List(Arc::new(Field::new(
        "input-item",
        DataType::Int32,
        false,
    ))));
    let ordinary = value_argument(input.clone());
    let candidate = catalog
        .begin_higher_order_binding(
            "transform",
            std::slice::from_ref(&ordinary),
            1,
            &[1],
            control,
        )
        .unwrap();
    assert!(!candidate.parameter_types()[0].nullable());
    let body_type = json();
    let arguments = [
        ordinary,
        FunctionArgument::Lambda {
            parameter_types: candidate.parameter_types().clone(),
            result_type: body_type.clone(),
        },
    ];
    let bound = catalog
        .finish_higher_order_binding(&candidate, request(&arguments), control)
        .unwrap();
    assert_eq!(output(&bound).child_at(0), Some(body_type));
    assert_eq!(output(&bound).nullable(), input.nullable());
    let other = novarocks_functions::testkit::bundle_metadata(&[
        &novarocks_collection_functions::CollectionFunctions,
    ]);
    assert!(matches!(
        other.finish_higher_order_binding(&candidate, request(&arguments), control),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
    let forged = [
        arguments[0].clone(),
        FunctionArgument::Lambda {
            parameter_types: [FunctionValueType::new(DataType::Int32, true)].into(),
            result_type: json(),
        },
    ];
    assert_eq!(
        catalog.finish_higher_order_binding(&candidate, request(&forged), control),
        Err(FunctionBindingError::NoMatchingOverload),
    );
}

#[test]
fn higher_order_binding_retains_map_children_and_unknown_transformed_key() {
    let catalog = super::catalogue().metadata();
    let control = &Control;
    let input = FunctionValueType::from_legacy_declared_projection(
        DataType::Map(
            Arc::new(Field::new(
                "preserved-entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("preserved-key", DataType::Int32, false)),
                        json_item(true),
                    ]
                    .into(),
                ),
                false,
            )),
            true,
        ),
        false,
    );
    let ordinary = value_argument(input.clone());
    let candidate = catalog
        .begin_higher_order_binding(
            "transform_keys",
            std::slice::from_ref(&ordinary),
            1,
            &[2],
            control,
        )
        .unwrap();
    assert_eq!(candidate.parameter_types()[0], input.child_at(0).unwrap());
    assert_eq!(candidate.parameter_types()[1], input.child_at(1).unwrap());
    let arguments = [
        ordinary,
        FunctionArgument::Lambda {
            parameter_types: candidate.parameter_types().clone(),
            result_type: FunctionValueType::new(DataType::Null, true),
        },
    ];
    let bound = catalog
        .finish_higher_order_binding(&candidate, request(&arguments), control)
        .unwrap();
    let output = output(&bound);
    assert!(novarocks_functions::signature::has_uninhabited_map_key(
        output
    ));
    assert_eq!(output.child_at(1), input.child_at(1));
    let (DataType::Map(input_entries, _), DataType::Map(entries, sorted)) =
        (input.data_type(), output.data_type())
    else {
        panic!("Map result")
    };
    assert_eq!(entries.name(), input_entries.name());
    assert!(!sorted);
}

#[test]
fn searches_stop_on_true_even_when_the_selected_element_is_null() {
    let a = list([
        Some(vec![None, Some(99)]),
        row([1, 2, 99]),
        row([]),
        row([1]),
    ]);
    for name in ["none_match", "array_first"] {
        let kernel = prepared(
            name,
            &a,
            FunctionValueType::new(DataType::Boolean, true),
            ExpressionEffects::PURE_VALUE,
        );
        let trial = run(
            kernel,
            EvaluatedArgument::Column(&a),
            Selection::all(4),
            |batch| {
                let predicates =
                    (0..batch.parent_ordinals().len()).map(|i| match value(batch, 0, i) {
                        Some(99) => panic!("unrequested tail"),
                        Some(1) => None,
                        _ => Some(true),
                    });
                Ok((Arc::new(BooleanArray::from_iter(predicates)), vec![]))
            },
        )
        .unwrap();
        assert_eq!(trial.batches.iter().map(Vec::len).sum::<usize>(), 4);
        assert!(trial.errors.is_empty());
        if name == "array_first" {
            assert_eq!(
                trial
                    .output
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                [None, Some(2), None, None]
            );
        } else {
            assert_eq!(
                trial
                    .output
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                [Some(false), Some(false), Some(true), None]
            );
        }
        trial.check_release();
    }
}

#[test]
fn zip_with_uses_independent_offsets_typed_padding_and_sparse_parents() {
    let a = list([row([8]), row([1, 2]), row([]), row([])]);
    let b = list([row([]), row([3]), row([8, 9]), row([4])]);
    let kernel = prepared_inputs(
        "zip_with",
        &[&a, &b],
        FunctionValueType::new(DataType::Int64, true),
        ExpressionEffects::PURE_VALUE,
    );
    let mut seen = vec![];
    let trial = run_inputs(
        kernel,
        &[EvaluatedArgument::Column(&a), EvaluatedArgument::Column(&b)],
        Selection::try_sparse(4, &[1, 3]).unwrap(),
        Arc::new(Ledger::default()),
        &Control,
        |batch| {
            let mut out = vec![];
            for (i, &parent) in batch.parent_ordinals().iter().enumerate() {
                let l = value(batch, 0, i);
                let r = value(batch, 1, i);
                seen.push((parent, l, r));
                out.push(l.or(r));
            }
            Ok((Arc::new(Int64Array::from(out)), vec![]))
        },
    )
    .unwrap();
    assert_eq!(
        seen,
        [
            (0, Some(1), Some(3)),
            (0, Some(2), None),
            (1, None, Some(4))
        ]
    );
    assert_eq!(
        trial.output.as_ref(),
        list([row([1, 2]), row([4])]).as_ref()
    );
    trial.check_release();
}

#[test]
fn map_zip_with_marks_a_null_value_as_found_and_visits_right_only_keys_once() {
    let a = source_map();
    let b = source_map();
    let kernel = prepared_inputs(
        "map_zip_with",
        &[&a, &b],
        FunctionValueType::new(DataType::Int64, true),
        ExpressionEffects::PURE_VALUE,
    );
    let mut seen = vec![];
    let trial = run_inputs(
        kernel,
        &[
            EvaluatedArgument::Column(&a),
            EvaluatedArgument::Scalar(&b.slice(0, 1)),
        ],
        Selection::all(3),
        Arc::new(Ledger::default()),
        &Control,
        |batch| {
            let parent = batch.parent_ordinals()[0];
            let l = value(batch, 1, 0);
            let r = value(batch, 2, 0);
            seen.push((parent, value(batch, 0, 0).unwrap(), l, r));
            Ok((Arc::new(Int64Array::from(vec![l.or(r)])), vec![]))
        },
    )
    .unwrap();
    assert_eq!(
        seen,
        [
            (0, 1, Some(10), Some(10)),
            (0, 2, None, None),
            (0, 3, Some(30), Some(30)),
            (2, 1, None, Some(10)),
            (2, 2, None, None),
            (2, 3, None, Some(30))
        ]
    );
    assert!(trial.errors.is_empty());
    trial.check_release();
}

#[test]
fn map_zip_with_reports_only_the_first_required_probe_or_callback_error() {
    let uncertain = Some(vec![Some(1), None]);
    let a = super::access::map(
        list([
            uncertain.clone(),
            row([0]),
            uncertain.clone(),
            uncertain.clone(),
        ]),
        Arc::new(Int64Array::from(vec![2, 1, 2, 2])),
        vec![0, 1, 3, 4],
        None,
    );
    let b = super::access::map(
        list([uncertain.clone(), uncertain]),
        Arc::new(Int64Array::from(vec![2, 2])),
        vec![0, 1, 2, 2],
        None,
    );
    for fail_body in [false, true] {
        let kernel = prepared_inputs(
            "map_zip_with",
            &[&a, &b],
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects {
                may_raise_row_error: fail_body,
                ..ExpressionEffects::PURE_VALUE
            },
        );
        let mut calls = Vec::new();
        let trial = run_inputs(
            kernel,
            &[EvaluatedArgument::Column(&a), EvaluatedArgument::Column(&b)],
            Selection::all(3),
            Arc::new(Ledger::default()),
            &Control,
            |batch| {
                let parent = batch.parent_ordinals()[0];
                calls.push(parent);
                assert_eq!(value(batch, 2, 0), None);
                let errors = if fail_body && parent == 1 {
                    vec![RowDataError::with_reason(
                        0,
                        DataFailureReason::DivisionByZero,
                        "first callback failed",
                    )]
                } else {
                    vec![]
                };
                let result = if errors.is_empty() {
                    value(batch, 1, 0)
                } else {
                    None
                };
                Ok((Arc::new(Int64Array::from(vec![result])), errors))
            },
        )
        .unwrap();
        assert_eq!(calls, [1, 2]);
        let indeterminate = DataFailureReason::Domain(
            novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE,
        );
        assert_eq!(trial.errors.len(), 2);
        assert_eq!(trial.errors[0].selected_ordinal(), 0);
        assert_eq!(trial.errors[0].reason(), indeterminate);
        assert_eq!(trial.errors[1].selected_ordinal(), 1);
        assert_eq!(
            trial.errors[1].reason(),
            if fail_body {
                DataFailureReason::DivisionByZero
            } else {
                indeterminate
            }
        );
        let output = trial.output.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(output.value_offsets(), [0, 0, 0, 1]);
        trial.check_release();
    }
}

#[test]
fn map_zip_with_probes_only_occupied_slots_before_invoking_the_body() {
    // The sole right key [NULL] occupies slot 0. [1] starts in slot 1,
    // [2] in slot 0. Compare the entire key before deciding UNKNOWN.
    let left = super::access::map(
        list([row([1]), row([2]), row([2, 1]), row([1])]),
        Arc::new(Int64Array::from(vec![2; 4])),
        vec![0, 1, 2, 3, 4],
        None,
    );
    let right = super::access::map(
        list([
            Some(vec![None]),
            Some(vec![None]),
            Some(vec![None, Some(0)]),
        ]),
        Arc::new(Int64Array::from(vec![3; 3])),
        vec![0, 1, 2, 3, 3],
        None,
    );
    let kernel = prepared_inputs(
        "map_zip_with",
        &[&left, &right],
        FunctionValueType::new(DataType::Int64, true),
        ExpressionEffects::PURE_VALUE,
    );
    let mut calls = vec![];
    let result = run_inputs(
        kernel,
        &[
            EvaluatedArgument::Column(&left),
            EvaluatedArgument::Column(&right),
        ],
        Selection::all(4),
        Arc::new(Ledger::default()),
        &Control,
        |batch| {
            calls.push(batch.parent_ordinals()[0]);
            Ok((
                Arc::new(Int64Array::from(vec![
                    value(batch, 1, 0).or(value(batch, 2, 0)),
                ])),
                vec![],
            ))
        },
    )
    .unwrap();
    assert_eq!(calls, [0, 0, 2, 2, 3]);
    assert_eq!(result.errors.len(), 1);
    assert_eq!(result.errors[0].selected_ordinal(), 1);
    assert_eq!(
        result.errors[0].reason(),
        DataFailureReason::Domain(novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE)
    );
    let map = result.output.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(map.value_offsets(), [0, 2, 2, 4, 5]);
    result.check_release();
}

#[test]
fn map_zip_with_releases_nominal_key_scratch_and_index_on_cancellation() {
    use arrow_array::LargeBinaryArray;
    use novarocks_functions::json_value;
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};
    let json = json_value::parse("1", &mut super::relation::JsonInput).unwrap();
    for (logical, bytes) in [
        (ValueLogicalType::Json, json.as_slice()),
        (ValueLogicalType::Variant, &[4, 0, 0, 0, 1, 0, 0, 4][..]),
    ] {
        let keys = Arc::new(LargeBinaryArray::from(vec![bytes]));
        let map = super::access::map(keys, Arc::new(Int64Array::from(vec![1])), vec![0, 1], None);
        let storage = ValueTypeStorageLifetime::pure();
        let key = FunctionValueType::try_with_logical_type(DataType::LargeBinary, false, logical)
            .unwrap();
        let result_ty = FunctionValueType::new(DataType::Int64, true);
        let kind = ValueKind::Map {
            key: key.value_type().clone(),
            value: result_ty.value_type().clone(),
        };
        let input = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
            ValueLayout::try_new(map.data_type(), storage).unwrap(),
        )
        .unwrap();
        let kernel = prepared_types(
            "map_zip_with",
            &[input.clone(), input],
            result_ty,
            ExpressionEffects::PURE_VALUE,
        );
        let ledger = Arc::new(Ledger::default());
        let control = Stop(AtomicBool::new(false));
        let result = run_inputs(
            kernel,
            &[
                EvaluatedArgument::Column(&map),
                EvaluatedArgument::Column(&map),
            ],
            Selection::all(1),
            ledger.clone(),
            &control,
            |batch| {
                assert_eq!((value(batch, 1, 0), value(batch, 2, 0)), (Some(1), Some(1)));
                control.0.store(true, Ordering::Relaxed);
                Ok((Arc::new(Int64Array::from(vec![2])), vec![]))
            },
        );
        assert_eq!(result.err().unwrap(), KernelFailure::Cancelled);
        assert!(ledger.peak.load(Ordering::Relaxed) > 0);
        assert_eq!(ledger.live.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn reduce_orders_state_requests_and_stops_only_the_failing_parent() {
    let arrays = list([
        None,
        row([]),
        Some(vec![Some(1), None, Some(2)]),
        row([0, 9]),
        row([]),
        row([2]),
    ]);
    let seeds: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(8),
        None,
        None,
        Some(3),
        Some(-1),
        Some(4),
    ]));
    let kernel = prepared_inputs(
        "reduce",
        &[&arrays, &seeds],
        FunctionValueType::new(DataType::Int64, true),
        ExpressionEffects {
            may_raise_row_error: true,
            ..ExpressionEffects::PURE_VALUE
        },
    );
    let mut trace = vec![];
    let mut previous = None::<std::sync::Weak<dyn Array>>;
    let trial = run_inputs(
        kernel,
        &[
            EvaluatedArgument::Column(&arrays),
            EvaluatedArgument::Column(&seeds),
        ],
        Selection::all(6),
        Arc::new(Ledger::default()),
        &Control,
        |batch| {
            let parent = batch.parent_ordinals()[0];
            assert_eq!(batch.parent_ordinals().len(), 1);
            let state = value(batch, 0, 0);
            let update = batch.parameter_sources().len() == 2;
            trace.push((parent, update, state));
            if let Some(weak) = previous.take() {
                assert!(weak.upgrade().is_none(), "old state retained");
            }
            let mut errors = vec![];
            let output = if update {
                let element = value(batch, 1, 0);
                if element == Some(0) {
                    errors.push(RowDataError::with_reason(
                        0,
                        DataFailureReason::DivisionByZero,
                        "update failed",
                    ));
                    None
                } else {
                    element.map(|x| state.unwrap_or(0) * 10 + x)
                }
            } else if state == Some(-1) {
                errors.push(RowDataError::with_reason(
                    0,
                    DataFailureReason::DivisionByZero,
                    "result failed",
                ));
                None
            } else {
                Some(state.unwrap_or(7))
            };
            if update && parent == 2 && state == Some(1) {
                previous = Some(Arc::downgrade(&batch.parameter_sources()[0]));
            }
            Ok((Arc::new(Int64Array::from(vec![output])), errors))
        },
    )
    .unwrap();
    assert_eq!(
        trace,
        [
            (1, false, None),
            (2, true, None),
            (2, true, Some(1)),
            (2, true, None),
            (2, false, Some(2)),
            (3, true, Some(3)),
            (4, false, Some(-1)),
            (5, true, Some(4)),
            (5, false, Some(42))
        ]
    );
    assert_eq!(
        trial
            .errors
            .iter()
            .map(|e| e.selected_ordinal())
            .collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(
        trial
            .output
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [None, Some(7), Some(2), None, None, Some(42)]
    );
    trial.check_release();
}

#[test]
fn reduce_releases_live_state_on_cancellation_and_host_refusal() {
    const BODY_BYTES: usize = 16_777_317;
    let array = list([row([1, 2, 3])]);
    let seed: ArrayRef = Arc::new(Int64Array::from(vec![0]));
    for cancel in [false, true] {
        let ledger = Arc::new(Ledger {
            refuse_opaque_bytes: Some(BODY_BYTES),
            ..Ledger::default()
        });
        let control = Stop(AtomicBool::new(false));
        let host = OpaqueRetainedCharge::try_new(ledger.clone()).unwrap();
        let kernel = prepared_inputs(
            "reduce",
            &[&array, &seed],
            FunctionValueType::new(DataType::Int64, true),
            ExpressionEffects::PURE_VALUE,
        );
        let mut visited = vec![];
        let mut live = None;
        let result = run_inputs(
            kernel,
            &[
                EvaluatedArgument::Column(&array),
                EvaluatedArgument::Column(&seed),
            ],
            Selection::all(1),
            ledger.clone(),
            &control,
            |batch| {
                let element = value(batch, 1, 0).unwrap();
                visited.push(element);
                if element == 2 {
                    live = Some(Arc::downgrade(&batch.parameter_sources()[0]));
                    if cancel {
                        control.0.store(true, Ordering::Relaxed);
                    } else {
                        let _reservation = host.reserve_operation(BODY_BYTES)?;
                    }
                }
                Ok((Arc::new(Int64Array::from(vec![element])), vec![]))
            },
        );
        assert_eq!(
            result.err().unwrap(),
            if cancel {
                KernelFailure::Cancelled
            } else {
                KernelFailure::ResourceExhausted
            }
        );
        assert_eq!(visited, [1, 2]);
        assert!(live.unwrap().upgrade().is_none());
        assert_eq!(
            ledger.refusals.load(Ordering::Relaxed),
            usize::from(!cancel)
        );
        assert_eq!(ledger.live.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn reduce_feeds_each_completed_state_into_the_next_request() {
    let array = list([row([1, 2, 3])]);
    let seed: ArrayRef = Arc::new(Int64Array::from(vec![0]));
    let kernel = prepared_inputs(
        "reduce",
        &[&array, &seed],
        FunctionValueType::new(DataType::Int64, true),
        ExpressionEffects::PURE_VALUE,
    );
    let mut trace = Vec::new();
    let trial = run_inputs(
        kernel,
        &[
            EvaluatedArgument::Column(&array),
            EvaluatedArgument::Column(&seed),
        ],
        Selection::all(1),
        Arc::new(Ledger::default()),
        &Control,
        |batch| {
            let state = value(batch, 0, 0).unwrap();
            let next = match batch.parameter_sources().len() {
                2 => state * 10 + value(batch, 1, 0).unwrap(),
                1 => state + 3,
                _ => panic!("unexpected callback shape"),
            };
            trace.push((batch.parameter_sources().len(), next));
            Ok((Arc::new(Int64Array::from(vec![next])), vec![]))
        },
    )
    .unwrap();
    assert_eq!(trace, [(2, 1), (2, 12), (2, 123), (1, 126)]);
    assert_eq!(trial.output.as_ref(), &Int64Array::from(vec![126]));
    trial.check_release();
}
