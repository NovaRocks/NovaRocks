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
    sync::Arc,
    sync::atomic::{AtomicUsize, Ordering},
};

use arrow_array::{Array, ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    AggregateStateAllocator, CanonicalConstantView, ConstantPolicy, ConstantPool,
    DataFailureReason, EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument,
    FunctionBindingRequest, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelDiagnostic, KernelFailure, PreparedPureKernel,
    PreparedScalarKernel, PureEngineFunctionCatalog, PureImplementationId, RowDataError,
    ScalarCallContract, ScalarEvaluationInstance, ScalarResourceError, SelectedValues, Selection,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
        row::{
            BigInt, Decimal128, Double, Integer, RowFailure, RowFunction, RowKernelFactory,
            RowResult, RowWork, StatefulRowFunction, Uuid, ValueRef, ValueWriter, Variadic,
            VariadicValues,
        },
    },
    testkit::{CallBinding, CallCase, CountingAllocator},
};
use novarocks_scalar_types::CompilePhase;

use super::scalar_rows::Control;

mod domains;
mod json;
mod nested_fields;
mod nested_input;
mod nested_output;

pub(super) fn catalogue(
    signature: Signature,
    null_behavior: FunctionNullBehavior,
    row_error: FunctionIntrinsicRowError,
    body: impl RowFunction,
) -> PureEngineFunctionCatalog {
    factory_catalogue(
        signature,
        null_behavior,
        row_error,
        FunctionInstanceState::None,
        RowKernelFactory::new(body),
        None,
    )
}

pub(super) fn text_catalogue(
    null_behavior: FunctionNullBehavior,
    row_error: FunctionIntrinsicRowError,
    body: impl RowFunction,
) -> PureEngineFunctionCatalog {
    // This fixture explicitly requests the input layout, including offsets.
    factory_catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Utf8),
        null_behavior,
        row_error,
        FunctionInstanceState::None,
        RowKernelFactory::new(body),
        Some(|_, _, _| {
            Ok(novarocks_functions::authoring::ScalarResultType::Argument {
                index: 0,
                nullable: true,
            })
        }),
    )
}

fn factory_catalogue(
    signature: Signature,
    null_behavior: FunctionNullBehavior,
    row_error: FunctionIntrinsicRowError,
    instance_state: FunctionInstanceState,
    factory: RowKernelFactory,
    result_type: Option<novarocks_functions::authoring::ResultTypeHook>,
) -> PureEngineFunctionCatalog {
    let stateful = instance_state == FunctionInstanceState::ScalarInstance;
    let effects = FunctionEffectDeclaration {
        value_stability: if stateful {
            FunctionVolatility::Volatile
        } else {
            FunctionVolatility::Immutable
        },
        own_row_error: row_error,
        failure_behavior: FunctionFailureBehavior::Propagate,
        argument_control: ArgumentControl::OrderedNull,
        null_behavior,
        instance_state,
        observable_effects: ObservableEffects {
            rng_sampling: stateful,
            ..ObservableEffects::NONE
        },
        environment_dependencies: Box::new([]),
    };
    let part = ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name: "test_row_body",
            visibility: FunctionVisibility::Public,
            description: "",
        },
        overloads: vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature,
            effects,
            implementation_id: PureImplementationId::try_new("test/row-body/v1").unwrap(),
            support_version: "test-v1",
            result_type,
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(factory),
        }],
    };
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register_partial_scalar("test row adapter", part)
        .unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap()
}

pub(super) fn instantiate(
    catalogue: &PureEngineFunctionCatalog,
    types: &[FunctionValueType],
    host: Option<Arc<dyn AggregateStateAllocator>>,
) -> ScalarEvaluationInstance {
    ScalarEvaluationInstance::instantiate_with_allocator(prepare(catalogue, types), host).unwrap()
}

fn prepare(
    catalogue: &PureEngineFunctionCatalog,
    types: &[FunctionValueType],
) -> Arc<dyn PreparedScalarKernel> {
    let arguments = types
        .iter()
        .cloned()
        .map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
        .collect::<Vec<_>>();
    let name = "test_row_body";
    let call = CallCase::scalar(name, catalogue, CallBinding::User(name), &arguments);
    let bound = call.bind(&Control).unwrap();
    let prepared = call.prepare_fresh(&bound, &Control).unwrap();
    let PreparedPureKernel::Scalar(prepared) = prepared.into_prepared() else {
        panic!("expected an exact scalar preparation");
    };
    prepared
}

struct Pair(Arc<AtomicUsize>);

impl RowFunction for Pair {
    type Inputs = (Double, Double);
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (left, right): (Option<f64>, Option<f64>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(RowResult::Value(
            left.unwrap_or(-1.0) * 100.0 + right.unwrap_or(-2.0),
        ))
    }
}

fn doubles(values: impl IntoIterator<Item = Option<f64>>) -> ArrayRef {
    Arc::new(Float64Array::from_iter(values))
}

fn as_doubles(rows: &SelectedValues<'_>) -> Vec<Option<f64>> {
    assert!(rows.errors().is_empty());
    rows.values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .iter()
        .collect()
}

fn pair_catalog(
    null_behavior: FunctionNullBehavior,
    calls: &Arc<AtomicUsize>,
) -> PureEngineFunctionCatalog {
    catalogue(
        Signature::new(
            vec![TypeSpec::Float64, TypeSpec::Float64],
            TypeSpec::Float64,
        ),
        null_behavior,
        FunctionIntrinsicRowError::NoRowError,
        Pair(Arc::clone(calls)),
    )
}

#[test]
fn five_coordinates_share_one_sparse_selection_and_preserve_empty_selection() {
    let calls = Arc::new(AtomicUsize::new(0));
    let catalog = pair_catalog(FunctionNullBehavior::Strict, &calls);
    let ty = FunctionValueType::new(DataType::Float64, true);
    let mut program = instantiate(&catalog, &[ty.clone(), ty.clone()], None);
    let selection = Selection::try_sparse(5, &[1, 4]).unwrap();
    let left = doubles([Some(10.0), Some(11.0), Some(12.0), Some(13.0), Some(14.0)]);
    let right = doubles([Some(5.0), Some(9.0)]);
    let compact = SelectedValues::try_new(
        selection,
        right.data_type(),
        Arc::clone(&right),
        Box::new([]),
    )
    .unwrap();
    let scalar = doubles([Some(7.0)]);
    let pool = constant_pool(&ty);
    let constant = pool.value(1).unwrap();
    let canonical = doubles([Some(99.0), Some(4.0)]);
    let view = CanonicalConstantView::from_authored_projection(&constant, &canonical);

    for (left, expected) in [
        (
            EvaluatedArgument::Column(&left),
            vec![Some(1105.0), Some(1409.0)],
        ),
        (
            EvaluatedArgument::Scalar(&scalar),
            vec![Some(705.0), Some(709.0)],
        ),
        (
            EvaluatedArgument::Constant(&constant),
            vec![Some(405.0), Some(409.0)],
        ),
        (
            EvaluatedArgument::ConstantView(view),
            vec![Some(405.0), Some(409.0)],
        ),
    ] {
        let args = [left, EvaluatedArgument::SelectedColumn(&compact)];
        assert_eq!(
            as_doubles(&program.evaluate(selection, &args, &Control).unwrap()),
            expected
        );
    }
    let empty = Selection::try_sparse(5, &[]).unwrap();
    let args = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Scalar(&scalar),
    ];
    assert!(as_doubles(&program.evaluate(empty, &args, &Control).unwrap()).is_empty());
    assert_eq!(calls.load(Ordering::Relaxed), 8);
}

#[test]
fn null_policies_choose_exactly_which_rows_reach_the_body() {
    let values = doubles([Some(1.0), None, Some(2.0), None]);
    let other = doubles([Some(8.0), Some(9.0), None, None]);
    let ty = FunctionValueType::new(DataType::Float64, true);
    let args = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&other),
    ];
    for (policy, expected, count) in [
        (
            FunctionNullBehavior::Strict,
            vec![Some(108.0), None, None, None],
            1,
        ),
        (
            FunctionNullBehavior::StrictPositions(Box::new([0])),
            vec![Some(108.0), None, Some(198.0), None],
            2,
        ),
        (
            FunctionNullBehavior::CalledOnNull,
            vec![Some(108.0), Some(-91.0), Some(198.0), Some(-102.0)],
            4,
        ),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let catalog = pair_catalog(policy, &calls);
        let mut program = instantiate(&catalog, &[ty.clone(), ty.clone()], None);
        let actual = program
            .evaluate(Selection::all(4), &args, &Control)
            .unwrap();
        assert_eq!(as_doubles(&actual), expected);
        assert_eq!(calls.load(Ordering::Relaxed), count);
    }
}

struct DecimalIdentity;

impl RowFunction for DecimalIdentity {
    type Inputs = Decimal128;
    type Output = Decimal128;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<i128>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        Ok(value.map_or(RowResult::Null, RowResult::Value))
    }
}

#[test]
fn decimal_result_retains_the_selected_precision_and_scale() {
    let catalog = catalogue(
        Signature::new(
            vec![TypeSpec::Decimal128Of("T")],
            TypeSpec::Decimal128Of("T"),
        ),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        DecimalIdentity,
    );
    let actual: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(-123), None, Some(456)])
            .with_precision_and_scale(14, 3)
            .unwrap(),
    );
    let ty = FunctionValueType::new(DataType::Decimal128(14, 3), true);
    let mut program = instantiate(&catalog, std::slice::from_ref(&ty), None);
    let args = [EvaluatedArgument::Column(&actual)];
    let result = program
        .evaluate(Selection::all(3), &args, &Control)
        .unwrap();
    assert_eq!(program.contract().result_type(), &ty);
    assert_eq!(result.values().data_type(), &DataType::Decimal128(14, 3));
    assert_eq!(result.values().to_data(), actual.to_data());
}

struct TemporalIdentity;

impl RowFunction for TemporalIdentity {
    type Inputs = novarocks_functions::authoring::row::Temporal;
    type Output = novarocks_functions::authoring::row::Temporal;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<novarocks_scalar_types::TemporalValue>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<novarocks_scalar_types::TemporalValue>, RowFailure> {
        Ok(value.map_or(RowResult::Null, RowResult::Value))
    }
}

#[test]
fn wide_zoned_timestamp_keeps_the_complete_logical_type_and_carrier() {
    use arrow_array::builder::FixedSizeBinaryBuilder;
    use novarocks_scalar_types::{
        TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
        TimeZoneKey, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let storage = ValueTypeStorageLifetime::pure();
    let value_type =
        ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&temporal.carrier(), storage).unwrap();
    let ty = FunctionValueType::try_from_value(value_type, layout).unwrap();
    let fixed = TypeSpec::TimestampWithTimeZone("p");
    let catalog = catalogue(
        Signature::new(vec![fixed.clone()], fixed),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        TemporalIdentity,
    );
    let value = TemporalValue::TimestampWithTimeZone {
        instant: TemporalMicros::from_picos(-123_456_789).unwrap(),
        zone: TimeZoneKey::UTC,
    };
    let TemporalCarrier::ZonedTimestamp(raw) = value.to_carrier(temporal).unwrap() else {
        panic!("expected an exact zoned timestamp carrier")
    };
    let mut array = FixedSizeBinaryBuilder::new(raw.len() as i32);
    array.append_value(raw).unwrap();
    array.append_null();
    let actual: ArrayRef = Arc::new(array.finish());
    let mut program = instantiate(&catalog, std::slice::from_ref(&ty), None);
    let args = [EvaluatedArgument::Column(&actual)];
    let result = program
        .evaluate(Selection::all(2), &args, &Control)
        .unwrap();
    assert_eq!(program.contract().result_type(), &ty);
    assert_eq!(result.values().to_data(), actual.to_data());
}

fn constant_pool(ty: &FunctionValueType) -> ConstantPool {
    typed_pool(ty, doubles([Some(99.0), Some(4.0)]))
}

fn typed_pool(ty: &FunctionValueType, pool_array: ArrayRef) -> ConstantPool {
    let field = Arc::new(ty.try_to_field("row constant").unwrap());
    ConstantPool::try_new(
        field,
        ty.clone(),
        pool_array.to_data(),
        ConstantPolicy {
            max_rows: 2,
            max_array_nodes: 1,
            max_logical_elements: 2,
            max_retained_buffer_bytes: 64,
            max_type_depth: 4,
            max_type_nodes: 4,
            max_dictionary_depth: 0,
            max_metadata_bytes: 256,
            max_library_validation_work: 65_536,
            max_library_validation_bytes: 8_192,
        },
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}

struct Counter;

impl StatefulRowFunction for Counter {
    type Inputs = (BigInt, Integer);
    type Output = BigInt;
    type State = ();
    type Instance = i64;

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        counter: &mut i64,
        (value, _): (Option<i64>, Option<i32>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        *counter += 1;
        match value.unwrap() {
            -1 => Err(RowFailure::Data(RowDataError::with_static_reason(
                0,
                DataFailureReason::InvalidValue,
                "invalid input",
            ))),
            -2 => Err(KernelFailure::Operational(KernelDiagnostic::new("instance failure")).into()),
            _ => Ok(RowResult::Value(*counter)),
        }
    }
}

fn counter_catalogue() -> PureEngineFunctionCatalog {
    factory_catalogue(
        Signature::new(vec![TypeSpec::Int64, TypeSpec::Int32], TypeSpec::Int64),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        FunctionInstanceState::ScalarInstance,
        RowKernelFactory::stateful(Counter),
        None,
    )
}

#[test]
fn counter_follows_demand_across_batches_and_latches_only_its_own_fatal_failure() {
    let catalog = counter_catalogue();
    let ty = FunctionValueType::new(DataType::Int64, true);
    let count = FunctionValueType::new(DataType::Int32, false);
    let kernel = prepare(&catalog, &[ty, count]);
    let mut first = ScalarEvaluationInstance::instantiate(Arc::clone(&kernel)).unwrap();
    let mut second = ScalarEvaluationInstance::instantiate(kernel).unwrap();
    let retained = first.retained_bytes().unwrap();
    assert_eq!(retained, first.retained_upper_bound());
    assert!(!first.permits_selected_row_reuse());
    assert!(!first.supports_scalar_broadcast(0));
    assert!(!first.supports_scalar_broadcast(1));

    let values: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(-2),
        Some(7),
        None,
        Some(-1),
        Some(4),
    ]));
    let times: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let args = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Scalar(&times),
    ];
    let empty = Selection::try_sparse(5, &[]).unwrap();
    let selection = Selection::try_sparse(5, &[1, 2, 3, 4]).unwrap();

    // Rejected preflight never enters the instance. Arity mismatch remains
    // owned by the wrapper, including the overflow case with no arguments.
    let profile = first.invocation_resource_profile().unwrap();
    for wrong in [[args[1], args[1]], [args[0], args[0]]] {
        assert!(matches!(
            profile.requests_for(selection, &wrong),
            Err(ScalarResourceError::Invariant(_))
        ));
    }
    assert_eq!(
        profile.requests_for(selection, &args[..1]),
        profile.requests(4)
    );
    assert_eq!(
        profile.requests_for(Selection::all(usize::MAX), &[]),
        Err(ScalarResourceError::Arithmetic)
    );
    assert_eq!(profile.requests_for(selection, &args), profile.requests(4));
    assert!(
        first
            .evaluate(empty, &args, &Control)
            .unwrap()
            .values()
            .is_empty()
    );
    let outputs = |rows: &SelectedValues<'_>| {
        rows.values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>()
    };
    let result = first.evaluate(selection, &args, &Control).unwrap();
    assert_eq!(outputs(&result), [Some(1), None, None, Some(3)]);
    let [error] = result.errors() else {
        panic!("one failed row")
    };
    assert_eq!(error.selected_ordinal(), 2);
    assert_eq!(error.message(), "invalid input");

    let same: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let repeated = [EvaluatedArgument::Scalar(&same), args[1]];
    assert_eq!(
        outputs(
            &first
                .evaluate(Selection::all(2), &repeated, &Control)
                .unwrap()
        ),
        [Some(4), Some(5)]
    );
    assert_eq!(
        outputs(
            &second
                .evaluate(Selection::all(1), &repeated, &Control)
                .unwrap()
        ),
        [Some(1)]
    );
    assert_eq!(retained, first.retained_bytes().unwrap());

    let fatal: ArrayRef = Arc::new(Int64Array::from(vec![7, -2, 7]));
    let fatal = [EvaluatedArgument::Column(&fatal), args[1]];
    assert!(matches!(
        first.evaluate(Selection::all(3), &fatal, &Control),
        Err(KernelFailure::Operational(_))
    ));
    assert!(matches!(
        first.evaluate(selection, &args, &Control),
        Err(KernelFailure::InstanceFailed)
    ));
    assert_eq!(
        outputs(
            &second
                .evaluate(Selection::all(2), &repeated, &Control)
                .unwrap()
        ),
        [Some(2), Some(3)]
    );
}

struct Pick(usize);

impl RowFunction for Pick {
    type Inputs = Variadic<ValueRef>;
    type Output = ValueRef;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: VariadicValues<'batch, 'row, 'control>,
        out: &mut ValueWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut null = false;
        for value in values.iter() {
            null |= value?.is_null();
        }
        let value = values.iter().nth(self.0).unwrap()?;
        if value.is_null() {
            return Ok(RowResult::Null);
        }
        out.select(value)?;
        if null {
            return Err(RowFailure::Data(RowDataError::new(0, "discard selection")));
        }
        Ok(RowResult::Value(()))
    }
}

fn pick_catalogue(slot: usize) -> PureEngineFunctionCatalog {
    catalogue(
        Signature::variadic(vec![TypeSpec::Float64], TypeSpec::Float64),
        FunctionNullBehavior::CalledOnNull,
        FunctionIntrinsicRowError::MayRaise,
        Pick(slot),
    )
}

#[test]
fn whole_value_output_uses_original_compact_and_constant_positions_and_discards_failed_choices() {
    let selection = Selection::try_sparse(6, &[1, 4, 5]).unwrap();
    let ty = FunctionValueType::new(DataType::Float64, true);
    let pool = constant_pool(&ty);
    let constant = pool.value(1).unwrap();
    let left = doubles([None, Some(1.0), None, None, Some(9.0), None]);
    let compact = SelectedValues::try_new(
        selection,
        &DataType::Float64,
        doubles([Some(2.0), Some(7.0), Some(3.0)]),
        Box::new([]),
    )
    .unwrap();
    let args = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::SelectedColumn(&compact),
        EvaluatedArgument::Constant(&constant),
    ];
    for (slot, expected) in [[1.0, 9.0], [2.0, 7.0], [4.0, 4.0]].into_iter().enumerate() {
        let catalog = pick_catalogue(slot);
        let types = vec![ty.clone(); 3];
        let mut instance = instantiate(&catalog, &types, None);
        let result = instance.evaluate(selection, &args, &Control).unwrap();
        let values = result
            .values()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some(expected[0]), Some(expected[1]), None]
        );
        if slot == 0 {
            assert!(result.errors().is_empty());
        } else {
            let [error] = result.errors() else {
                panic!("one failed selection")
            };
            assert_eq!(error.selected_ordinal(), 2);
            assert_eq!(error.message(), "discard selection");
        }
    }
}

#[test]
fn variadic_work_and_output_construction_stop_at_each_observed_refusal() {
    use novarocks_functions::testkit::{EvaluationRecorder, Injection};
    let catalog = pick_catalogue(1);
    let types = vec![FunctionValueType::new(DataType::Float64, true); 3];
    let kernel = prepare(&catalog, &types);
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let array = doubles([Some(7.0), Some(8.0)]);
    let args = [EvaluatedArgument::Column(&array); 3];
    let execute = |injection| {
        let control = EvaluationRecorder::new(false, injection);
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            Arc::clone(&kernel),
            Some(host.clone()),
        )
        .unwrap();
        let result = instance.evaluate(Selection::all(2), &args, &control);
        (result, control.snapshot())
    };
    let (result, trace) = execute(None);
    assert_eq!(as_doubles(&result.unwrap()), [Some(7.0), Some(8.0)]);
    assert!(trace.violation.is_none());
    assert!(host.reservation_totals().0 > 0);
    for position in trace.injectable_positions() {
        let (result, stopped) = execute(Some(Injection {
            position,
            cause: KernelFailure::Cancelled,
        }));
        assert!(matches!(result, Err(KernelFailure::Cancelled)));
        assert!(stopped.violation.is_none(), "{position}: {stopped:?}");
        assert!(
            stopped.matches_prefix(trace.prefix_at(position).unwrap()),
            "{position}: {stopped:?}"
        );
        assert_eq!(host.outstanding(), 0);
    }
}

struct UuidIdentity;

impl RowFunction for UuidIdentity {
    type Inputs = Uuid;
    type Output = Uuid;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<[u8; 16]>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<[u8; 16]>, RowFailure> {
        Ok(value.map_or(RowResult::Null, RowResult::Value))
    }
}

#[test]
fn uuid_retains_its_domain_width_and_nullable_bitmap_after_preflight() {
    use arrow_array::builder::FixedSizeBinaryBuilder;
    use novarocks_functions::opaque_memory::OpaqueAllocationHost;
    use novarocks_scalar_types::ValueLogicalType;
    let ty = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::Uuid,
    )
    .unwrap();
    let catalogue = catalogue(
        Signature::new(vec![TypeSpec::Uuid], TypeSpec::Uuid),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        UuidIdentity,
    );
    let mut instance = instantiate(&catalogue, std::slice::from_ref(&ty), None);
    assert_eq!(instance.contract().result_type(), &ty);
    let mut bytes = FixedSizeBinaryBuilder::with_capacity(3, 16);
    bytes.append_value([0x42; 16]).unwrap();
    bytes.append_null();
    bytes.append_value([0x66; 16]).unwrap();
    let actual: ArrayRef = Arc::new(bytes.finish());
    let args = [EvaluatedArgument::Column(&actual)];
    let selection = Selection::all(3);
    let profile = instance.invocation_resource_profile().unwrap();
    let request = profile.requests_for(selection, &args).unwrap();
    assert!(request.bytes() > 16 * 3);
    let insufficient = CountingAllocator::new(request.bytes() - 1);
    assert!(matches!(
        insufficient.reserve_opaque(request.bytes()),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(insufficient.outstanding(), 0);
    let budget = CountingAllocator::new(request.bytes());
    budget.reserve_opaque(request.bytes()).unwrap();
    let result = instance.evaluate(selection, &args, &Control).unwrap();
    assert_eq!(result.values().to_data(), actual.to_data());
    drop(result);
    budget.release_opaque(request.bytes());
    assert_eq!(budget.outstanding(), 0);
}

#[test]
fn uuid_reader_and_writer_refuse_other_16_byte_domains_during_preparation() {
    use novarocks_scalar_types::ValueLogicalType;
    for (argument, result) in [
        (ValueLogicalType::LargeInt, TypeSpec::Uuid),
        (ValueLogicalType::Uuid, TypeSpec::LargeInt),
    ] {
        let input = if argument == ValueLogicalType::Uuid {
            TypeSpec::Uuid
        } else {
            TypeSpec::LargeInt
        };
        let catalogue = catalogue(
            Signature::new(vec![input], result),
            FunctionNullBehavior::Strict,
            FunctionIntrinsicRowError::NoRowError,
            UuidIdentity,
        );
        let ty =
            FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), true, argument)
                .unwrap();
        let arguments = [FunctionArgument::Value {
            value_type: ty,
            constant: None,
        }];
        let name = "test_row_body";
        let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
        let bound = call.bind(&Control).unwrap();
        assert!(call.prepare_fresh(&bound, &Control).is_err());
    }
}

#[test]
fn decimal_precision_is_checked_at_the_demanded_positions_only() {
    let catalog = catalogue(
        Signature::new(
            vec![TypeSpec::Decimal128Of("T")],
            TypeSpec::Decimal128Of("T"),
        ),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        DecimalIdentity,
    );
    let values: ArrayRef = Arc::new(
        Decimal128Array::from(vec![100, 99])
            .with_precision_and_scale(2, 0)
            .unwrap(),
    );
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Decimal128(2, 0), false)],
        None,
    );
    let args = [EvaluatedArgument::Column(&values)];
    let good = instance
        .evaluate(Selection::try_sparse(2, &[1]).unwrap(), &args, &Control)
        .unwrap();
    assert_eq!(
        good.values()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        99
    );
    assert!(matches!(
        instance.evaluate(Selection::all(2), &args, &Control),
        Err(KernelFailure::Internal(_))
    ));
}

#[test]
fn variadic_specialization_preserves_each_compile_refusal() {
    use novarocks_functions::testkit::check_compile;
    let catalog = pick_catalogue(0);
    let args = vec![
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Float64, true),
            constant: None,
        };
        3
    ];
    let name = "test_row_body";
    let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &args);
    let bound = call.bind(&Control).unwrap();
    let report = check_compile(
        |control| call.prepare_fresh(&bound, control),
        |result| {
            result
                .as_ref()
                .map(|_| ())
                .map_err(|error| format!("{error:?}"))
        },
    )
    .unwrap();
    assert!(!report.replays.is_empty());
}

struct PairEquality;

impl RowFunction for PairEquality {
    type Inputs = novarocks_functions::authoring::row::ComparisonPair;
    type Output = novarocks_functions::authoring::row::Boolean;
    type State = novarocks_functions::PreparedOperatorComparison;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let mut types = contract.value_argument_types();
        Ok(Self::State::try_new(
            novarocks_scalar_types::OperatorFunction::Equal,
            [types.next().unwrap(), types.next().unwrap()],
            control,
        )
        .unwrap())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        outcome: novarocks_functions::CompositeComparisonResult,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        use novarocks_functions::CompositeComparisonResult::*;
        match outcome {
            Value(value) => Ok(value.map_or(RowResult::Null, RowResult::Value)),
            Indeterminate => Err(RowFailure::Data(outcome.row_error(0).unwrap())),
        }
    }
}

fn pair_catalogue() -> PureEngineFunctionCatalog {
    factory_catalogue(
        Signature::new(vec![TypeSpec::Any("T"); 2], TypeSpec::Boolean),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        FunctionInstanceState::None,
        RowKernelFactory::comparison(PairEquality),
        None,
    )
}

#[test]
fn paired_comparison_rebinds_map_keys_and_maps_sparse_errors_per_batch() {
    use super::comparison::composite_map;
    use arrow_select::concat::concat;
    use novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE;

    let catalog = pair_catalogue();
    let good = composite_map([[Some(0)], [Some(1)]], [10, 11]);
    let bad = composite_map([[None], [Some(1)]], [10, 11]);
    let reordered = composite_map([[Some(1)], [None]], [11, 10]);
    let other = composite_map([[Some(1)], [None]], [99, 10]);
    let ty = FunctionValueType::new(good.data_type().clone(), true);
    let null = arrow_array::new_null_array(ty.data_type(), 1);
    let left = concat(&[&*bad, &*good, &*bad, &*bad, &*null]).unwrap();
    let selection = Selection::try_sparse(5, &[1, 3, 4]).unwrap();
    let kernel = prepare(&catalog, &[ty.clone(), ty.clone()]);
    assert!(ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), None).is_err());
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone())).unwrap();
    for (right, expected, failed) in [
        (&reordered, None, true),
        (&other, Some(false), false),
        (&reordered, None, true),
    ] {
        let compact = SelectedValues::try_new(
            selection,
            ty.data_type(),
            concat(&[&*good, &**right, &*other]).unwrap(),
            Box::new([]),
        )
        .unwrap();
        let args = [
            EvaluatedArgument::Column(&left),
            EvaluatedArgument::SelectedColumn(&compact),
        ];
        let result = instance.evaluate(selection, &args, &Control).unwrap();
        let output = result
            .values()
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .unwrap();
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            [Some(true), expected, None]
        );
        assert_eq!(result.errors().len(), usize::from(failed));
        if failed {
            assert_eq!(result.errors()[0].selected_ordinal(), 1);
            assert_eq!(
                result.errors()[0].reason(),
                DataFailureReason::Domain(MAP_KEY_INDETERMINATE)
            );
        }
    }
    drop(instance);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn paired_comparison_releases_scratch_at_every_control_refusal() {
    use super::comparison::composite_map;
    use novarocks_functions::testkit::{EvaluationRecorder, Injection};
    let catalog = pair_catalogue();
    let good = composite_map([[Some(0)], [Some(1)]], [10, 11]);
    let ty = FunctionValueType::new(good.data_type().clone(), false);
    let kernel = prepare(&catalog, &[ty.clone(), ty]);
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let args = [EvaluatedArgument::Column(&good); 2];
    let execute = |injection| {
        let control = EvaluationRecorder::new(false, injection);
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            Arc::clone(&kernel),
            Some(host.clone()),
        )
        .unwrap();
        let result = instance.evaluate(Selection::all(1), &args, &control);
        (result, control.snapshot())
    };
    let (result, trace) = execute(None);
    assert!(result.unwrap().errors().is_empty());
    assert!(trace.violation.is_none());
    assert!(host.reservation_totals().0 > 0);
    for position in trace.injectable_positions() {
        let (result, stopped) = execute(Some(Injection {
            position,
            cause: KernelFailure::Cancelled,
        }));
        assert!(matches!(result, Err(KernelFailure::Cancelled)));
        assert!(stopped.violation.is_none(), "{position}: {stopped:?}");
        assert!(stopped.matches_prefix(trace.prefix_at(position).unwrap()));
        assert_eq!(host.outstanding(), 0);
    }
}

mod variadic_bytes;
