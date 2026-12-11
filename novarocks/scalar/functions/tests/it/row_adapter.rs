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

use arrow_array::{Array, ArrayRef, Decimal128Array, Float64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    AggregateStateAllocator, CanonicalConstantView, ConstantPolicy, ConstantPool,
    EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument, FunctionBindingRequest,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionSemantics, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelFailure, PreparedPureKernel,
    PureEngineFunctionCatalog, PureImplementationId, ScalarCallContract, ScalarEvaluationInstance,
    SelectedValues, Selection,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
        row::{Decimal128, Double, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
    testkit::{CallBinding, CallCase},
};
use novarocks_scalar_types::CompilePhase;

use super::scalar_rows::Control;

pub(super) fn catalogue(
    signature: Signature,
    null_behavior: FunctionNullBehavior,
    row_error: FunctionIntrinsicRowError,
    body: impl RowFunction,
) -> PureEngineFunctionCatalog {
    let effects = FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: row_error,
        failure_behavior: FunctionFailureBehavior::Propagate,
        argument_control: ArgumentControl::OrderedNull,
        null_behavior,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    };
    let part = ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name: "test_row_body",
            visibility: FunctionVisibility::Public,
            description: "",
            semantics: FunctionSemantics::from_effects(&effects),
        },
        overloads: vec![ScalarOverload {
            signature,
            effects,
            implementation_id: PureImplementationId::try_new("test/row-body/v1").unwrap(),
            support_version: "test-v1",
            result_type: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(body)),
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
    ScalarEvaluationInstance::instantiate_with_allocator(prepared, host).unwrap()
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
    let pool_array = doubles([Some(99.0), Some(4.0)]);
    let field = Arc::new(ty.try_to_field("row constant").unwrap());
    let pool = ConstantPool::try_new(
        field,
        ty,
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
    .unwrap();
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
