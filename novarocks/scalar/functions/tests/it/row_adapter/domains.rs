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
use arrow_array::{Decimal256Array, TimestampMicrosecondArray, builder::FixedSizeBinaryBuilder};
use arrow_buffer::i256;
use novarocks_functions::authoring::row::{Decimal256, LargeInt, LegacyTimestamp};
use novarocks_scalar_types::{
    TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, ValueKind, ValueLayout,
    ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};

macro_rules! transform {
    ($name:ident, $marker:ty, $native:ty, |$v:ident| $calc:expr) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $marker;
            type Output = $marker;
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
                input: Option<$native>,
                _: &mut (),
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<$native>, RowFailure> {
                let $v = input.expect("strict row");
                Ok(RowResult::Value($calc))
            }
        }
    };
}

transform!(Micros, LegacyTimestamp, TemporalValue, |value| {
    assert_eq!(
        value,
        TemporalValue::Timestamp(TemporalMicros::whole_micros(123456))
    );
    TemporalValue::Timestamp(TemporalMicros::whole_micros(-123456))
});
transform!(PlusOne, LargeInt, i128, |value| value + 1);
transform!(WideDecimal, Decimal256, i256, |value| value);

fn identity(factory: RowKernelFactory) -> PureEngineFunctionCatalog {
    factory_catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Int64),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        FunctionInstanceState::None,
        factory,
        Some(|_, _, _| {
            Ok(novarocks_functions::authoring::ScalarResultType::Argument {
                index: 0,
                nullable: true,
            })
        }),
    )
}

pub(super) fn rejected(catalog: &PureEngineFunctionCatalog, ty: &FunctionValueType) {
    let args = [FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }];
    let name = "test_row_body";
    let call = CallCase::scalar(name, catalog, CallBinding::User(name), &args);
    let bound = call.bind(&Control).unwrap();
    assert!(call.prepare_fresh(&bound, &Control).is_err());
}

#[test]
fn physical_microseconds_and_logical_timestamps_have_separate_readers_and_writers() {
    let input: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(123456), None]));
    let physical = FunctionValueType::new(input.data_type().clone(), true);
    let temporal = TemporalType::Timestamp(TemporalPrecision::MICROSECONDS);
    let storage = ValueTypeStorageLifetime::pure();
    let value =
        ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone()).unwrap();
    let logical = FunctionValueType::try_from_value(
        value,
        ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
    )
    .unwrap();
    rejected(&identity(RowKernelFactory::new(Micros)), &logical);
    rejected(
        &identity(RowKernelFactory::new(TemporalIdentity)),
        &physical,
    );
    let catalog = identity(RowKernelFactory::by_type(|inputs, result| {
        assert_eq!(inputs.len(), 1);
        Ok(if result.value_type().temporal().is_some() {
            RowKernelFactory::new(TemporalIdentity)
        } else {
            RowKernelFactory::new(Micros)
        })
    }));
    for (ty, expected) in [(physical, -123456), (logical, 123456)] {
        let mut instance = instantiate(&catalog, std::slice::from_ref(&ty), None);
        assert_eq!(instance.contract().result_type(), &ty);
        let args = [EvaluatedArgument::Column(&input)];
        let result = instance
            .evaluate(Selection::all(2), &args, &Control)
            .unwrap();
        assert_eq!(
            result.values().to_data(),
            TimestampMicrosecondArray::from(vec![Some(expected), None]).to_data()
        );
    }
}

#[test]
fn largeint_is_big_endian_and_wide_decimal_preserves_its_scale() {
    let catalog = identity(RowKernelFactory::new(PlusOne));
    rejected(
        &catalog,
        &FunctionValueType::new(DataType::FixedSizeBinary(16), true),
    );
    let ty = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let mut instance = instantiate(&catalog, &[ty], None);
    let mut values = FixedSizeBinaryBuilder::new(16);
    values.append_value((-123456i128).to_be_bytes()).unwrap();
    values.append_null();
    let input: ArrayRef = Arc::new(values.finish());
    let args = [EvaluatedArgument::Column(&input)];
    let output = instance
        .evaluate(Selection::all(2), &args, &Control)
        .unwrap();
    let values = output
        .values()
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(values.value(0), (-123455i128).to_be_bytes());
    assert!(values.is_null(1));

    let decimal = identity(RowKernelFactory::new(WideDecimal));
    let input: ArrayRef = Arc::new(
        Decimal256Array::from(vec![Some(i256::from_i128(-950)), None])
            .with_precision_and_scale(47, -2)
            .unwrap(),
    );
    let ty = FunctionValueType::new(input.data_type().clone(), true);
    let mut instance = instantiate(&decimal, &[ty], None);
    let args = [EvaluatedArgument::Column(&input)];
    let result = instance
        .evaluate(Selection::all(2), &args, &Control)
        .unwrap();
    assert_eq!(result.values().to_data(), input.to_data());
}
