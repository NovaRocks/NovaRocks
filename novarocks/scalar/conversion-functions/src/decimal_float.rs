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

//! Operator coercions round the decimal coefficient directly to the selected IEEE width.

use super::*;
use novarocks_functions::{
    TrinoFloatWidth,
    authoring::row::{Decimal128, Double, Real},
    trino_decimal_to_float_bits,
    value_conversion::operator_decimal_float_types,
};

fn scale(contract: &ScalarCallContract) -> Result<u8, KernelFailure> {
    let source = contract.value_argument_types().next().ok_or_else(invalid)?;
    operator_decimal_float_types(source, contract.result_type())
        .map(|(_, scale, _)| scale)
        .ok_or_else(invalid)
}

unary!(ToReal, Decimal128 => Real, u8, |contract| scale(contract),
|value, scale, _writer, _work| {
    let bits = trino_decimal_to_float_bits(value, *scale, TrinoFloatWidth::F32);
    Ok(RowResult::Value(f32::from_bits(bits as u32)))
});
unary!(ToDouble, Decimal128 => Double, u8, |contract| scale(contract),
|value, scale, _writer, _work| {
    let bits = trino_decimal_to_float_bits(value, *scale, TrinoFloatWidth::F64);
    Ok(RowResult::Value(f64::from_bits(bits)))
});

pub(super) fn factory() -> RowKernelFactory {
    RowKernelFactory::by_type(|_, target| match target.data_type() {
        DataType::Float32 => Ok(RowKernelFactory::new(ToReal)),
        DataType::Float64 => Ok(RowKernelFactory::new(ToDouble)),
        _ => Err(invalid()),
    })
}
