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

use crate::{
    Profile,
    primitive::{binary, unary},
};
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        TypeSpec::{Int8, Int16, Int32, Int64},
        row::{
            BigInt, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork,
            kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, arity, errors, factory) in [
        ("bit_count", 2, MayRaise, RowKernelFactory::new(BitCount)),
        (
            "bitwise_and",
            2,
            NoRowError,
            binary::<Int64Type, Int64Type>(|x, y| Ok(x & y)),
        ),
        (
            "bitwise_or",
            2,
            NoRowError,
            binary::<Int64Type, Int64Type>(|x, y| Ok(x | y)),
        ),
        (
            "bitwise_xor",
            2,
            NoRowError,
            binary::<Int64Type, Int64Type>(|x, y| Ok(x ^ y)),
        ),
        ("bitwise_not", 1, NoRowError, unary::<Int64Type>(|x| Ok(!x))),
    ] {
        let profile = Profile::new(name, "bitwise-profile-v1")?;
        let mut overload = profile.overload(vec![Int64; arity], Int64, errors, factory);
        // All bit operations declare nullable results even for required inputs.
        overload.result_type = None;
        profile.register(builder, Public, vec![overload])?;
    }
    for (name, op) in [
        ("bitwise_left_shift", ShiftOp::Left),
        ("bitwise_right_shift", ShiftOp::RightLogical),
        ("bitwise_right_shift_arithmetic", ShiftOp::Right),
    ] {
        let profile = Profile::new(name, "bit-shift-profile-v1")?;
        macro_rules! shift {
            ($ty:ident,$arrow:ty,$native:ty) => {{
                let mut overload = profile.overload(
                    vec![$ty, Int32],
                    $ty,
                    NoRowError,
                    binary::<$arrow, Int32Type>(move |value, count| {
                        Ok(apply_shift(op, i64::from(value), count, <$native>::BITS) as $native)
                    }),
                );
                overload.result_type = None;
                overload
            }};
        }
        profile.register(
            builder,
            Public,
            vec![
                shift!(Int8, Int8Type, i8),
                shift!(Int16, Int16Type, i16),
                shift!(Int32, Int32Type, i32),
                shift!(Int64, Int64Type, i64),
            ],
        )?;
    }
    Ok(())
}

struct BitCount;
impl RowFunction for BitCount {
    type Inputs = (BigInt, BigInt);
    type Output = BigInt;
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
        (number, width): (Option<i64>, Option<i64>),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some((number, width)) = number.zip(width) else {
            return Ok(RowResult::Null);
        };
        let invalid = DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT);
        if !(2..=64).contains(&width) {
            return Err(work.diagnostic(
                invalid,
                format_args!("Bits specified in bit_count must be between 2 and 64, got {width}"),
            ));
        }
        if width == 64 {
            return Ok(RowResult::Value(i64::from(number.count_ones())));
        }
        let sign_bit = 1_i64 << (width - 1);
        if number < -sign_bit || number >= sign_bit {
            return Err(work.diagnostic(invalid,format_args!("Number must be representable with the bits specified. {number} cannot be represented with {width} bits")));
        }
        let mask = (1_u64 << width) - 1;
        Ok(RowResult::Value(i64::from(
            (number as u64 & mask).count_ones(),
        )))
    }
}

#[derive(Clone, Copy, PartialEq)]
enum ShiftOp {
    Left,
    RightLogical,
    Right,
}

fn apply_shift(operation: ShiftOp, value: i64, count: i32, width: u32) -> i64 {
    if count >= 64 {
        return if operation == ShiftOp::Right {
            value >> 63
        } else {
            0
        };
    }
    let count = count as u32;
    let padding = 64 - width;
    match operation {
        ShiftOp::Left => {
            // Sign-extend after narrowing the shifted bits to the source width.
            value.wrapping_shl(count).wrapping_shl(padding) >> padding
        }
        ShiftOp::Right => value.wrapping_shr(count),
        ShiftOp::RightLogical if width < 64 && count != 0 => {
            let mask = u64::MAX >> padding;
            ((value as u64 & mask).wrapping_shr(count) as i64).wrapping_shl(padding) >> padding
        }
        ShiftOp::RightLogical => (value as u64).wrapping_shr(count) as i64,
    }
}
