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

//! Signed and IEEE carrier conversions compared with Arrow by exact bits.

use super::fixtures::assert_conversion_bits;
use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
};
use arrow_schema::DataType;
use std::sync::Arc;

fn assert_original_conversion(array: ArrayRef) {
    let expected = arrow_cast::cast(&array, &DataType::Float64).unwrap();
    let expected = expected.as_any().downcast_ref::<Float64Array>().unwrap();
    let bits = expected
        .iter()
        .map(|value| value.map(f64::to_bits))
        .collect::<Vec<_>>();
    assert_conversion_bits(array, &bits);
}

#[test]
fn float_arithmetic_conversion_original_arrow_signed_and_ieee_widths() {
    let signed = [
        Some(0),
        Some(1),
        Some(-1),
        Some(i64::MIN),
        Some(i64::MAX),
        None,
    ];
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(
            signed
                .iter()
                .map(|x| x.map(|x| x as i8))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int16Array::from(
            signed
                .iter()
                .map(|x| x.map(|x| x as i16))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int32Array::from(
            signed
                .iter()
                .map(|x| x.map(|x| x as i32))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(signed.to_vec())),
        Arc::new(Float32Array::from(vec![
            Some(0.0),
            Some(-0.0),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
            Some(f32::from_bits(0x7f800001)),
            Some(f32::from_bits(0xffc12345)),
            Some(f32::MAX),
            Some(f32::MIN_POSITIVE),
            Some(f32::from_bits(1)),
            None,
        ])),
        Arc::new(Float64Array::from(vec![
            Some(0.0),
            Some(-0.0),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::from_bits(0x7ff0000000000001)),
            Some(f64::from_bits(0xfff8123456789abc)),
            Some(f64::MAX),
            Some(f64::MIN_POSITIVE),
            Some(f64::from_bits(1)),
            None,
        ])),
    ];
    for array in arrays {
        assert_original_conversion(array.clone());
        assert_original_conversion(array.slice(1, array.len() - 2));
        assert_original_conversion(array.slice(0, 0));
    }
}
