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
use crate::{
    KernelEvaluationControl, UnaccountedAggregateStateAllocator,
    kernel_input::EvaluationCheckpoints,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;
use novarocks_scalar_types::{CompilePhase, Number, ValueLayout, ValueTypeStorageLifetime};

fn recipe(ty: &FunctionValueType) -> Option<ChecksumHash> {
    let mut work = CompileCheckpoints::try_new(
        crate::binding_test_control(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    let supported = ChecksumHash::admits(ty, &mut work).unwrap();
    let prepared = ChecksumHash::prepare_observed(ty, &mut work).unwrap();
    work.finish().unwrap();
    assert_eq!(supported, prepared.is_some());
    prepared
}

fn nominal(logical: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, logical).unwrap()
}

fn list_of(value: &FunctionValueType, layout: &DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let ty = ValueTypeRef::try_new(
        ValueKind::List(value.value_type().clone()),
        true,
        storage.clone(),
    )
    .unwrap();
    FunctionValueType::try_from_value(ty, ValueLayout::try_new(layout, storage).unwrap()).unwrap()
}

// Trino 484 SELECT to_hex(checksum(expr)) on one row, including its output byte order.
fn check_one(ty: &FunctionValueType, array: &dyn Array, expected: u64, scratch: bool) {
    let profile = recipe(ty).unwrap();
    assert_eq!(profile.requires_scratch(), scratch);
    let host = scratch.then(|| {
        HostAggregateAllocator::try_new(Arc::new(UnaccountedAggregateStateAllocator)).unwrap()
    });
    let hash = profile
        .hash(array, 0, &mut ScalarWork::new(None), host.as_ref())
        .unwrap()
        .unwrap();
    assert_eq!(
        hash.wrapping_mul(0x9e37_79b1_85eb_ca87).to_le_bytes(),
        expected.to_be_bytes()
    );
}

#[test]
fn checksum_hash_uses_signed_color_codes_and_keeps_integer_sketches_separate() {
    let color =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let values = Int32Array::from(vec![-2, 0xff0000, -2]);
    check_one(&color, &values, 0xf9e7_6182_fea2_51bb, false);

    // Trino 484: color('red'), rgb(255, 0, 0), color('red').
    let profile = recipe(&color).unwrap();
    let mut work = ScalarWork::new(None);
    let mut checksum = 0_u64;
    for row in 0..values.len() {
        let hash = profile
            .hash(&values, row, &mut work, None)
            .unwrap()
            .unwrap();
        checksum = checksum.wrapping_add(hash.wrapping_mul(0x9e37_79b1_85eb_ca87));
    }
    assert_eq!(
        checksum.to_le_bytes(),
        0xfecc_76b2_0073_d1bf_u64.to_be_bytes()
    );
    let integer = FunctionValueType::new(DataType::Int32, true);
    assert_ne!(
        HashProfile::prepare(&color).unwrap(),
        HashProfile::prepare(&integer).unwrap()
    );
}

#[test]
fn checksum_hash_uses_number_and_variant_operators_without_changing_sketch_admission() {
    let number = nominal(ValueLogicalType::Number);
    let value = "12.30".parse::<Number>().unwrap();
    check_one(
        &number,
        &LargeBinaryArray::from(vec![value.as_bytes()]),
        0x4621_dfc9_84b5_fafb,
        false,
    );

    let variant = nominal(ValueLogicalType::Variant);
    // Serialized VARIANT holding 1 as an int8.
    let bytes: &[u8] = &[5, 0, 0, 0, 1, 0, 0, 12, 1];
    let values = LargeBinaryArray::from(vec![Some(bytes), None]);
    check_one(&variant, &values, 0x9f45_4ed2_6a46_ca97, true);
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::LargeBinary, true)),
        OffsetBuffer::from_lengths([2]),
        Arc::new(values),
        None,
    );
    let nested = list_of(&variant, list.data_type());
    check_one(&nested, &list, 0x416e_7a77_ef86_7e61, true);
    for ty in [&number, &variant, &nested] {
        assert!(HashProfile::prepare(ty).is_none());
    }
    let path = nominal(ValueLogicalType::JsonPath);
    assert!(recipe(&path).is_none());
    assert!(recipe(&list_of(&path, list.data_type())).is_none());
}

#[test]
fn checksum_hash_numeric_operators_match_trino_484() {
    let decimal = Decimal128Array::from(vec![123456789012345678901123_i128])
        .with_precision_and_scale(24, 3)
        .unwrap();
    let cases: [(&dyn Array, u64); 4] = [
        (&Float64Array::from(vec![-0.0]), 0x9d2d_1679_6c50_91ea),
        (
            &Float64Array::from(vec![f64::from_bits(0xfff8_0000_0000_0001)]),
            0xb438_2469_f51d_2405,
        ),
        (&Float32Array::from(vec![-2.5]), 0xc1ec_b739_aab6_f27d),
        (&decimal, 0x91dc_ad8d_63df_ae13),
    ];
    for (input, expected) in cases {
        check_one(
            &FunctionValueType::new(input.data_type().clone(), true),
            input,
            expected,
            false,
        );
    }
}

#[test]
fn checksum_hash_observes_cancellation_inside_a_single_text_value() {
    struct Cancel;
    impl KernelEvaluationControl for Cancel {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Err(KernelFailure::Cancelled)
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            unreachable!()
        }
    }
    let profile = recipe(&FunctionValueType::new(DataType::Utf8, true)).unwrap();
    let input = StringArray::from(vec!["abc".repeat(65536)]);
    let mut checkpoints = EvaluationCheckpoints::new(&Cancel);
    assert_eq!(
        profile.hash(
            &input,
            0,
            &mut ScalarWork::new(Some(&mut checkpoints)),
            None
        ),
        Err(KernelFailure::Cancelled)
    );
}
