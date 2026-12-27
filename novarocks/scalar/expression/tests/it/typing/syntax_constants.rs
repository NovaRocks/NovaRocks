// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use arrow::{
    array::{Array, Date64Array, Float32Array},
    datatypes::{DataType, i256},
};
use novarocks_constant_types::{ConstantError, ConstantValue};
use novarocks_expression::testkit::syntax_constants::{
    AdmissionControl as Control, admit, assert_admission_trace, policy,
};
use novarocks_expression::typing::{LiteralValue, admit_syntax_constant};
use novarocks_scalar_types::{CompilePhase, FunctionValueType, ValueLogicalType};

fn refused(value: LiteralValue, ty: &FunctionValueType) {
    assert!(admit_syntax_constant(&value, ty, policy(), &Control::new(None)).is_err());
}

#[test]
fn syntax_signed_and_date_carriers_keep_exact_values_and_reject_out_of_range() {
    for (carrier, min, max) in [
        (DataType::Int8, i64::from(i8::MIN), i64::from(i8::MAX)),
        (DataType::Int16, i64::from(i16::MIN), i64::from(i16::MAX)),
        (DataType::Int32, i64::from(i32::MIN), i64::from(i32::MAX)),
        (DataType::Int64, i64::MIN, i64::MAX),
        (DataType::Date32, i64::from(i32::MIN), i64::from(i32::MAX)),
        (DataType::Date64, i64::MIN, i64::MAX),
    ] {
        let declared = FunctionValueType::new(carrier.clone(), false);
        for input in [min, -1, 0, max] {
            let value = admit(LiteralValue::Int(input), &declared);
            let actual = match carrier {
                DataType::Date32 => i64::from(value.try_date32().unwrap().unwrap()),
                DataType::Date64 => value
                    .pool()
                    .array()
                    .as_any()
                    .downcast_ref::<Date64Array>()
                    .unwrap()
                    .value(0),
                _ => value.try_i64().unwrap().unwrap(),
            };
            assert_eq!(actual, input);
        }
        for over in [min.checked_sub(1), max.checked_add(1)]
            .into_iter()
            .flatten()
        {
            refused(LiteralValue::Int(over), &declared);
        }
    }
    refused(
        LiteralValue::Int(42),
        &FunctionValueType::new(DataType::Float64, false),
    );
}

#[test]
fn syntax_unsigned_carriers_preserve_representable_syntax_without_signed_casts() {
    for (carrier, max) in [
        (DataType::UInt8, i64::from(u8::MAX)),
        (DataType::UInt16, i64::from(u16::MAX)),
        (DataType::UInt32, i64::from(u32::MAX)),
        // SQL syntax Int is i64; this does not claim UInt64::MAX spelling here.
        (DataType::UInt64, i64::MAX),
    ] {
        let declared = FunctionValueType::new(carrier, false);
        for input in [0, 1, max] {
            assert_eq!(
                admit(LiteralValue::Int(input), &declared)
                    .try_u64()
                    .unwrap(),
                Some(input as u64)
            );
        }
        refused(LiteralValue::Int(-1), &declared);
        if max != i64::MAX {
            refused(LiteralValue::Int(max + 1), &declared);
        }
    }
}

#[test]
fn syntax_floating_sources_keep_bits_and_refuse_rounded_float32() {
    let double = FunctionValueType::new(DataType::Float64, false);
    for bits in [
        0,
        1 << 63,
        1,
        0x7ff0_0000_0000_0000,
        0xfff0_0000_0000_0000,
        0x7ff8_0000_0000_0042,
        0xfff8_0000_0000_0043,
        0xfff8_0000_0000_0081,
    ] {
        assert_eq!(
            admit(LiteralValue::Float(f64::from_bits(bits)), &double)
                .try_f64_bits()
                .unwrap(),
            Some(bits)
        );
    }
    // The syntax author and the sole public factory preserve the same exact
    // old NaN payload. Each constructs a fresh source, never re-admits a CV.
    let bits = 0xfff8_0000_0000_0043;
    let actual = admit(LiteralValue::Float(f64::from_bits(bits)), &double);
    let field = std::sync::Arc::new(arrow::datatypes::Field::new(
        "constant",
        DataType::Float64,
        false,
    ));
    let direct = ConstantValue::from_f64_bits(
        field.clone(),
        double.clone(),
        bits,
        policy(),
        CompilePhase::FunctionSpecialization,
        &Control::new(None),
    )
    .unwrap();
    assert_eq!(actual.try_f64_bits().unwrap(), Some(bits));
    assert_eq!(direct.try_f64_bits().unwrap(), Some(bits));
    assert_eq!(direct.value_type(), &double);
    assert_eq!(direct.field().name(), "constant");
    assert!(std::sync::Arc::ptr_eq(direct.pool().field_ref(), &field));
    let single = FunctionValueType::new(DataType::Float32, true);
    for bits in [0u32, 1 << 31, 1, 0x3fc0_0000, 0x7f80_0000, 0xff80_0000] {
        let input = f64::from(f32::from_bits(bits));
        let value = admit(LiteralValue::Float(input), &single);
        assert_eq!(
            value
                .pool()
                .array()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(0)
                .to_bits(),
            bits
        );
    }
    for input in [
        0.1,
        f64::MAX,
        f64::from_bits(1),
        f64::from_bits(0x7ff8_0000_0000_0042),
    ] {
        refused(LiteralValue::Float(input), &single);
    }
}

#[test]
fn syntax_text_binary_nominal_and_typed_null_have_one_complete_source_type() {
    let integer = FunctionValueType::new(DataType::Int64, false);
    assert!(matches!(
        admit_syntax_constant(&LiteralValue::Null, &integer, policy(), &Control::new(None)),
        Err(ConstantError::Invalid(
            "NULL factory requires nullable exact type"
        ))
    ));
    let nullable_integer = FunctionValueType::new(DataType::Int64, true);
    assert_eq!(
        admit(LiteralValue::Null, &nullable_integer)
            .try_i64()
            .unwrap(),
        None
    );
    assert!(matches!(
        FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            false,
            ValueLogicalType::Json
        ),
        Err(novarocks_scalar_types::ValueTypeError::InvalidLogicalCarrier(ValueLogicalType::Json))
    ));
    for carrier in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        for nullable in [false, true] {
            let declared = FunctionValueType::new(carrier.clone(), nullable);
            for input in ["", "µ\0雪🦀"] {
                assert_eq!(
                    admit(LiteralValue::String(input.into()), &declared)
                        .try_utf8()
                        .unwrap(),
                    Some(input)
                );
            }
            if nullable {
                assert_eq!(
                    admit(LiteralValue::Null, &declared).try_utf8().unwrap(),
                    None
                );
            } else {
                refused(LiteralValue::Null, &declared);
            }
        }
    }
    for carrier in [
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ] {
        let declared = FunctionValueType::new(carrier, true);
        assert_eq!(
            admit(LiteralValue::Binary(vec![0, 255, 128]), &declared)
                .try_binary()
                .unwrap(),
            Some(&[0, 255, 128][..])
        );
        assert_eq!(
            admit(LiteralValue::Null, &declared).try_binary().unwrap(),
            None
        );
    }
    for (carrier, logical, syntax) in [
        (
            DataType::LargeBinary,
            ValueLogicalType::Json,
            LiteralValue::Binary(b"\x02\x80\x01\x00".to_vec()),
        ),
        (
            DataType::LargeBinary,
            ValueLogicalType::Variant,
            LiteralValue::Binary(vec![0, 42, 255]),
        ),
        (
            DataType::FixedSizeBinary(16),
            ValueLogicalType::LargeInt,
            LiteralValue::LargeInt(i128::MIN),
        ),
    ] {
        let declared = FunctionValueType::try_with_logical_type(carrier, true, logical).unwrap();
        admit(syntax, &declared);
        let null = admit(LiteralValue::Null, &declared);
        assert!(null.pool().array().is_null(0));
    }
    refused(
        LiteralValue::String("x".into()),
        &FunctionValueType::new(DataType::Binary, false),
    );
    refused(
        LiteralValue::LargeInt(1),
        &FunctionValueType::new(DataType::FixedSizeBinary(16), false),
    );
}

#[test]
fn syntax_decimals_preserve_exact_coefficients_precision_and_negative_scale() {
    for (carrier, spelling, coefficient) in [
        (DataType::Decimal128(3, 2), "1.55", 155i128),
        (DataType::Decimal128(3, 2), "-1.5500", -155),
        (DataType::Decimal128(3, 2), "+0.01000", 1),
        (DataType::Decimal128(3, 0), "999.000", 999),
        (
            DataType::Decimal128(38, 0),
            "99999999999999999999999999999999999999",
            10i128.pow(38) - 1,
        ),
        (DataType::Decimal128(38, -2), "1200", 12),
        (DataType::Decimal128(38, -2), "-1200.00", -12),
        (DataType::Decimal128(38, -2), "0", 0),
        (DataType::Decimal128(38, i8::MIN), "0", 0),
    ] {
        assert_eq!(
            admit(
                LiteralValue::Decimal(spelling.into()),
                &FunctionValueType::new(carrier, false)
            )
            .try_decimal128()
            .unwrap(),
            Some(coefficient)
        );
    }
    let big = "123456789012345678901234567890123456789012345678901234567890";
    let expected = big.parse::<i256>().unwrap();
    for (carrier, spelling, coefficient) in [
        (DataType::Decimal256(76, 0), big.to_owned(), expected),
        (
            DataType::Decimal256(76, 2),
            format!("-{big}.00"),
            -expected * i256::from_i128(100),
        ),
        (DataType::Decimal256(76, -2), format!("{big}00"), expected),
        (
            DataType::Decimal256(76, i8::MIN),
            "0".to_owned(),
            i256::ZERO,
        ),
    ] {
        assert_eq!(
            admit(
                LiteralValue::Decimal(spelling),
                &FunctionValueType::new(carrier, true)
            )
            .try_decimal256()
            .unwrap(),
            Some(coefficient)
        );
    }
}

#[test]
fn syntax_decimal_admission_never_truncates_nonzero_digits_or_accepts_scientific_notation() {
    for (carrier, spelling) in [
        (DataType::Decimal128(3, 2), "1.551"),
        (DataType::Decimal128(3, 0), "1.1"),
        (DataType::Decimal128(3, 0), "1000"),
        (DataType::Decimal128(38, -2), "1201"),
        (DataType::Decimal128(38, -2), "12"),
        (DataType::Decimal128(38, -2), "1200.01"),
        (DataType::Decimal256(76, 0), "1e2"),
        (DataType::Decimal256(76, 2), "1E-2"),
        (DataType::Decimal256(76, 0), "."),
        (DataType::Decimal256(76, 0), "--1"),
        (DataType::Decimal256(76, 0), "1.2.3"),
    ] {
        refused(
            LiteralValue::Decimal(spelling.into()),
            &FunctionValueType::new(carrier, false),
        );
    }
    refused(
        LiteralValue::Decimal("1".into()),
        &FunctionValueType::new(DataType::Int64, false),
    );
    // The borrowed spelling is finite and observed before a parser can wrap a digit counter.
    refused(
        LiteralValue::Decimal("9".repeat(320 * 1024)),
        &FunctionValueType::new(DataType::Decimal256(76, 0), false),
    );
}

#[test]
fn syntax_constant_original_controls_cover_success_ordinary_tail_and_real_quantum() {
    assert_admission_trace(
        &LiteralValue::Int(42),
        &FunctionValueType::new(DataType::Int8, false),
        policy(),
        true,
        false,
    );
    assert_admission_trace(
        &LiteralValue::Int(128),
        &FunctionValueType::new(DataType::Int8, false),
        policy(),
        false,
        false,
    );
    assert_admission_trace(
        &LiteralValue::Float(0.1),
        &FunctionValueType::new(DataType::Float32, false),
        policy(),
        false,
        false,
    );
    assert_admission_trace(
        &LiteralValue::Decimal("1.001".into()),
        &FunctionValueType::new(DataType::Decimal128(3, 2), false),
        policy(),
        false,
        false,
    );
    assert_admission_trace(
        &LiteralValue::String("µ雪\0".repeat(64 * 1024)),
        &FunctionValueType::new(DataType::Utf8View, true),
        policy(),
        true,
        true,
    );
    assert_admission_trace(
        &LiteralValue::Decimal(format!("{}42", "0".repeat(320 * 1024))),
        &FunctionValueType::new(DataType::Decimal256(76, 0), false),
        policy(),
        true,
        true,
    );
}

#[test]
fn syntax_temporal_integer_routes_keep_actual_units_timezone_and_signed_counts() {
    use arrow::array::{
        Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow::datatypes::TimeUnit;
    for carrier in [
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Time64(TimeUnit::Nanosecond),
    ] {
        for input in [i64::MIN, -1, 0, i64::MAX] {
            let value = admit(
                LiteralValue::Int(input),
                &FunctionValueType::new(carrier.clone(), false),
            );
            let array = value.pool().array();
            let actual = match carrier {
                DataType::Time64(TimeUnit::Microsecond) => array
                    .as_any()
                    .downcast_ref::<Time64MicrosecondArray>()
                    .unwrap()
                    .value(0),
                DataType::Time64(TimeUnit::Nanosecond) => array
                    .as_any()
                    .downcast_ref::<Time64NanosecondArray>()
                    .unwrap()
                    .value(0),
                _ => unreachable!(),
            };
            assert_eq!(actual, input);
        }
    }
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        for zone in [
            None,
            Some(std::sync::Arc::<str>::from("")),
            Some(std::sync::Arc::<str>::from("UTC")),
            Some(std::sync::Arc::<str>::from("Asia/Shanghai")),
        ] {
            let declared = FunctionValueType::new(DataType::Timestamp(unit, zone), false);
            for input in [i64::MIN, -1, 0, i64::MAX] {
                let value = admit(LiteralValue::Int(input), &declared);
                let array = value.pool().array();
                let actual = match unit {
                    TimeUnit::Second => array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .unwrap()
                        .value(0),
                    TimeUnit::Millisecond => array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .value(0),
                    TimeUnit::Microsecond => array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap()
                        .value(0),
                    TimeUnit::Nanosecond => array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap()
                        .value(0),
                };
                assert_eq!(actual, input);
                assert_eq!(array.data_type().clone(), declared.data_type().clone());
            }
        }
    }
}

#[test]
fn syntax_decimal_accepts_explicit_sign_and_fraction_without_integer_digits() {
    let small = admit(
        LiteralValue::Decimal("+.50".into()),
        &FunctionValueType::new(DataType::Decimal128(4, 2), false),
    );
    assert_eq!(small.try_decimal128().unwrap(), Some(50));
    let wide = admit(
        LiteralValue::Decimal("+.50".into()),
        &FunctionValueType::new(DataType::Decimal256(40, 2), false),
    );
    assert_eq!(
        wide.try_decimal256().unwrap(),
        Some(arrow::datatypes::i256::from_i128(50))
    );
}
#[test]
fn pure_nominal_constant_author_keeps_semantics_out_of_field_metadata() {
    let control = Control::new(None);
    for (literal, carrier, domain) in [
        (
            LiteralValue::Binary(b"\x02\x80\x01\x00".to_vec()),
            arrow::datatypes::DataType::LargeBinary,
            ValueLogicalType::Json,
        ),
        (
            LiteralValue::LargeInt(7),
            arrow::datatypes::DataType::FixedSizeBinary(16),
            ValueLogicalType::LargeInt,
        ),
    ] {
        let declared = FunctionValueType::try_with_logical_type(carrier, false, domain).unwrap();
        let value = admit_syntax_constant(
            &literal,
            &declared,
            novarocks_constant_types::ConstantPolicy {
                max_rows: 1 << 20,
                max_array_nodes: 1 << 20,
                max_logical_elements: 1 << 24,
                max_retained_buffer_bytes: 1 << 30,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 30,
                max_library_validation_bytes: 1 << 32,
            },
            &control,
        )
        .unwrap();
        assert_eq!(value.value_type(), &declared);
        assert!(value.pool().field_ref().metadata().as_arc().is_none());
        assert!(value.pool().source_metadata_namespace().is_none());
    }
}
