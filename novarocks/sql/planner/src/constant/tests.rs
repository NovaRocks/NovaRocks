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

//! SQL builds literal runs from private analyzed expressions and retains their original checkpoints.
use crate::{common::LiteralValue, constant::admit_syntax_constant};
use arrow::datatypes::DataType;
use novarocks_constant_types::ConstantError;
use novarocks_expression::testkit::syntax_constants::{AdmissionControl as Control, admit, policy};
use novarocks_scalar_types::{CompileControlError, FunctionValueType, ValueLogicalType};

#[test]
fn first_syntax_runs_preserve_scalar_rows_types_nulls_and_original_field() {
    use crate::constant::admit_syntax_constant_run;
    let large = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let cases = vec![
        (
            FunctionValueType::new(DataType::Utf8View, true),
            vec![
                LiteralValue::String("Brighton Marina".into()),
                LiteralValue::Null,
                LiteralValue::String("東京".into()),
                LiteralValue::String("Björk Harbour".into()),
            ],
        ),
        (
            FunctionValueType::new(DataType::BinaryView, true),
            vec![
                LiteralValue::Binary((0..14).collect()),
                LiteralValue::Null,
                LiteralValue::Binary(vec![]),
                LiteralValue::Binary((32..48).collect()),
            ],
        ),
        (
            FunctionValueType::new(DataType::Int8, true),
            vec![
                LiteralValue::Int(-128),
                LiteralValue::Null,
                LiteralValue::Int(127),
            ],
        ),
        (
            FunctionValueType::new(DataType::UInt64, true),
            vec![
                LiteralValue::Int(0),
                LiteralValue::Null,
                LiteralValue::Int(i64::MAX),
            ],
        ),
        (
            FunctionValueType::new(DataType::Date64, true),
            vec![
                LiteralValue::Int(-1),
                LiteralValue::Null,
                LiteralValue::Int(9),
            ],
        ),
        (
            FunctionValueType::new(
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            vec![
                LiteralValue::Int(-1),
                LiteralValue::Null,
                LiteralValue::Int(9),
            ],
        ),
        (
            FunctionValueType::new(DataType::Boolean, true),
            vec![
                LiteralValue::Bool(true),
                LiteralValue::Null,
                LiteralValue::Bool(false),
            ],
        ),
        (
            FunctionValueType::new(DataType::Float32, true),
            vec![
                LiteralValue::Float(-0.0),
                LiteralValue::Null,
                LiteralValue::Float(1.5),
            ],
        ),
        (
            FunctionValueType::new(DataType::Float64, true),
            vec![
                LiteralValue::Float(-0.0),
                LiteralValue::Null,
                LiteralValue::Float(0.1),
            ],
        ),
        (
            FunctionValueType::new(DataType::Decimal32(8, 2), true),
            vec![
                LiteralValue::Decimal("-1.23".into()),
                LiteralValue::Null,
                LiteralValue::Decimal("45.60".into()),
            ],
        ),
        (
            FunctionValueType::new(DataType::Decimal64(16, -2), true),
            vec![
                LiteralValue::Decimal("-1200".into()),
                LiteralValue::Null,
                LiteralValue::Decimal("4500".into()),
            ],
        ),
        (
            FunctionValueType::new(DataType::Decimal128(30, 3), true),
            vec![
                LiteralValue::Decimal("-1.234".into()),
                LiteralValue::Null,
                LiteralValue::Decimal("45.600".into()),
            ],
        ),
        (
            FunctionValueType::new(DataType::Decimal256(76, 0), true),
            vec![
                LiteralValue::Decimal("-1234567890123456789012345678901234567890".into()),
                LiteralValue::Null,
                LiteralValue::Decimal("45".into()),
            ],
        ),
        (
            large,
            vec![
                LiteralValue::LargeInt(i128::MIN),
                LiteralValue::Null,
                LiteralValue::LargeInt(i128::MAX),
            ],
        ),
        (
            FunctionValueType::new(DataType::Utf8, true),
            vec![
                LiteralValue::String("é".into()),
                LiteralValue::Null,
                LiteralValue::String("".into()),
            ],
        ),
        (
            FunctionValueType::new(DataType::LargeUtf8, true),
            vec![
                LiteralValue::String("é".into()),
                LiteralValue::Null,
                LiteralValue::String("".into()),
            ],
        ),
        (
            FunctionValueType::new(DataType::Binary, true),
            vec![
                LiteralValue::Binary(vec![0, 255]),
                LiteralValue::Null,
                LiteralValue::Binary(vec![]),
            ],
        ),
        (
            FunctionValueType::new(DataType::LargeBinary, true),
            vec![
                LiteralValue::Binary(vec![0, 255]),
                LiteralValue::Null,
                LiteralValue::Binary(vec![]),
            ],
        ),
        (
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                true,
                ValueLogicalType::Json,
            )
            .unwrap(),
            vec![
                LiteralValue::Binary(b"\x02\x80\x01\x00".to_vec()),
                LiteralValue::Null,
                LiteralValue::Binary(b"\x02\x20".to_vec()),
            ],
        ),
        (
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                true,
                ValueLogicalType::Variant,
            )
            .unwrap(),
            vec![
                LiteralValue::Binary(vec![0, 42, 255]),
                LiteralValue::Null,
                LiteralValue::Binary(vec![]),
            ],
        ),
        (
            FunctionValueType::new(DataType::Null, true),
            vec![LiteralValue::Null, LiteralValue::Null, LiteralValue::Null],
        ),
    ];
    for (declared, values) in cases {
        let refs = values.iter().collect::<Vec<_>>();
        let (pool, count) =
            admit_syntax_constant_run(&refs, &declared, &Control::new(None)).unwrap();
        assert_eq!(count, values.len());
        assert_eq!(pool.array().len(), values.len());
        assert_eq!(pool.value_type(), &declared);
        assert!(
            pool.source_owner().is_none(),
            "actual SQL creation has no borrowed-source replacement"
        );
        for (ordinal, value) in values.iter().enumerate() {
            let scalar =
                admit_syntax_constant(value, &declared, policy(), &Control::new(None)).unwrap();
            assert_eq!(pool.field_ref(), scalar.pool().field_ref());
            assert_eq!(
                pool.value(ordinal as u32).unwrap().ordinal(),
                ordinal as u32
            );
            assert_eq!(
                pool.array().slice(ordinal, 1).to_data(),
                scalar.pool().array().to_data(),
                "typed syntax cell {ordinal} for {declared:?}"
            );
        }
    }
}

#[test]
fn syntax_runs_keep_the_full_representable_prefix_and_exact_values() {
    use crate::constant::admit_syntax_constant_run;
    let values = (0..9).map(LiteralValue::Int).collect::<Vec<_>>();
    let refs = values.iter().collect::<Vec<_>>();
    let declared = FunctionValueType::new(DataType::Int64, false);
    let (pool, count) = admit_syntax_constant_run(&refs, &declared, &Control::new(None)).unwrap();
    assert_eq!(count, 9);
    assert_eq!(pool.array().len(), 9);
    for row in 0..9 {
        assert_eq!(
            pool.value(row).unwrap().try_i64().unwrap(),
            Some(i64::from(row))
        );
    }
    let value = LiteralValue::String("x".repeat(4097));
    let refs = vec![&value; 2050];
    let (pool, count) = admit_syntax_constant_run(
        &refs,
        &FunctionValueType::new(DataType::Utf8, true),
        &Control::new(None),
    )
    .unwrap();
    assert_eq!(count, refs.len());
    assert!(pool.resource_facts().retained_buffer_capacity_bytes > 8 * 1024 * 1024);
    assert_eq!(
        pool.value(2049).unwrap().try_utf8().unwrap(),
        Some("x".repeat(4097).as_str())
    );
    for (value, declared) in [
        (
            LiteralValue::Int(128),
            FunctionValueType::new(DataType::Int8, false),
        ),
        (
            LiteralValue::Float(0.1),
            FunctionValueType::new(DataType::Float32, false),
        ),
        (
            LiteralValue::Decimal("1.001".into()),
            FunctionValueType::new(DataType::Decimal128(3, 2), false),
        ),
        (
            LiteralValue::LargeInt(1),
            FunctionValueType::new(DataType::FixedSizeBinary(16), false),
        ),
        (
            LiteralValue::Null,
            FunctionValueType::new(DataType::Utf8, false),
        ),
    ] {
        assert!(admit_syntax_constant_run(&[&value], &declared, &Control::new(None)).is_err());
    }
}

#[test]
fn first_literal_run_keeps_original_control_and_source_at_every_selected_prefix() {
    use crate::constant::admit_syntax_constant_run;
    use novarocks_failure_types::{
        FailureClass, FailureFact, FailureProjection, FailureReason, SharedFailureCause, domain,
    };
    #[derive(Debug)]
    struct Source;
    impl std::fmt::Display for Source {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original literal source")
        }
    }
    impl std::error::Error for Source {}
    impl FailureProjection for Source {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(
                FailureClass::Resource,
                FailureReason::new(domain::CONSTANT, std::num::NonZeroU16::new(2).unwrap()),
            )
        }
    }
    let values = (0..1024)
        .map(|n| LiteralValue::String(format!("{n}:{}", "x".repeat(40))))
        .collect::<Vec<_>>();
    let refs = values.iter().collect::<Vec<_>>();
    let declared = FunctionValueType::new(DataType::Utf8, true);
    let baseline = Control::new(None);
    assert_eq!(
        admit_syntax_constant_run(&refs, &declared, &baseline)
            .unwrap()
            .1,
        1024
    );
    let trace = baseline.into_trace();
    let first_quantum = trace.iter().position(|(_, n)| *n == 256).unwrap() + 1;
    let last_quantum = trace.iter().rposition(|(_, n)| *n == 256).unwrap() + 1;
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::Source(SharedFailureCause::new(Source)),
    ] {
        for at in [1, first_quantum, last_quantum, trace.len()] {
            let control = Control::new(Some((at, cause.clone())));
            assert!(matches!(
                admit_syntax_constant_run(&refs, &declared, &control),
                Err(ConstantError::Control(actual)) if actual == cause
            ));
            assert_eq!(control.into_trace(), trace[..at]);
        }
    }
}

#[test]
fn analyzed_ordinary_integers_reach_actual_scalar_and_run_constant_carriers() {
    use crate::{
        analysis::{ExprKind, QueryBody},
        constant::admit_syntax_constant_run,
    };
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    for (sql, expected, value) in [
        ("SELECT -2147483648", DataType::Int32, i64::from(i32::MIN)),
        ("SELECT 2147483647", DataType::Int32, i64::from(i32::MAX)),
        (
            "SELECT 2147483648",
            DataType::Int64,
            i64::from(i32::MAX) + 1,
        ),
        ("SELECT -9223372036854775808", DataType::Int64, i64::MIN),
    ] {
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (resolved, _, _) =
            crate::analyzer::analyze(sql_catalog![Numeric], query, &catalog, "default").unwrap();
        let QueryBody::Select(select) = resolved.body else {
            panic!("select");
        };
        let expression = &select.projection[0].expr;
        let ExprKind::Literal(literal) = &expression.kind else {
            panic!("original literal");
        };
        assert_eq!(expression.value_type.data_type(), &expected);
        let scalar = admit(literal.clone(), &expression.value_type);
        assert_eq!(scalar.pool().array().data_type(), &expected);
        assert_eq!(scalar.try_i64().unwrap(), Some(value));
        let literals = [literal, literal];
        let (run, count) =
            admit_syntax_constant_run(&literals, &expression.value_type, &Control::new(None))
                .unwrap();
        assert_eq!(count, 2);
        assert_eq!(run.array().data_type(), &expected);
        if expected == DataType::Int32 {
            let array = run
                .array()
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            assert_eq!(array.values().as_ref(), &[value as i32, value as i32]);
        } else {
            let array = run
                .array()
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            assert_eq!(array.values().as_ref(), &[value, value]);
        }
    }
}
