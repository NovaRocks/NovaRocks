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

//! The declared default and original failure kind survive literal conversion.

use super::super::*;
use novarocks_failure_types::{FailureClass, FailureProjection};

#[test]
fn column_default_to_ast_literal_maps_positive_decimal_date_and_primitives() {
    let cases = [
        (
            ColumnDefault::Boolean(true),
            SqlType::Boolean,
            Literal::Bool(true),
        ),
        (ColumnDefault::Int32(7), SqlType::TinyInt, Literal::Int(7)),
        (
            ColumnDefault::Int64(i64::MAX),
            SqlType::BigInt,
            Literal::Int(i64::MAX),
        ),
        (
            ColumnDefault::Float32 {
                bits: 1.5_f32.to_bits(),
            },
            SqlType::Float,
            Literal::Float(1.5),
        ),
        (
            ColumnDefault::Float64 {
                bits: 2.5_f64.to_bits(),
            },
            SqlType::Double,
            Literal::Float(2.5),
        ),
        (
            ColumnDefault::Decimal {
                unscaled: 12_345,
                precision: 10,
                scale: 2,
            },
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
            Literal::String("123.45".to_string()),
        ),
        (
            ColumnDefault::String("value".to_string()),
            SqlType::String,
            Literal::String("value".to_string()),
        ),
        (
            ColumnDefault::Date {
                days_since_epoch: -1,
            },
            SqlType::Date,
            Literal::Date("1969-12-31".to_string()),
        ),
        (
            ColumnDefault::Binary(vec![0x00, 0xff]),
            SqlType::Binary,
            Literal::String(bytes_to_latin1_string(&[0x00, 0xff])),
        ),
    ];

    for (value, sql_type, expected) in cases {
        assert_eq!(
            column_default_to_ast_literal(&value, &sql_type),
            Ok(expected),
            "value={value:?} sql_type={sql_type:?}"
        );
    }
}

#[test]
fn rejected_literal_messages_do_not_determine_the_failure_class() {
    let error = LiteralFailure::rejected("cancelled resource exhausted numeric overflow");
    assert_eq!(error.failure_fact().class(), FailureClass::Data);
    assert_ne!(
        error.failure_fact(),
        novarocks_functions::DataFailureReason::NumericOutOfRange.failure_fact()
    );
}
