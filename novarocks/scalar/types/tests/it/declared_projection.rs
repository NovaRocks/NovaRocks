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

use std::sync::Arc;

use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

#[test]
fn rounding_catalogue_checks_shared_carrier_grammar_before_cast_authoring() {
    let field = |ty, nullable| Arc::new(Field::new("v", ty, nullable));
    let error = UnionFields::try_new(
        [7, 7],
        [field(DataType::Float64, true), field(DataType::Utf8, true)],
    )
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Invalid argument error: duplicate type id: 7"
    );

    let invalid_sources = [
        DataType::Decimal128(0, 0),
        DataType::Decimal256(77, 0),
        DataType::Dictionary(Box::new(DataType::Float64), Box::new(DataType::Float64)),
        DataType::RunEndEncoded(field(DataType::Int32, true), field(DataType::Float64, true)),
        // Even an unselected child is required to be a valid carrier.
        DataType::Union(
            [
                (7, field(DataType::Float64, true)),
                (1, field(DataType::Decimal128(0, 0), true)),
            ]
            .into_iter()
            .collect(),
            UnionMode::Dense,
        ),
    ];
    for source in invalid_sources {
        assert!(
            FunctionValueType::try_from_legacy_declared_projection(
                source,
                true,
                ValueLogicalType::Physical
            )
            .is_err()
        );
    }
}
