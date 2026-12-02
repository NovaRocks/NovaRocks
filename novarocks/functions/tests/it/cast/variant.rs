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

use super::LargeIntConversionControl;
use arrow_array::{Array, ArrayRef, Int64Array, LargeBinaryArray};
use arrow_schema::DataType;
use novarocks_functions::{
    CastPrepareError, DataFailureReason, EvaluatedArgument, PreparedCastRecipe, Selection,
};
use novarocks_type_contract::{FunctionValueType, TrinoCastMode, ValueLogicalType};
use std::sync::Arc;

#[test]
fn variant_cast_numeric_row_failures_are_explicit_only() {
    let source = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let result = FunctionValueType::new(DataType::Int64, true);
    let control = LargeIntConversionControl;
    assert!(matches!(
        PreparedCastRecipe::try_new_trino(&source, &result, TrinoCastMode::Implicit, &control),
        Err(CastPrepareError::Illegal)
    ));

    let integer = [5, 0, 0, 0, 1, 0, 0, 12, 7];
    // DECIMAL4 1.5 has no exact BIGINT representation.
    let fraction = [9, 0, 0, 0, 1, 0, 0, 32, 1, 15, 0, 0, 0];
    let value: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(integer.as_slice()),
        Some(fraction.as_slice()),
        None,
    ]));

    for mode in [TrinoCastMode::Explicit, TrinoCastMode::Try] {
        let recipe = PreparedCastRecipe::try_new_trino(&source, &result, mode, &control).unwrap();
        let converted = recipe
            .evaluate_selected(
                EvaluatedArgument::Column(&value),
                Selection::all(value.len()),
                &[],
                &control,
            )
            .unwrap();
        assert_eq!(
            converted
                .values()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some(7), None, None]
        );
        if mode == TrinoCastMode::Explicit {
            let [failure] = converted.errors() else {
                panic!("one exact decimal rejection");
            };
            assert_eq!(failure.selected_ordinal(), 1);
            assert_eq!(
                failure.reason(),
                DataFailureReason::Domain(
                    novarocks_function_contract::kernel_failure::INVALID_CAST_ARGUMENT
                )
            );
        } else {
            assert!(converted.errors().is_empty());
        }
    }
}
