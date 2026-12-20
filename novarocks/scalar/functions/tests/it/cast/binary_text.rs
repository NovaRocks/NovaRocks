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

//! Binary-to-Utf8 casts with fixed UTF-8 and NULL expectations.

use crate::fixtures::RecipeControl;
use arrow_array::{Array, ArrayRef, BinaryArray};
use arrow_schema::DataType;
use novarocks_functions::{
    CastOperation, CastRowResult, EvaluatedArgument, PreparedCastRecipe, SelectedValues, Selection,
};
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};
use std::sync::Arc;

fn input() -> ArrayRef {
    Arc::new(
        BinaryArray::from(vec![
            Some(b"pad".as_slice()),
            Some("你好\0🙂".as_bytes()),
            Some(b"".as_slice()),
            Some(b"\xffa".as_slice()),
            None,
            Some(b"tail".as_slice()),
        ])
        .slice(1, 4),
    )
}

const EXPECTED: [Option<&str>; 4] = [Some("你好\0🙂"), Some(""), None, None];

#[test]
fn binary_text_oracle_exact_profile_source_nullability_policies_every_byte_slice_and_selection() {
    let values = input();
    for nullable in [false, true] {
        for policy in [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ] {
            for allow in [false, true] {
                let recipe = PreparedCastRecipe::try_new(
                    CastOperation::Carrier,
                    &FunctionValueType::new(DataType::Binary, nullable),
                    &FunctionValueType::new(DataType::Utf8, true),
                    policy,
                    allow,
                    None,
                    &RecipeControl,
                )
                .unwrap();
                for (source, expected_rows) in [
                    (values.clone(), &EXPECTED[..]),
                    (values.slice(0, 0), &[][..]),
                    (
                        Arc::new(BinaryArray::from(vec![Some(
                            (0u8..=255).collect::<Vec<_>>().as_slice(),
                        )])) as ArrayRef,
                        &[None][..],
                    ),
                ] {
                    assert_eq!(source.len(), expected_rows.len());
                    for (row, expected) in expected_rows.iter().enumerate() {
                        if source.is_null(row) && !nullable {
                            continue;
                        }
                        let expected = expected
                            .map_or(CastRowResult::Null, |text| CastRowResult::Text(text.into()));
                        assert_eq!(
                            recipe
                                .evaluate_row(
                                    EvaluatedArgument::Column(&source),
                                    row,
                                    row,
                                    &RecipeControl
                                )
                                .unwrap(),
                            expected
                        );
                    }
                }
                let rows = [0, 2];
                let selected = Selection::try_sparse(values.len(), &rows).unwrap();
                let compact_array: ArrayRef = Arc::new(BinaryArray::from(vec![
                    Some("你好\0🙂".as_bytes()),
                    Some(b"\xffa".as_slice()),
                ]));
                let compact = SelectedValues::try_new(
                    selected,
                    &DataType::Binary,
                    compact_array,
                    Box::default(),
                )
                .unwrap();
                for (ordinal, row) in selected.iter().enumerate() {
                    let expected = EXPECTED[row]
                        .map_or(CastRowResult::Null, |text| CastRowResult::Text(text.into()));
                    assert_eq!(
                        recipe
                            .evaluate_row(
                                EvaluatedArgument::Column(&values),
                                ordinal,
                                row,
                                &RecipeControl
                            )
                            .unwrap(),
                        expected
                    );
                    assert_eq!(
                        recipe
                            .evaluate_row(
                                EvaluatedArgument::SelectedColumn(&compact),
                                ordinal,
                                row,
                                &RecipeControl
                            )
                            .unwrap(),
                        expected
                    );
                }
            }
        }
    }
}
