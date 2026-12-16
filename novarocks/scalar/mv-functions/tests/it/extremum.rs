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

use super::fixture::*;
use arrow_schema::{DataType, Field};
use novarocks_functions::{FunctionValueType, MvExtremumKernel};
use std::sync::Arc;

fn delta(plus: &str, minus: &str, ty: &DataType) -> FunctionValueType {
    use DataType::Int64;
    let field = |name: &str| Arc::new(Field::new(name, Int64, false));
    FunctionValueType::new(
        DataType::Struct(
            [
                field("_inserted"),
                field("_retracted"),
                Arc::new(Field::new(plus, ty.clone(), true)),
                field("_positive_count"),
                Arc::new(Field::new(minus, ty.clone(), true)),
                field("_negative_count"),
            ]
            .into(),
        ),
        false,
    )
}

#[test]
fn original_witness_width_and_retraction_lanes_follow_each_route() {
    use DataType::{Boolean, Int8, Int16, Int32, Int64};
    use MvExtremumKernel::*;
    for (route, append, plus, minus) in [
        (MinApply, false, "_positive_min", "_negative_min"),
        (MaxApply, false, "_positive_max", "_negative_max"),
        (MinAppendApply, true, "_positive_min", "_negative_min"),
        (MaxAppendApply, true, "_positive_max", "_negative_max"),
    ] {
        for ty in [Int8, Int16, Int32, Int64] {
            let mut args = vec![
                value(ty.clone(), true),
                value(Int64, true),
                value(Int64, true),
                value(Int64, true),
                argument(delta(plus, minus, &ty)),
                value(Int64, false),
            ];
            let mut fields = vec![];
            if append {
                args.push(value(Int64, false));
            } else {
                fields.push(Arc::new(Field::new("_needs_repair", Boolean, false)));
            }
            fields.extend([
                Arc::new(Field::new("_value", ty.clone(), true)),
                Arc::new(Field::new("_multiplicity", Int64, false)),
                Arc::new(Field::new("_non_nulls", Int64, false)),
            ]);
            let expected = FunctionValueType::new(DataType::Struct(fields.into()), false);
            assert_dependent(route.name(), route.function_id(), &args, &expected, false);
            args[4] = argument(delta(minus, plus, &ty));
            assert_rejected(route.name(), route.function_id(), &args);
            args[4] = argument(delta(plus, minus, &ty));
            if append {
                args.pop();
            } else {
                args.push(value(Int64, false));
            }
            assert_rejected(route.name(), route.function_id(), &args);
        }
    }
}
