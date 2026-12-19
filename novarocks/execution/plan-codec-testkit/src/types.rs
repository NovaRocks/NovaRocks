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

use arrow::datatypes::{DataType, Field};
use novarocks_plan_codec::physical_type_v2::PackageTypeProjectionLimits;
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
use std::sync::Arc;

pub fn limits() -> PackageTypeProjectionLimits {
    PackageTypeProjectionLimits {
        max_definitions: 64,
        max_expanded_nodes: 64,
        max_string_bytes: 4096,
        max_allocation_requests: usize::MAX,
        max_allocation_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    }
}

pub fn value() -> FunctionValueType {
    let field = Arc::new(Field::new("nested", DataType::Utf8, true).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            "actual_key".to_string(),
            "original_value".to_string(),
        )]),
    ));
    FunctionValueType::try_with_logical_type(
        DataType::Struct(vec![field].into()),
        true,
        ValueLogicalType::Physical,
    )
    .unwrap()
}
