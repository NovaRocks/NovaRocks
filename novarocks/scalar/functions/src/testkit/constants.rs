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

use crate::{ConstantPolicy, ConstantPool, ConstantValue, FunctionValueType};
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::CompilePhase;
use std::sync::Arc;

pub fn policy() -> ConstantPolicy {
    ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 4_194_304,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 16_777_216,
        max_library_validation_bytes: 16_777_216,
    }
}
pub fn pool(array: ArrayRef, ty: FunctionValueType) -> ConstantPool {
    ConstantPool::try_new(
        Arc::new(Field::new(
            "constant",
            ty.data_type().clone(),
            ty.nullable(),
        )),
        ty,
        array.to_data(),
        policy(),
        CompilePhase::FunctionSpecialization,
        crate::binding_test_control(),
    )
    .unwrap()
}
pub fn utf8(value: &str, nullable: bool) -> ConstantValue {
    utf8_typed(value, FunctionValueType::new(DataType::Utf8, nullable))
}
pub fn utf8_typed(value: &str, ty: FunctionValueType) -> ConstantValue {
    pool(Arc::new(StringArray::from(vec![value])), ty)
        .value(0)
        .unwrap()
}
