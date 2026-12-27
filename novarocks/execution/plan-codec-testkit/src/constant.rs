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

use crate::Control;
use arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, LargeListArray, ListArray, MapArray, StringArray,
    StructArray,
};
use arrow::datatypes::{DataType, Field};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use novarocks_functions::{ConstantPool, ConstantValidation};
use novarocks_physical_plan::ConstantPoolId;
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::ipc_flat_pool_v2::{FlatPoolWriteFacts, FlatPoolWriteLimits};
use novarocks_plan_codec::ipc_recursive_pool_v2::RecursivePoolWriteLimits;
use novarocks_plan_codec::physical_constant_v2::{
    ConstantWriteProjectionLimits, PhysicalConstantCodecError,
    prepare_constant_record_write_with_host_in,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, NR_LOGICAL_TYPE_KEY, ValueLogicalType,
};
use std::sync::Arc;

pub fn limits() -> ConstantWriteProjectionLimits {
    let flat = FlatPoolWriteLimits {
        max_rows: 4096,
        max_buffer_descriptors: 4096,
        max_body_bytes: 8 * 1024 * 1024,
        max_encoded_stream_bytes: 16 * 1024 * 1024,
        max_new_allocation_request_bytes: 128 * 1024 * 1024,
        max_coexisting_source_and_request_bytes: 256 * 1024 * 1024,
        max_cumulative_library_work: usize::MAX,
    };
    ConstantWriteProjectionLimits {
        flat,
        recursive: RecursivePoolWriteLimits {
            flat,
            max_field_nodes: 4096,
            max_total_rows: 65536,
        },
    }
}
fn policy() -> ConstantValidation {
    novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
        max_rows: 4096,
        max_array_nodes: 4096,
        max_logical_elements: 65536,
        max_retained_buffer_bytes: 8 * 1024 * 1024,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 8,
        max_metadata_bytes: 65536,
        max_library_validation_work: 32 * 1024 * 1024,
        max_library_validation_bytes: 32 * 1024 * 1024,
    })
}
pub fn pool(array: ArrayRef, logical: ValueLogicalType) -> ConstantPool {
    let ty =
        FunctionValueType::try_with_logical_type(array.data_type().clone(), true, logical).unwrap();
    let mut metadata =
        std::collections::HashMap::from([("original".to_string(), "field_metadata".to_string())]);
    if logical == ValueLogicalType::LargeInt {
        metadata.insert(NR_LOGICAL_TYPE_KEY.into(), "largeint".into());
    }
    let field =
        Arc::new(Field::new("original", array.data_type().clone(), true).with_metadata(metadata));
    ConstantPool::try_new(
        field,
        ty,
        array.to_data(),
        policy(),
        CompilePhase::Decode,
        &Control::new(None),
    )
    .unwrap()
}
pub fn fixtures() -> Vec<ConstantPool> {
    let text = Arc::new(Field::new("text", DataType::Utf8, true).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            "nested_source".into(),
            "retained".into(),
        )]),
    ));
    let values: ArrayRef = Arc::new(StructArray::new(
        vec![text, Arc::new(Field::new("number", DataType::Int32, true))].into(),
        vec![
            Arc::new(StringArray::from(vec![
                Some("unused"),
                Some("a"),
                None,
                Some("z"),
            ])),
            Arc::new(Int32Array::from(vec![Some(0), None, Some(2), Some(3)])),
        ],
        None,
    ));
    let list: ArrayRef = Arc::new(
        ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 3, 4])),
            Arc::clone(&values),
            Some(NullBuffer::from(vec![true, true, false])),
        )
        .slice(1, 2),
    );
    let large: ArrayRef = Arc::new(
        LargeListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 3, 4])),
            values,
            None,
        )
        .slice(1, 2),
    );
    let entries = StructArray::new(
        vec![
            Arc::new(Field::new("key", DataType::Utf8, false)),
            Arc::new(Field::new("value", DataType::Int32, true)),
        ]
        .into(),
        vec![
            Arc::new(StringArray::from(vec!["unused", "a", "b", "c"])),
            Arc::new(Int32Array::from(vec![Some(0), Some(1), None, Some(3)])),
        ],
        None,
    );
    let map: ArrayRef = Arc::new(
        MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 3, 4])),
            entries,
            None,
            false,
        )
        .slice(1, 2),
    );
    let structure: ArrayRef = Arc::new(StructArray::new(
        vec![
            Arc::new(Field::new("list", large.data_type().clone(), true)),
            Arc::new(Field::new("flag", DataType::Boolean, true)),
        ]
        .into(),
        vec![
            Arc::clone(&large),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
        ],
        None,
    ));
    let mut pools = vec![
        pool(
            Arc::new(StringArray::from(vec![Some("a\0中"), None, Some("z")])),
            ValueLogicalType::Physical,
        ),
        pool(
            Arc::new(StringArray::from(Vec::<Option<&str>>::new())),
            ValueLogicalType::Physical,
        ),
        pool(list, ValueLogicalType::Physical),
        pool(large, ValueLogicalType::Physical),
        pool(map, ValueLogicalType::Physical),
        pool(structure, ValueLogicalType::Physical),
    ];
    pools.push(pool(
        novarocks_functions::largeint::array_from_i128(&[Some(i128::MIN), None, Some(i128::MAX)])
            .unwrap(),
        ValueLogicalType::LargeInt,
    ));
    pools
}
pub fn source(pool: &ConstantPool) -> usize {
    // Explicit finite original-source fixture envelope, not actual retained heap.
    1024 * 1024 + usize::try_from(pool.resource_facts().retained_buffer_capacity_bytes).unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Prepare,
    Emit,
}
pub type Receipt = (u32, Option<u32>, Option<u32>, i32, Vec<u8>);
pub fn workflow<H>(
    pool: &ConstantPool,
    control: &Control,
    host: &mut impl FnMut(Stage, &FlatPoolWriteFacts) -> Result<(), AdmissionRefusal<H>>,
) -> Result<Receipt, ProjectionFailure<PhysicalConstantCodecError, H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
    let token = prepare_constant_record_write_with_host_in(
        ConstantPoolId::new(u32::MAX),
        7,
        27,
        pool,
        source(pool),
        limits(),
        &mut |facts| host(Stage::Prepare, facts),
        &mut work,
    )?;
    let record = token.emit_with_host_in(&mut |facts| host(Stage::Emit, facts), &mut work)?;
    work.finish()?;
    Ok((
        record.id,
        record.value_type_id,
        record.source_field_id,
        record.compression,
        record.arrow_ipc,
    ))
}
