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

use super::super::*;
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_proto::physical_type_v2 as wire;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::FunctionValueType;
use novarocks_scalar_types::PureCompileControl;
use novarocks_scalar_types::ValueField;
use novarocks_scalar_types::ValueKind;
use novarocks_scalar_types::ValueLayout;
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::ValueTypeRef;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::sync::Arc;

pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn limits() -> TypeProjectionLimits {
    TypeProjectionLimits {
        max_definitions: 100_000,
        max_expanded_nodes: 1_000_000,
        max_string_bytes: 1_000_000,
    }
}

pub fn package_limits() -> PackageTypeProjectionLimits {
    PackageTypeProjectionLimits {
        max_definitions: 100_000,
        max_expanded_nodes: 1_000_000,
        max_string_bytes: 1_000_000,
        max_allocation_requests: 1_000_000,
        max_allocation_request_bytes: 1_000_000_000,
        max_coexisting_source_and_request_bytes: 1_000_000_000,
        max_work: usize::MAX / 4,
    }
}

pub fn value(kind: ValueKind, nullable: bool) -> ValueTypeRef {
    ValueTypeRef::try_new(kind, nullable, ValueTypeStorageLifetime::default()).unwrap()
}

pub fn fixture() -> FunctionValueType {
    let json = value(ValueKind::Nominal(ValueLogicalType::Json), true);
    let list = value(ValueKind::List(json), false);
    let map = value(
        ValueKind::Map {
            key: value(ValueKind::String, false),
            value: value(ValueKind::Nominal(ValueLogicalType::Hll), true),
        },
        false,
    );
    let fields = vec![
        ValueField::new("payload", list, ValueTypeStorageLifetime::default()),
        ValueField::new("states", map, ValueTypeStorageLifetime::default()),
    ]
    .into_boxed_slice();
    let semantic = value(ValueKind::Struct(fields), true);
    let layout = DataType::Struct(
        vec![
            Arc::new(Field::new(
                "payload",
                DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true))),
                false,
            )),
            Arc::new(Field::new(
                "states",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Arc::new(Field::new("key", DataType::Utf8, false)),
                                Arc::new(Field::new("value", DataType::Binary, true)),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    true,
                ),
                false,
            )),
        ]
        .into(),
    );
    FunctionValueType::try_from_value(
        semantic,
        ValueLayout::try_new(&layout, ValueTypeStorageLifetime::default()).unwrap(),
    )
    .unwrap()
}

pub fn encode(
    values: &[(u32, FunctionValueType)],
    fields: &[(u32, Arc<Field>)],
) -> wire::TypeTable {
    encode_type_table_with_fields(values, fields, limits(), &Control).unwrap()
}
