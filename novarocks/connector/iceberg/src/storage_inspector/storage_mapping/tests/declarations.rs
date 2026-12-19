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

//! Inspect the private read and write declarations behind each storage mapping.

use super::super::map_column;
use super::{mappings, table};
use crate::iceberg::spec::FormatVersion;
use arrow::datatypes::DataType;
use bytes::Bytes;
use novarocks_connector_types::{
    ConnectorErrorKind, MvStorageColumnRequest, MvStoragePushdownClass,
};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionValueType, ValueKind, ValueTypeRef,
    ValueTypeStorageLifetime,
};

#[test]
fn ordinary_iceberg_declarations_distinguish_opaque_shape_and_order_preserving_text() {
    let table = table(FormatVersion::V3);
    let fields = mappings(&table);
    let types = [
        fields[0].2.read_type.clone(),
        ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 12).unwrap()),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
        fields[2].2.read_type.clone(),
        fields[3].2.read_type.clone(),
    ];
    assert!(matches!(
        types[2].kind(),
        ValueKind::Map { value, .. } if matches!(
            value.kind(), ValueKind::Struct(fields) if matches!(
                fields[0].value_type().kind(), ValueKind::Binary
            )
        )
    ));
    for (i, ((field, storage, declaration), logical_type)) in fields.iter().zip(types).enumerate() {
        let request = MvStorageColumnRequest {
            output_ordinal: i as u32,
            field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
            logical_type,
        };
        let mapped = map_column(&request, storage, !field.required, declaration).unwrap();
        assert_eq!(
            mapped.pushdown,
            [
                MvStoragePushdownClass::Identity,
                MvStoragePushdownClass::OrderPreservingInjective,
                MvStoragePushdownClass::Opaque,
                MvStoragePushdownClass::Opaque,
            ][i]
        );
        assert_eq!(mapped.declaration.storage_format_version, 3);
    }
    let (field, storage, declaration) = &fields[0];
    let request = MvStorageColumnRequest {
        output_ordinal: 0,
        field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
        logical_type: FunctionValueType::new(DataType::Int64, true)
            .value_type()
            .clone(),
    };
    assert_eq!(
        map_column(&request, storage, false, declaration)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::Unsupported
    );
}
