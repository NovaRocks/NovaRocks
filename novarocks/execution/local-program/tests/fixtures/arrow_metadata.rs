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

use arrow_schema::{DataType, FieldRef};
use novarocks_local_program::arrow_metadata_owner::{
    ArrowMetadataOwner, FieldMetadataOrigins, MetadataOwnedField, MetadataOwnerLimits,
};

pub(super) fn limits() -> MetadataOwnerLimits {
    MetadataOwnerLimits {
        entries: 64,
        construction_bytes: 1024 * 1024,
    }
}

pub(super) fn metadata() -> ArrowMetadataOwner {
    ArrowMetadataOwner::try_new(
        vec![
            ("logical_type".into(), "JSON".into()),
            ("source".into(), "中文/metadata".into()),
        ],
        limits(),
    )
    .unwrap()
}

pub(super) fn field(name: &str, data_type: DataType) -> MetadataOwnedField {
    metadata().into_field(name.into(), data_type, true)
}

fn pointers(origins: &FieldMetadataOrigins) -> Vec<usize> {
    origins
        .owners()
        .iter()
        .map(|owner| Arc::as_ptr(owner.field()) as usize)
        .collect()
}

pub(super) fn assert_exact_owners(origins: &FieldMetadataOrigins, fields: &[FieldRef]) {
    let mut expected = fields
        .iter()
        .map(|field| Arc::as_ptr(field) as usize)
        .collect::<Vec<_>>();
    expected.sort_unstable();
    expected.dedup();
    assert_eq!(pointers(origins), expected);
    for field in fields {
        let owner = origins.owner_for(field).unwrap();
        assert!(Arc::ptr_eq(owner.field(), field));
        assert_eq!(
            origins.metadata_bytes_for(field),
            owner.backing_bytes_for(field)
        );
    }
}
