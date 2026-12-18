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

use arrow_schema::{DataType, Fields};
use novarocks_local_program::arrow_metadata_owner::{
    FieldMetadataOrigins, MetadataOwnerError, MetadataOwnerLimits,
};

#[path = "../fixtures/arrow_metadata.rs"]
mod fixtures;

use super::tracked;
use fixtures::{assert_exact_owners, field, metadata};

#[test]
fn field_and_schema_derivation_reject_before_any_metadata_copy_allocation() {
    let source = field("source", DataType::Int32);
    let schema = metadata().into_schema(vec![Arc::clone(source.field())].into());
    for bound in [
        MetadataOwnerLimits {
            entries: 1,
            construction_bytes: usize::MAX,
        },
        MetadataOwnerLimits {
            entries: 64,
            construction_bytes: 0,
        },
    ] {
        let (result, calls, bytes) = tracked(|| source.derive_field(DataType::Int32, false, bound));
        assert_eq!(result.unwrap_err(), MetadataOwnerError::CapacityExceeded);
        assert_eq!((calls, bytes), (0, 0));
        let fields: Fields = vec![Arc::clone(source.field())].into();
        let (result, calls, bytes) = tracked(|| schema.derive_schema(fields, bound));
        assert_eq!(result.unwrap_err(), MetadataOwnerError::CapacityExceeded);
        assert_eq!((calls, bytes), (0, 0));
    }
    // Rejection leaves original maps and their exact owner tokens intact.
    assert_eq!(source.field().metadata().len(), 2);
    assert!(source.backing_bytes_for(source.field()).is_some());
    assert_eq!(schema.schema().metadata().len(), 2);
}

#[test]
fn origins_sort_dedup_and_lookup_by_exact_identity_without_copying_maps() {
    let a = field("a", DataType::Int32);
    let b = field("b", DataType::Int32);
    let owners = vec![b.clone(), a.clone(), b.clone(), a.clone()];
    let origins = FieldMetadataOrigins::try_new(owners, 4).unwrap();
    assert_exact_owners(&origins, &[Arc::clone(a.field()), Arc::clone(b.field())]);
    let structural_copy = Arc::new(a.field().as_ref().clone());
    let (found, calls, bytes) = tracked(|| {
        (
            origins.owner_for(a.field()).is_some(),
            origins.metadata_bytes_for(&structural_copy),
        )
    });
    assert_eq!(found, (true, None));
    assert_eq!((calls, bytes), (0, 0));
    // The input work bound is checked before deduplication.
    assert_eq!(
        FieldMetadataOrigins::try_new(vec![a.clone(), a], 1).unwrap_err(),
        MetadataOwnerError::CapacityExceeded,
    );
}
