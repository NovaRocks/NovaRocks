// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The private binding step must propagate an engine-authored mismatch even
//! when an external declaration could fail with the same error kind.

use super::*;
use novarocks_connector_api::connector::DiscoveryTableColumnsUnavailable;
use novarocks_scalar_types::ValueTypeStorageLifetime;

#[test]
fn ordinary_storage_mapping_keeps_the_original_width_error() {
    let width = PrimitiveType::Fixed(i32::MAX as u64 + 1);
    let Failure::Connector(original) = primitive_layout(&width, None).unwrap_err() else {
        panic!("expected width failure")
    };
    assert_eq!(DiscoveryTableColumnsUnavailable::stage(&original), None);
    let Failure::Connector(discovery) = primitive_layout_for(
        &width,
        None,
        DeclarationPurpose::Storage(StoragePurpose::Discovery),
    )
    .unwrap_err() else {
        panic!("expected width failure")
    };
    assert!(DiscoveryTableColumnsUnavailable::stage(&discovery).is_some());
    assert_eq!(
        DiscoveryTableColumnsUnavailable::restore(discovery),
        original
    );
}

#[test]
fn semantic_layout_disagreement_does_not_authorize_skipping_a_table() {
    let storage = ValueTypeStorageLifetime::pure();
    let semantic =
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int32), false, storage.clone()).unwrap();
    let layout = ValueLayout::try_from_normalized_arrow(DataType::Boolean, storage).unwrap();
    let Failure::Connector(error) = bind_layout(semantic, layout).unwrap_err() else {
        panic!("expected binding failure")
    };
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(DiscoveryTableColumnsUnavailable::stage(&error), None);
}
