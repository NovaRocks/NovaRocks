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

//! Check connector envelope identity and payloads directly in the private validation context.

mod indexes;
mod mark_join;

use super::*;
#[test]
fn large_private_payloads_keep_their_original_envelope_checks() {
    use crate::{ConnectorColumnReference, ConnectorReadReference, ExactInputVersion};
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion,
        ConnectorCodecCategory as Category, ConnectorEncodedPayload, ConnectorEnvelopeHeader,
        ConnectorName, ConnectorReadBinding, ConnectorReadRelationKind,
        ConnectorReadRelationPayload,
    };
    let selected_catalog_name = CatalogName::parse("fixture").unwrap();
    let binding = ConnectorReadBinding::new(
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: selected_catalog_name.clone(),
        },
        CatalogHandle::new(
            selected_catalog_name.clone(),
            CatalogVersion::from_bytes([3; 32]),
        ),
    );
    let payload = |category, generation, size| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.descriptor().connector_name.clone(),
                CatalogHandle::new(
                    selected_catalog_name.clone(),
                    CatalogVersion::from_bytes([generation; 32]),
                ),
                category,
            ),
            vec![1; size].into(),
        )
    };
    let size = 17 * 1024 * 1024;
    let read = ConnectorReadReference {
        binding: binding.clone(),
        input_version: ExactInputVersion::try_new(vec![9]).unwrap(),
        relation: ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(Category::ReadTable, 3, size),
            payload(Category::ReadView, 3, size),
        ),
    };
    let mut valid = ValidationContext::new();
    validate_read_reference(&read, "read", &mut valid);
    let column = |column_payload| ConnectorColumnReference { column_payload };
    validate_column_reference(
        Some(&read),
        &column(payload(Category::ReadColumn, 3, size)),
        "column",
        &mut valid,
    );
    validate_encoded_payload(
        None,
        &payload(Category::WriteHandle, 3, size),
        &[Category::WriteHandle],
        "writer",
        &mut valid,
    );
    assert!(valid.into_vec().is_empty());
    for invalid in [
        payload(Category::ReadColumn, 4, 1),
        payload(Category::ReadTable, 3, 1),
        payload(Category::ReadColumn, 3, 0),
    ] {
        let mut errors = ValidationContext::new();
        validate_column_reference(Some(&read), &column(invalid), "column", &mut errors);
        assert_eq!(errors.into_vec().len(), 1);
    }
}
