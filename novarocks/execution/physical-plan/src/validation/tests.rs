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
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory as Category,
        ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName, ConnectorReadBinding,
        ConnectorReadRelationKind, ConnectorReadRelationPayload,
    };
    let selected_catalog_name = CatalogName::parse("fixture").unwrap();
    let binding = ConnectorReadBinding::new(
        CatalogHandle::new(
            selected_catalog_name.clone(),
            CatalogVersion::from_bytes([3; 32]),
        ),
        ConnectorName::parse("iceberg").unwrap(),
    );
    let payload = |category, generation, size| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.connector_name().clone(),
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

#[test]
fn an_instance_sort_cannot_use_an_ordered_lane_as_its_input_stream() {
    use crate::{LimitPhase, LocalLayout, NullOrdering, OrderingKey, SortDirection, ValueId};
    let value = ValueId::new(1);
    let mut lanes = crate::testkit::plan::singleton();
    lanes.local = LocalLayout::Hash(Box::new([value]));
    lanes.ordering = Box::new([OrderingKey {
        value,
        direction: SortDirection::Descending,
        null_ordering: NullOrdering::Last,
    }]);
    let mut single = lanes.clone();
    single.local = LocalLayout::Single;
    assert!(!properties::properties_satisfy(&lanes, &single));
    assert!(properties::properties_satisfy(&single, &single));
    assert_eq!(LimitPhase::Single.output_properties(&single), single);
    let gathered = LimitPhase::Single.output_properties(&lanes);
    assert_eq!(gathered.local, LocalLayout::Single);
    assert!(gathered.ordering.is_empty());
}
