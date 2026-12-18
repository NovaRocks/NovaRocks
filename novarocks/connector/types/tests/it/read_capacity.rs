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

use novarocks_connector_types::ConnectorReadRelationKind;
use std::collections::BTreeMap;

use bytes::Bytes;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
    ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName, ConnectorReadBinding,
    ConnectorReadRelationPayload, ConnectorReadRelationRecipeDraft, ConnectorValue, Domain,
    ValueSet,
};

use arrow_schema::{DataType, Field, Schema};
use novarocks_connector_types::{
    ConnectorExpression, ConnectorReadArtifactCoverage, ConnectorReadDistribution,
    ConnectorReadInputVersion, ConnectorReadProperties, ConnectorReadPublicFacts,
    ConnectorReadStaticFacts, ConnectorValueType, FrozenConnectorRead, FrozenConnectorScan,
    ScanColumnId, StaticConnectorScanError, StaticScanAssignment, StaticScanDynamicFilter,
    TupleDomain,
};
use novarocks_scalar_types::ValueLogicalType;
use std::sync::Arc;

fn recipe(bytes: usize) -> ConnectorReadRelationRecipeDraft {
    let selected_catalog_name = CatalogName::try_from_canonical("lake").unwrap();
    let binding = ConnectorReadBinding::new(
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: selected_catalog_name.clone(),
        },
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([1; 32])),
    );
    let payload = |category, byte| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.descriptor().connector_name.clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            Bytes::from(vec![byte; bytes]),
        )
    };
    ConnectorReadRelationRecipeDraft::try_new(
        binding.clone(),
        ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(ConnectorCodecCategory::ReadTable, 1),
            payload(ConnectorCodecCategory::ReadView, 2),
        ),
        vec![payload(ConnectorCodecCategory::ReadColumn, 3)],
    )
    .unwrap()
}

fn scan(bytes: usize) -> Result<FrozenConnectorScan, StaticConnectorScanError> {
    let predicate = |v| {
        TupleDomain::with_column_domains(BTreeMap::from([(
            ScanColumnId::new(0),
            Domain::new(
                ValueSet::of_values(ConnectorValueType::BigInt, vec![ConnectorValue::BigInt(v)])
                    .unwrap(),
                false,
            ),
        )]))
        .unwrap()
    };
    FrozenConnectorScan::try_new(
        recipe(bytes),
        vec![StaticScanAssignment::new(
            Arc::from("v"),
            ConnectorValueType::BigInt,
        )],
        predicate(1),
        predicate(1),
        Some(ConnectorExpression::constant_true()),
        vec![StaticScanDynamicFilter::new(1, Arc::from("v"))],
    )
}

fn public() -> ConnectorReadPublicFacts {
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![]).unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )
    .unwrap();
    ConnectorReadPublicFacts::try_new(
        source,
        None,
        Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        vec![ValueLogicalType::Physical],
    )
    .unwrap()
}

#[test]
fn large_distinct_payloads_remain_ordered_and_accounted_after_canonicalization() {
    let small = FrozenConnectorRead::try_new(scan(1).unwrap(), public()).unwrap();
    let size = 22 * 1024 * 1024;
    let large = FrozenConnectorRead::try_new(scan(size).unwrap(), public()).unwrap();
    let actual = large.scan().recipe();
    assert_eq!(actual.payload_bytes(), size * 3);
    for (payload, byte) in [
        (actual.relation().table(), 1),
        (actual.relation().view(), 2),
        (&actual.columns()[0], 3),
    ] {
        assert_eq!(payload.payload().len(), size);
        assert!(payload.payload().iter().all(|v| *v == byte));
    }
    assert_eq!(
        large.retained_bytes(),
        small.retained_bytes() + 3 * (size - 1)
    );
    assert_eq!(
        large.scan().retained_bytes(),
        small.scan().retained_bytes() + 3 * (size - 1)
    );
    let canonical = small.with_canonical_private_recipe(actual.clone()).unwrap();
    assert_eq!(canonical, large);
}
