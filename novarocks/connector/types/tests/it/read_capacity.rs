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
    CatalogHandle, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorProviderId,
    ConnectorReadBinding, ConnectorReadRelationPayload, ConnectorReadRelationRecipeDraft,
    ConnectorValue, Domain, ValueSet,
};

use arrow_schema::{DataType, Field, Schema};
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorExpression, ConnectorReadArtifactCoverage,
    ConnectorReadDistribution, ConnectorReadInputVersion, ConnectorReadProperties,
    ConnectorReadPublicFacts, ConnectorReadStaticFacts, ConnectorValueType, FrozenConnectorRead,
    FrozenConnectorScan, MAX_STATIC_SCAN_RETAINED_BYTES, ScanColumnId, StaticConnectorScanError,
    StaticScanAssignment, StaticScanDynamicFilter, TupleDomain,
};
use novarocks_scalar_types::ValueLogicalType;
use std::sync::Arc;

fn recipe(bytes: usize) -> ConnectorReadRelationRecipeDraft {
    let instance = ConnectorInstanceId::try_from_canonical("lake").unwrap();
    let binding = ConnectorReadBinding::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: instance.clone(),
        },
        CatalogHandle::new(instance, CatalogVersion::from_bytes([1; 32])),
    );
    let payload = |category, size| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.descriptor().provider_id.clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            Bytes::from(vec![1; size]),
        )
    };
    ConnectorReadRelationRecipeDraft::try_new(
        binding.clone(),
        ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(ConnectorCodecCategory::ReadTable, bytes),
            payload(ConnectorCodecCategory::ReadView, 1),
        ),
        vec![payload(ConnectorCodecCategory::ReadColumn, 1)],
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
fn scan_and_complete_read_enforce_their_own_retained_sizes() {
    // Vary just one payload byte at each boundary so the test is independent
    // of Rust struct sizes and of the schema's allocation layout.
    let small = scan(1).unwrap();
    let scan_max = MAX_STATIC_SCAN_RETAINED_BYTES - small.retained_bytes() + 1;
    let read = FrozenConnectorRead::try_new(small, public()).unwrap();
    let read_max = MAX_STATIC_SCAN_RETAINED_BYTES - read.retained_bytes() + 1;
    assert!(read_max < scan_max);
    for gap in [1, 0] {
        assert_eq!(
            scan(scan_max - gap).unwrap().retained_bytes(),
            MAX_STATIC_SCAN_RETAINED_BYTES - gap
        );
        let complete =
            FrozenConnectorRead::try_new(scan(read_max - gap).unwrap(), public()).unwrap();
        assert_eq!(
            complete.retained_bytes(),
            MAX_STATIC_SCAN_RETAINED_BYTES - gap
        );
        let canonical = read
            .with_canonical_private_recipe(recipe(read_max - gap))
            .unwrap();
        assert_eq!(canonical.retained_bytes(), complete.retained_bytes());
    }
    assert!(matches!(
        scan(scan_max + 1),
        Err(StaticConnectorScanError::TooManyRetainedBytes)
    ));
    assert_eq!(
        FrozenConnectorRead::try_new(scan(read_max + 1).unwrap(), public())
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
    assert_eq!(
        read.with_canonical_private_recipe(recipe(read_max + 1))
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}
