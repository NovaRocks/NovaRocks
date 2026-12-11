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

use crate::ConnectorReadRelationKind;
use std::collections::BTreeMap;

use crate::{
    CatalogHandle, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorProviderId,
    ConnectorReadBinding, ConnectorReadRelationPayload,
    ConnectorReadRelationRecipeDraft,
    ConnectorValue, Domain, ValueSet,
};
use bytes::Bytes;

use super::*;

fn recipe() -> ConnectorReadRelationRecipeDraft {
    let instance = ConnectorInstanceId::try_from_canonical("lake").unwrap();
    let binding = ConnectorReadBinding::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: instance.clone(),
        },
        CatalogHandle::new(instance, CatalogVersion::from_bytes([1; 32])),
    );
    let payload = |category| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.descriptor().provider_id.clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            Bytes::from_static(b"test"),
        )
    };
    ConnectorReadRelationRecipeDraft::try_new(
        binding.clone(),
        ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(ConnectorCodecCategory::ReadTable),
            payload(ConnectorCodecCategory::ReadView),
        ),
        vec![payload(ConnectorCodecCategory::ReadColumn)],
    )
    .unwrap()
}

#[test]
fn frozen_expression_trims_unused_call_capacity() {
    let mut arguments = Vec::with_capacity(100_000);
    arguments.push(ConnectorExpression::constant_true());
    let scan = FrozenConnectorScan::try_new(
        recipe(),
        vec![StaticScanAssignment::new(
            Arc::from("v"),
            ConnectorValueType::BigInt,
        )],
        TupleDomain::all(),
        TupleDomain::all(),
        Some(ConnectorExpression::Call {
            function: crate::ConnectorFunctionName::try_new("fixture").unwrap(),
            value_type: ConnectorValueType::Boolean,
            arguments,
        }),
        vec![],
    )
    .unwrap();
    let Some(ConnectorExpression::Call { arguments, .. }) = scan.remaining_expression() else {
        panic!("expected call")
    };
    assert_eq!(arguments.capacity(), 1);
    let canonical = scan
        .try_replace_private_recipe(scan.recipe().clone())
        .unwrap();
    assert!(Arc::ptr_eq(&scan.facts, &canonical.facts));
}

#[test]
fn rejects_aggregate_predicate_backing_over_scan_cap() {
    let values = (0..512u16)
        .map(|index| {
            let mut bytes = vec![0u8; 32 * 1024];
            bytes[..2].copy_from_slice(&index.to_be_bytes());
            ConnectorValue::Varbinary(Arc::from(bytes))
        })
        .collect();
    let domain = Domain::new(
        ValueSet::of_values(ConnectorValueType::Varbinary, values).unwrap(),
        false,
    );
    let predicate =
        TupleDomain::with_column_domains(BTreeMap::from([(ScanColumnId::new(0), domain)])).unwrap();
    assert!(matches!(
        FrozenConnectorScan::try_new(
            recipe(),
            vec![StaticScanAssignment::new(
                Arc::from("v"),
                ConnectorValueType::Varbinary,
            )],
            predicate,
            TupleDomain::all(),
            None,
            vec![],
        ),
        Err(StaticConnectorScanError::TooManyRetainedBytes)
    ));
}

#[test]
fn rejects_predicate_type_mismatch_before_binding() {
    let predicate = TupleDomain::with_column_domains(BTreeMap::from([(
        ScanColumnId::new(0),
        Domain::single_value(ConnectorValue::BigInt(1)).unwrap(),
    )]))
    .unwrap();
    assert!(matches!(
        FrozenConnectorScan::try_new(
            recipe(),
            vec![StaticScanAssignment::new(
                Arc::from("v"),
                ConnectorValueType::Varbinary,
            )],
            predicate,
            TupleDomain::all(),
            None,
            vec![],
        ),
        Err(StaticConnectorScanError::PredicateTypeMismatch)
    ));
}


mod owned;
