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

//! Read inputs shared by the completion protocol, the driver and EXPLAIN.

use crate::compiler::ScanFilterDecision;
use crate::compiler::{
    ConnectorReadColumnFact, ConnectorReadLimitFact, ConnectorReadNeed, ConnectorReadPredicateFact,
    ConnectorReadRelationNeed, ConnectorReadRequestBinding, ConnectorReadStaticContract,
    ProjectedReadProperties,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadBinding, ConnectorReadMetadataKind,
    ConnectorReadRelationPayload,
};
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadReference, ExactInputVersion,
};

pub(crate) fn connector_binding() -> ConnectorReadBinding {
    let connector_name = ConnectorName::parse("iceberg").expect("connector name");
    let catalog_name = CatalogName::parse("lakehouse").expect("catalog name");
    ConnectorReadBinding::new(
        CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([3; 32])),
        connector_name,
    )
}

pub(crate) fn encoded(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    payload: &[u8],
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        payload.to_vec().into(),
    )
}

pub(crate) fn category_payload(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
) -> ConnectorEncodedPayload {
    encoded(binding, category, &[category as u8 + 1])
}

/// The driver and EXPLAIN answer every projected column in request order.
pub(crate) fn projected_read_contract(
    need: &ConnectorReadNeed,
    eligible_guarantee: ScanFilterDecision,
    coverage_evidence: Box<[u8]>,
) -> ConnectorReadStaticContract {
    let binding = connector_binding();
    let schema = need
        .columns()
        .iter()
        .map(|column| {
            ConnectorReadColumnFact::new(
                column.ordinal(),
                ConnectorColumnReference {
                    column_payload: category_payload(&binding, ConnectorCodecCategory::ReadColumn),
                },
                column.engine_type().clone(),
            )
        })
        .collect();
    read_contract(
        need,
        &binding,
        |category| category_payload(&binding, category),
        schema,
        eligible_guarantee,
        coverage_evidence,
    )
}

pub(crate) fn read_contract(
    need: &ConnectorReadNeed,
    binding: &ConnectorReadBinding,
    payload: impl Fn(ConnectorCodecCategory) -> ConnectorEncodedPayload,
    schema: Box<[ConnectorReadColumnFact]>,
    eligible_guarantee: ScanFilterDecision,
    coverage_evidence: Box<[u8]>,
) -> ConnectorReadStaticContract {
    let guarantee = if need.predicates().iter().all(|p| p.exact_eligible()) {
        eligible_guarantee
    } else {
        ScanFilterDecision::PruningOnly
    };
    ConnectorReadStaticContract {
        sql_binding: need.binding(),
        request: ConnectorReadRequestBinding::from_need(need),
        read: ConnectorReadReference {
            binding: binding.clone(),
            input_version: ExactInputVersion::try_new([9]).expect("input version"),
            relation: ConnectorReadRelationPayload::new(
                need.relation().relation_kind(),
                payload(ConnectorCodecCategory::ReadTable),
                payload(ConnectorCodecCategory::ReadView),
            ),
        },
        metadata_kind: matches!(need.relation(), ConnectorReadRelationNeed::Metadata { .. }).then(
            || {
                ConnectorReadMetadataKind::try_new("$fixture-metadata")
                    .expect("fixture metadata kind")
            },
        ),
        selection_digest: [8; 32],
        schema,
        predicates: need
            .predicates()
            .iter()
            .map(|predicate| ConnectorReadPredicateFact::new(predicate.occurrence(), guarantee))
            .collect(),
        limit: need.limit().map_or(
            ConnectorReadLimitFact::NotRequested,
            ConnectorReadLimitFact::Exact,
        ),
        provided_properties: ProjectedReadProperties::unconstrained(),
        coverage_evidence,
    }
}
