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

use crate::{
    ConnectorReadRelationRecipe, ConnectorReadRelationRecipeCompiler, StaticConnectorScan,
};
use bytes::Bytes;
use novarocks_connector_types::*;
use std::sync::Arc;

struct IdentityCompiler;

impl ConnectorReadRelationRecipeCompiler for IdentityCompiler {
    type Error = ConnectorReadRelationRecipeError;

    fn compile_private(
        &self,
        draft: &ConnectorReadRelationRecipeDraft,
    ) -> Result<ConnectorReadRelationRecipeDraft, Self::Error> {
        Ok(draft.clone())
    }

    fn compile_split_private(
        &self,
        _binding: &ConnectorReadBinding,
        draft: &ConnectorReadRecipeSplitDraft,
    ) -> Result<ConnectorReadRecipeSplitDraft, Self::Error> {
        Ok(draft.clone())
    }
}

fn recipe() -> ConnectorReadRelationRecipe {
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
    let draft = ConnectorReadRelationRecipeDraft::try_new(
        binding.clone(),
        ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(ConnectorCodecCategory::ReadTable),
            payload(ConnectorCodecCategory::ReadView),
        ),
        vec![payload(ConnectorCodecCategory::ReadColumn)],
    )
    .unwrap();
    ConnectorReadRelationRecipe::try_compile_with_provider(&draft, &IdentityCompiler).unwrap()
}

#[test]
fn frozen_and_compiled_scans_share_one_public_contract() {
    let compiled_recipe = recipe();
    let assignment = vec![StaticScanAssignment::new(
        Arc::from("v"),
        ConnectorValueType::BigInt,
    )];
    let frozen = FrozenConnectorScan::try_new(
        compiled_recipe.draft().clone(),
        assignment.clone(),
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        vec![StaticScanDynamicFilter::new(7, Arc::from("v"))],
    )
    .unwrap();
    let compiled = StaticConnectorScan::try_new(
        compiled_recipe,
        assignment,
        frozen.enforced_predicate().clone(),
        frozen.unenforced_predicate().clone(),
        frozen.remaining_expression().cloned(),
        frozen.dynamic_filters().to_vec(),
    )
    .unwrap();
    assert_eq!(frozen.recipe(), compiled.recipe().draft());
    assert_eq!(frozen.assignments(), compiled.assignments());
    assert_eq!(frozen.dynamic_filters(), compiled.dynamic_filters());
    assert!(matches!(
        FrozenConnectorScan::try_new(
            frozen.recipe().clone(),
            frozen.assignments().to_vec(),
            TupleDomain::all(),
            TupleDomain::all(),
            None,
            vec![StaticScanDynamicFilter::new(7, Arc::from("unknown"))],
        ),
        Err(StaticConnectorScanError::UnknownDynamicFilterVariable)
    ));
}
