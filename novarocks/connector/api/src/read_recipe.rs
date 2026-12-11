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

use novarocks_connector_types::{
    ConnectorCodecCategory, ConnectorCodecContractError, ConnectorEncodedPayload,
    ConnectorReadBinding, ConnectorReadRecipeSplitDraft, ConnectorReadRelationRecipeDraft,
    ConnectorReadRelationRecipeError, MAX_CONNECTOR_RECIPE_PAYLOAD_BYTES,
};
use std::{error::Error, fmt};

fn owned_payload(payload: &ConnectorEncodedPayload) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        payload.header().clone(),
        bytes::Bytes::copy_from_slice(payload.payload()),
    )
}

/// A dynamic split whose private payload was checked by the exact provider
/// compiler. Construction is sealed so a raw Task update cannot impersonate
/// a validated provider input.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadRecipeSplit(ConnectorReadRecipeSplitDraft);

impl ConnectorReadRecipeSplit {
    pub fn try_compile_with_provider<C: ConnectorReadRelationRecipeCompiler + ?Sized>(
        binding: &ConnectorReadBinding,
        draft: &ConnectorReadRecipeSplitDraft,
        compiler: &C,
    ) -> Result<Self, ConnectorReadRelationRecipeCompileError<C::Error>> {
        if binding.descriptor().instance_id != *binding.catalog_handle().catalog_name() {
            return Err(ConnectorReadRelationRecipeCompileError::Contract(
                ConnectorReadRelationRecipeError::BindingMismatch,
            ));
        }
        let check_header = |candidate: &ConnectorReadRecipeSplitDraft| {
            candidate
                .payload()
                .header()
                .validate_expected::<ConnectorCodecContractError>(
                    &binding.descriptor().provider_id,
                    binding.catalog_handle(),
                    ConnectorCodecCategory::ReadSplit,
                )
                .map_err(ConnectorReadRelationRecipeError::Header)?;
            if candidate.payload().payload().len() > MAX_CONNECTOR_RECIPE_PAYLOAD_BYTES {
                return Err(ConnectorReadRelationRecipeError::PayloadTooLarge);
            }
            Ok::<(), ConnectorReadRelationRecipeError>(())
        };
        check_header(draft).map_err(ConnectorReadRelationRecipeCompileError::Contract)?;
        let canonical = compiler
            .compile_split_private(binding, draft)
            .map_err(ConnectorReadRelationRecipeCompileError::Provider)?;
        check_header(&canonical).map_err(ConnectorReadRelationRecipeCompileError::Contract)?;
        if canonical.kind() != draft.kind()
            || canonical.facts() != draft.facts()
            || canonical.payload().header() != draft.payload().header()
        {
            return Err(ConnectorReadRelationRecipeCompileError::Contract(
                ConnectorReadRelationRecipeError::PublicFactsMismatch,
            ));
        }
        Ok(Self(ConnectorReadRecipeSplitDraft::new(
            canonical.kind(),
            owned_payload(canonical.payload()),
            canonical.facts().clone(),
        )))
    }

    pub const fn draft(&self) -> &ConnectorReadRecipeSplitDraft {
        &self.0
    }
}

/// Exact-generation pure recipe returned only after provider-private decode.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadRelationRecipe(ConnectorReadRelationRecipeDraft);

/// A pure provider codec. The caller must select this from the exact installed
/// provider binding; no runtime adapter or credential participates in compile.
pub trait ConnectorReadRelationRecipeCompiler: Send + Sync {
    type Error: Error;

    fn compile_private(
        &self,
        draft: &ConnectorReadRelationRecipeDraft,
    ) -> Result<ConnectorReadRelationRecipeDraft, Self::Error>;

    fn compile_split_private(
        &self,
        binding: &ConnectorReadBinding,
        draft: &ConnectorReadRecipeSplitDraft,
    ) -> Result<ConnectorReadRecipeSplitDraft, Self::Error>;
}

#[derive(Debug)]
pub enum ConnectorReadRelationRecipeCompileError<E: Error> {
    Contract(ConnectorReadRelationRecipeError),
    Provider(E),
}

impl<E: Error> fmt::Display for ConnectorReadRelationRecipeCompileError<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Contract(error) => fmt::Display::fmt(error, formatter),
            Self::Provider(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl<E: Error> Error for ConnectorReadRelationRecipeCompileError<E> {}

impl ConnectorReadRelationRecipe {
    /// The only safe constructor: provider-private validation followed by a
    /// neutral check that canonicalization preserved exact public facts.
    pub fn try_compile_with_provider<C: ConnectorReadRelationRecipeCompiler + ?Sized>(
        draft: &ConnectorReadRelationRecipeDraft,
        compiler: &C,
    ) -> Result<Self, ConnectorReadRelationRecipeCompileError<C::Error>> {
        let canonical = compiler
            .compile_private(draft)
            .map_err(ConnectorReadRelationRecipeCompileError::Provider)?;
        Self::validate_canonical_public_headers(draft, &canonical)
            .map_err(ConnectorReadRelationRecipeCompileError::Contract)?;
        Ok(Self(canonical))
    }

    pub(crate) fn validate_canonical_public_headers(
        draft: &ConnectorReadRelationRecipeDraft,
        canonical: &ConnectorReadRelationRecipeDraft,
    ) -> Result<(), ConnectorReadRelationRecipeError> {
        Self::validate_canonical_header_shape(draft, canonical)?;
        if canonical
            .columns()
            .iter()
            .zip(draft.columns().iter())
            .any(|(canonical, original)| canonical.header() != original.header())
        {
            return Err(ConnectorReadRelationRecipeError::PublicFactsMismatch);
        }
        Ok(())
    }

    pub(crate) fn validate_canonical_header_shape(
        draft: &ConnectorReadRelationRecipeDraft,
        canonical: &ConnectorReadRelationRecipeDraft,
    ) -> Result<(), ConnectorReadRelationRecipeError> {
        if canonical.binding() != draft.binding() {
            return Err(ConnectorReadRelationRecipeError::BindingMismatch);
        }
        if canonical.relation().kind() != draft.relation().kind()
            || canonical.columns().len() != draft.columns().len()
            || canonical.relation().table().header() != draft.relation().table().header()
            || canonical.relation().view().header() != draft.relation().view().header()
        {
            return Err(ConnectorReadRelationRecipeError::PublicFactsMismatch);
        }
        Ok(())
    }

    pub const fn draft(&self) -> &ConnectorReadRelationRecipeDraft {
        &self.0
    }

    pub fn validate_binding(
        &self,
        binding: &ConnectorReadBinding,
    ) -> Result<(), ConnectorReadRelationRecipeError> {
        if self.0.binding() == binding {
            Ok(())
        } else {
            Err(ConnectorReadRelationRecipeError::BindingMismatch)
        }
    }
}

impl AsRef<ConnectorReadRelationRecipeDraft> for ConnectorReadRelationRecipe {
    fn as_ref(&self) -> &ConnectorReadRelationRecipeDraft {
        self.draft()
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use novarocks_connector_types::*;

    use super::*;
    use novarocks_connector_types::{
        CatalogHandle, CatalogVersion, ConnectorEnvelopeHeader, ConnectorInstanceDescriptor,
        ConnectorInstanceId, ConnectorProviderId, ConnectorReadRelationKind,
    };

    pub(super) fn binding(version: u8) -> ConnectorReadBinding {
        let instance_id = ConnectorInstanceId::try_from_canonical("lake").unwrap();
        ConnectorReadBinding::new(
            ConnectorInstanceDescriptor {
                provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
                instance_id: instance_id.clone(),
            },
            CatalogHandle::new(instance_id, CatalogVersion::from_bytes([version; 32])),
        )
    }

    pub(super) fn payload(
        binding: &ConnectorReadBinding,
        category: ConnectorCodecCategory,
        bytes: Bytes,
    ) -> ConnectorEncodedPayload {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.descriptor().provider_id.clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            bytes,
        )
    }

    fn draft() -> ConnectorReadRelationRecipeDraft {
        let binding = binding(1);
        ConnectorReadRelationRecipeDraft::try_new(
            binding.clone(),
            ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::Table,
                payload(
                    &binding,
                    ConnectorCodecCategory::ReadTable,
                    Bytes::from_static(b"table"),
                ),
                payload(
                    &binding,
                    ConnectorCodecCategory::ReadView,
                    Bytes::from_static(b"view"),
                ),
            ),
            vec![],
        )
        .unwrap()
    }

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

    #[test]
    fn exact_generation_is_required_at_rehydrate() {
        let recipe =
            ConnectorReadRelationRecipe::try_compile_with_provider(&draft(), &IdentityCompiler)
                .unwrap();
        assert_eq!(recipe.validate_binding(&binding(1)), Ok(()));
        assert_eq!(
            recipe.validate_binding(&binding(2)),
            Err(ConnectorReadRelationRecipeError::BindingMismatch)
        );
    }

    #[test]
    fn dynamic_split_requires_the_exact_provider_binding() {
        let current = binding(1);
        let facts =
            ConnectorReadRecipeSplitFacts::try_new(true, Vec::new(), None::<&str>, 100, 1).unwrap();
        let draft = ConnectorReadRecipeSplitDraft::new(
            ConnectorReadRecipeSplitKind::Data,
            payload(
                &current,
                ConnectorCodecCategory::ReadSplit,
                Bytes::from_static(b"split"),
            ),
            facts,
        );
        let validated = ConnectorReadRecipeSplit::try_compile_with_provider(
            &current,
            &draft,
            &IdentityCompiler,
        )
        .unwrap();
        assert_eq!(validated.draft(), &draft);
        assert!(matches!(
            ConnectorReadRecipeSplit::try_compile_with_provider(
                &binding(2),
                &draft,
                &IdentityCompiler,
            ),
            Err(ConnectorReadRelationRecipeCompileError::Contract(
                ConnectorReadRelationRecipeError::Header(
                    ConnectorCodecContractError::CatalogMismatch
                )
            ))
        ));
    }

    #[test]
    fn draft_rejects_cross_generation_and_oversized_payload() {
        let original = draft();
        let other = binding(2);
        let relation = ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            original.relation().table().clone(),
            payload(
                &other,
                ConnectorCodecCategory::ReadView,
                Bytes::from_static(b"view"),
            ),
        );
        assert_eq!(
            ConnectorReadRelationRecipeDraft::try_new(binding(1), relation, vec![]),
            Err(ConnectorReadRelationRecipeError::Header(
                ConnectorCodecContractError::CatalogMismatch
            ))
        );
        let current = binding(1);
        let oversized = payload(
            &current,
            ConnectorCodecCategory::ReadTable,
            Bytes::from(vec![0; MAX_CONNECTOR_RECIPE_PAYLOAD_BYTES + 1]),
        );
        let relation = ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            oversized,
            payload(&current, ConnectorCodecCategory::ReadView, Bytes::new()),
        );
        assert_eq!(
            ConnectorReadRelationRecipeDraft::try_new(current, relation, vec![]),
            Err(ConnectorReadRelationRecipeError::PayloadTooLarge)
        );
    }

    #[test]
    fn split_facts_have_hard_bounds() {
        assert_eq!(
            ConnectorReadRecipeSplitFacts::try_new(
                true,
                vec![],
                None::<&str>,
                MAX_CONNECTOR_RECIPE_SPLIT_WEIGHT + 1,
                0,
            ),
            Err(ConnectorReadRelationRecipeError::InvalidSplitFacts)
        );
        assert_eq!(
            ConnectorReadRecipeSplitFacts::try_new(
                true,
                vec![],
                None::<&str>,
                1,
                MAX_CONNECTOR_RECIPE_BYTES as u64 + 1,
            ),
            Err(ConnectorReadRelationRecipeError::InvalidSplitFacts)
        );
    }
}
