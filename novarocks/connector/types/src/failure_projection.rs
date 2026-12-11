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

//! Projection of this crate's frozen Connector contract failures.
use crate::*;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, ResourceDimension, ResourceFacts,
    ResourceScope, domain,
};
use std::num::NonZeroU16;
#[derive(Clone, Copy)]
#[repr(u16)]
enum ContractReason {
    // Codes 100 and 104 were the retired execution codec revision checks.
    CodecProvider = 101,
    CodecCatalog = 102,
    CodecCategory = 103,
    RecipeBinding = 110,
    RecipeFacts = 111,
    RecipeSplits = 112,
    // Code 113 was the retired fixed read-recipe column count.
    RecipePayload = 114,
    RecipeBytes = 115,
    ScanEmpty = 120,
    // Code 121 was the retired fixed scan assignment count.
    ScanColumns = 122,
    ScanVariable = 123,
    ScanDuplicateVariable = 124,
    ScanPredicateColumn = 125,
    ScanPredicateType = 126,
    ScanExpression = 127,
    ScanExpressionVariable = 128,
    ScanExpressionType = 129,
    ScanDuplicateFilter = 130,
    ScanFilterVariable = 131,
    ScanBytes = 133,
}
fn fact(reason: ContractReason, class: FailureClass) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(domain::CONNECTOR, NonZeroU16::new(reason as u16).unwrap()),
    )
}
fn bound(reason: ContractReason, dimension: ResourceDimension, limit: usize) -> FailureFact {
    fact(reason, FailureClass::Resource).with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Request),
        dimension,
        requested: None,
        required_growth: None,
        limit: u64::try_from(limit).ok(),
        live: None,
        committed: None,
    })
}
impl FailureProjection for ConnectorCodecContractError {
    fn failure_fact(&self) -> FailureFact {
        let reason = match self {
            Self::ProviderMismatch => ContractReason::CodecProvider,
            Self::CatalogMismatch => ContractReason::CodecCatalog,
            Self::CategoryMismatch => ContractReason::CodecCategory,
        };
        fact(reason, FailureClass::Invariant)
    }
}
impl FailureProjection for ConnectorReadRelationRecipeError {
    fn failure_fact(&self) -> FailureFact {
        let reason = match self {
            Self::Header(source) => return source.failure_fact(),
            Self::BindingMismatch => ContractReason::RecipeBinding,
            Self::PublicFactsMismatch => ContractReason::RecipeFacts,
            Self::InvalidSplitFacts => ContractReason::RecipeSplits,
            Self::PayloadTooLarge => {
                return bound(
                    ContractReason::RecipePayload,
                    ResourceDimension::Bytes,
                    MAX_CONNECTOR_RECIPE_PAYLOAD_BYTES,
                );
            }
            Self::RecipeTooLarge => {
                return bound(
                    ContractReason::RecipeBytes,
                    ResourceDimension::Bytes,
                    MAX_CONNECTOR_RECIPE_BYTES,
                );
            }
        };
        fact(reason, FailureClass::Invariant)
    }
}
impl FailureProjection for StaticConnectorScanError {
    fn failure_fact(&self) -> FailureFact {
        let reason = match self {
            Self::EmptyAssignments => ContractReason::ScanEmpty,
            Self::RecipeColumnMismatch => ContractReason::ScanColumns,
            Self::InvalidVariable => ContractReason::ScanVariable,
            Self::DuplicateVariable => ContractReason::ScanDuplicateVariable,
            Self::InvalidPredicateColumn => ContractReason::ScanPredicateColumn,
            Self::PredicateTypeMismatch => ContractReason::ScanPredicateType,
            Self::InvalidExpression => ContractReason::ScanExpression,
            Self::UnknownExpressionVariable => ContractReason::ScanExpressionVariable,
            Self::ExpressionTypeMismatch => ContractReason::ScanExpressionType,
            Self::DuplicateDynamicFilter => ContractReason::ScanDuplicateFilter,
            Self::UnknownDynamicFilterVariable => ContractReason::ScanFilterVariable,
            Self::TooManyRetainedBytes => {
                return bound(
                    ContractReason::ScanBytes,
                    ResourceDimension::Bytes,
                    MAX_STATIC_SCAN_RETAINED_BYTES,
                );
            }
        };
        fact(reason, FailureClass::Invariant)
    }
}

impl<E: std::error::Error + FailureProjection> FailureProjection
    for crate::PureProviderCompileError<E>
{
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Provider(source) => source.failure_fact(),
            Self::Control(source) => source.failure_fact(),
        }
    }
}
