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

use std::{collections::BTreeSet, fmt};

use novarocks_scalar_types::{OperatorFunction, PureCompileControl};

use crate::{
    FunctionId, FunctionKind, FunctionOverloadId, FunctionSpecializationFailure,
    FunctionVisibility, PureEngineFunctionCatalog, PureKernelAbi,
};

#[derive(Debug)]
pub enum OperatorFunctionCatalogError {
    DuplicateIdentity(FunctionId),
    MissingDefinition(FunctionId),
    InvalidDefinition(FunctionId),
    InvalidAbi(FunctionOverloadId),
    OverloadLookup(FunctionSpecializationFailure),
}

impl fmt::Display for OperatorFunctionCatalogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateIdentity(id) => {
                write!(
                    formatter,
                    "operator function identity `{}` is not unique",
                    id.as_str()
                )
            }
            Self::MissingDefinition(id) => {
                write!(
                    formatter,
                    "operator function `{}` is missing from the pure catalog",
                    id.as_str()
                )
            }
            Self::InvalidDefinition(id) => {
                write!(
                    formatter,
                    "operator function `{}` must have its exact hidden scalar definition",
                    id.as_str()
                )
            }
            Self::InvalidAbi(overload) => {
                write!(
                    formatter,
                    "operator overload `{}` has an unexpected installed ABI",
                    overload.as_str()
                )
            }
            Self::OverloadLookup(cause) => {
                write!(formatter, "operator overload lookup failed: {cause}")
            }
        }
    }
}

impl std::error::Error for OperatorFunctionCatalogError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::OverloadLookup(cause) => Some(cause),
            _ => None,
        }
    }
}

/// Require the complete built-in operator set at the composition roots.
pub fn validate_installed_operator_functions(
    catalog: &PureEngineFunctionCatalog,
    control: &dyn PureCompileControl,
) -> Result<(), OperatorFunctionCatalogError> {
    let metadata = catalog.metadata();
    let mut seen = BTreeSet::new();
    for operator in OperatorFunction::ALL {
        let id = operator.function_id();
        if !seen.insert(id.clone()) {
            return Err(OperatorFunctionCatalogError::DuplicateIdentity(id));
        }
        let definition = metadata
            .definition_by_id(&id)
            .ok_or_else(|| OperatorFunctionCatalogError::MissingDefinition(id.clone()))?;
        if definition.kind() != FunctionKind::Scalar
            || definition.visibility() != FunctionVisibility::Hidden
            || definition.canonical_name() != operator.catalog_name()
        {
            return Err(OperatorFunctionCatalogError::InvalidDefinition(id));
        }
        let declaration = definition
            .binding_declaration()
            .ok_or_else(|| OperatorFunctionCatalogError::InvalidDefinition(id.clone()))?;
        for overload in declaration.overloads() {
            let actual = metadata
                .pure_overload_declaration_observed(
                    &id,
                    FunctionKind::Scalar,
                    &overload.identity,
                    control,
                )
                .map_err(OperatorFunctionCatalogError::OverloadLookup)?;
            let expected = match operator {
                OperatorFunction::InList => PureKernelAbi::ControlIntrinsicV1,
                _ => PureKernelAbi::ScalarV1,
            };
            if actual.implementation().abi != expected {
                return Err(OperatorFunctionCatalogError::InvalidAbi(
                    overload.identity.clone(),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EngineFunctionCatalogBuilder;

    #[test]
    fn visible_operator_is_not_accepted_as_an_installed_operator() {
        let id = OperatorFunction::Negation.function_id();
        let control = crate::binding_test_control();
        let definition = crate::testkit::identity_scalar(
            OperatorFunction::Negation.catalog_name(),
            FunctionVisibility::Public,
            false,
        );
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder.register(definition.clone()).unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder.register(definition).unwrap();
        let catalog = builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap();
        assert!(matches!(
            validate_installed_operator_functions(&catalog, control),
            Err(OperatorFunctionCatalogError::InvalidDefinition(actual)) if actual == id
        ));
    }
}
