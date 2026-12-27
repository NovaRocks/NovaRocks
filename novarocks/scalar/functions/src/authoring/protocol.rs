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

//! One ordered family supplies the selected variants, binding and installation
//! declarations. The typed owner constructor checks the actual callbacks.
use super::{FunctionDependency, FunctionEffectDeclaration};
use crate::{
    AggregateBindingDeclaration, AggregateOverloadFacts, FunctionBindingDeclaration,
    FunctionCatalogError, FunctionId, FunctionKind, FunctionOverloadDeclaration,
    FunctionOverloadId, FunctionPublicSignature, FunctionVisibility, PureImplementationDeclaration,
    PureImplementationId, PureKernelAbi,
};

#[derive(Clone)]
pub enum Implementation {
    Installed {
        effects: FunctionEffectDeclaration,
        implementation: PureImplementationId,
        abi: PureKernelAbi,
    },
    DeclaredOnly(FunctionEffectDeclaration),
    MetadataOnly(FunctionEffectDeclaration),
    SemanticsOnly(crate::FunctionSemantics),
}

pub struct ProtocolOverload<V> {
    pub variant: V,
    pub signature: Box<str>,
    pub result_pattern: Box<str>,
    pub display: Vec<FunctionPublicSignature>,
    pub implementation: Implementation,
    pub aggregate: Option<(AggregateBindingDeclaration, AggregateOverloadFacts)>,
}

/// Kept in author order independently of the sorted binding lookup index.
pub struct RegisteredOverloads<V> {
    pub declaration: FunctionBindingDeclaration,
    pub variants: Vec<(FunctionOverloadId, V)>,
    pub implementations: Vec<PureImplementationDeclaration>,
    pub declared_only: Vec<FunctionOverloadId>,
}

// Design: ADR-0322 (docs/adr/ADR-0322-author-scalar-functions-through-one-registration.md)
/// Assemble the whole name before publishing it to the catalogue. The caller
/// supplies the typed resolver and kernel for the resulting keyed variants.
pub fn register_overloads<V>(
    name: &str,
    kind: FunctionKind,
    visibility: FunctionVisibility,
    entries: impl IntoIterator<Item = ProtocolOverload<V>>,
    distinct: Option<FunctionDependency>,
) -> Result<RegisteredOverloads<V>, FunctionCatalogError> {
    use super::registration::catalogue_error;
    crate::validate_canonical_name(name)?;
    let prefix = match kind {
        FunctionKind::Scalar => "builtin.scalar",
        FunctionKind::Aggregate => "builtin.aggregate",
        FunctionKind::Window => "builtin.window",
        FunctionKind::Table => "builtin.table",
    };
    let function = FunctionId::try_new(format!("{prefix}/{name}/v1"))
        .map_err(|error| catalogue_error("builtin function", error))?;
    let mut declarations = Vec::new();
    let mut variants = Vec::new();
    let mut implementations = Vec::new();
    let mut declared_only = Vec::new();
    let mut groups = Vec::new();
    let mut facts = Vec::new();
    let mut metadata = false;
    for entry in entries {
        let signature = entry.signature;
        let identity = match kind {
            FunctionKind::Scalar => super::scalar_overload_id(name, &signature),
            FunctionKind::Aggregate => crate::aggregate_overload_id(name, &signature),
            _ => FunctionOverloadId::try_new(format!("{prefix}/{name}/{signature}")),
        }
        .map_err(|error| catalogue_error("builtin overload", error))?;
        let aggregate = entry.aggregate.map(|(state, fact)| {
            facts.push((identity.clone(), fact));
            state
        });
        let mut display = entry.display;
        if visibility == FunctionVisibility::Hidden {
            display.clear();
        }
        groups.push((identity.clone(), display));
        variants.push((identity.clone(), entry.variant));
        let effects = match entry.implementation {
            Implementation::Installed {
                effects,
                implementation,
                abi,
            } => {
                implementations.push(PureImplementationDeclaration {
                    overload: identity.clone(),
                    implementation,
                    abi,
                });
                effects
            }
            Implementation::DeclaredOnly(effects) => {
                declared_only.push(identity.clone());
                effects
            }
            Implementation::SemanticsOnly(semantics) => {
                metadata = true;
                declarations.push(FunctionOverloadDeclaration {
                    identity,
                    argument_pattern: signature,
                    result_pattern: entry.result_pattern,
                    aggregate,
                    semantics,
                    effects: None,
                });
                continue;
            }
            Implementation::MetadataOnly(effects) => {
                metadata = true;
                effects
            }
        };
        declarations.push(FunctionOverloadDeclaration::from_effects(
            identity,
            signature,
            entry.result_pattern,
            aggregate,
            effects,
        ));
    }
    if metadata && (!implementations.is_empty() || !declared_only.is_empty()) {
        return Err(catalogue_error(
            "mixed metadata and executable overloads",
            name,
        ));
    }
    let mut declaration = FunctionBindingDeclaration::try_new(function, kind, declarations)
        .and_then(|d| d.with_public_signatures(groups))
        .map_err(|error| catalogue_error("builtin declaration", error))?;
    if kind == FunctionKind::Aggregate || distinct.is_some() {
        declaration = declaration
            .with_aggregate_facts(facts, distinct)
            .map_err(|error| catalogue_error("builtin aggregate facts", error))?;
    }
    Ok(RegisteredOverloads {
        declaration,
        variants,
        implementations,
        declared_only,
    })
}
