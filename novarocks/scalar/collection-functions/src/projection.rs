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

#[cfg(novarocks_dev_controls)]
use novarocks_functions::{EngineFunctionCatalog, FunctionBindingDeclaration};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionArgumentEvaluation, FunctionBindingResolverOwner,
    FunctionCatalogError, FunctionDefinition, FunctionFailureBehavior, FunctionIntrinsicRowError,
    FunctionKind, FunctionPublicSignature, FunctionSemantics, FunctionVisibility,
    FunctionVolatility, PureImplementationId, PureKernelAbi,
    authoring::{
        Implementation,
        dynamic::{DynamicRegistration, DynamicShape, registration},
    },
};
use std::sync::Arc;

fn array_projection() -> Result<DynamicRegistration, FunctionCatalogError> {
    registration(
        "__array_struct_subfield",
        FunctionVisibility::Public,
        "(array(row(...)),constant varchar)->array(T)",
        DynamicShape::Field { array: true },
        vec![FunctionPublicSignature::new(
            "array(row(...)), varchar",
            "array(T)",
            "",
        )],
        Implementation::Installed {
            effects: super::array_struct_subfield_owner::effects(),
            implementation: PureImplementationId::try_new(
                "builtin.scalar/__array_struct_subfield/selected-v1",
            )?,
            abi: PureKernelAbi::ScalarInvocationV1,
        },
    )
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    builder.register(super::array_struct_subfield_owner::definition(
        "__array_struct_subfield",
        array_projection()?,
    )?)?;
    for (name, visibility, signature, shape) in [
        (
            "__struct_subfield",
            FunctionVisibility::Public,
            "(row(...),constant varchar)->T",
            DynamicShape::Field { array: false },
        ),
        (
            "named_struct",
            FunctionVisibility::Hidden,
            "(constant varchar,T,...)->row(...)",
            DynamicShape::NamedFields,
        ),
    ] {
        let registered = registration(
            name,
            visibility,
            signature,
            shape,
            vec![],
            Implementation::SemanticsOnly(FunctionSemantics {
                volatility: FunctionVolatility::Immutable,
                argument_evaluation: FunctionArgumentEvaluation::Eager,
                failure_behavior: FunctionFailureBehavior::Propagate,
                intrinsic_row_error: FunctionIntrinsicRowError::NoRowError,
            }),
        )?;
        builder.register(FunctionDefinition::bound_with_owner(
            name,
            visibility,
            registered.declaration,
            FunctionBindingResolverOwner::dynamic_scalar(Arc::new(registered.resolver)),
            None,
        )?)?;
    }
    Ok(())
}

/// Cross-crate transport probes borrow the REAL ARRAY dynamic declaration and
/// resolver. This private catalogue is not a public supported capability.
#[cfg(novarocks_dev_controls)]
pub fn array_projection_diagnostic_private_test_catalog(
    controls: &dyn novarocks_functions::FunctionBundleContributor,
) -> EngineFunctionCatalog {
    let DynamicRegistration {
        declaration: raw,
        resolver,
        ..
    } = array_projection().unwrap();
    let declaration = FunctionBindingDeclaration::try_new(
        raw.function_id().clone(),
        raw.kind(),
        raw.overloads().iter().cloned().map(|mut overload| {
            overload.effects = Some(super::array_invocation_diagnostic_probe_owner::effects());
            overload
        }),
    )
    .unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            super::array_invocation_diagnostic_probe_owner::definition(
                "__array_struct_subfield",
                declaration,
                resolver,
            )
            .unwrap(),
        )
        .unwrap();
    let mut original = EngineFunctionCatalogBuilder::new();
    controls.contribute(&mut original).unwrap();
    builder
        .register(
            original
                .definition("if", FunctionKind::Scalar)
                .unwrap()
                .clone(),
        )
        .unwrap();
    builder.seal().unwrap()
}
