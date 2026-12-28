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

//! Development fixtures for installed function calls.

mod call;
pub mod checked_evaluation;
pub mod constants;
mod control;
mod counting_allocator;
pub mod custody;
pub mod invocation;
pub mod output_contract;
pub mod preimage;
pub mod scalar;
pub mod selected_copy;

pub use call::*;
pub use control::*;
pub use counting_allocator::CountingAllocator;

/// Construct the binding metadata for only the families used by a test.
pub fn bundle_metadata(
    bundles: &[&dyn crate::FunctionBundleContributor],
) -> crate::EngineFunctionCatalog {
    let mut builder = crate::EngineFunctionCatalogBuilder::new();
    for bundle in bundles {
        bundle.contribute(&mut builder).unwrap();
    }
    builder.seal_bound().unwrap()
}

/// Use the checked pure part of the supplied families for test compilation.
pub fn installed_bundles(
    bundles: &[&dyn crate::FunctionBundleContributor],
) -> std::sync::Arc<crate::PureEngineFunctionCatalog> {
    std::sync::Arc::new(install_pure_definitions(&bundle_metadata(bundles)))
}

/// Install the requested scalars using the checks of the original authors.
pub fn scalar_subset(
    metadata: &crate::EngineFunctionCatalog,
    names: &[&str],
) -> crate::PureEngineFunctionCatalog {
    let mut builder = crate::EngineFunctionCatalogBuilder::new();
    let mut ids = Vec::new();
    for name in names {
        if let Some(scalar) = metadata.session_scalar(name) {
            builder.register_session_scalar(scalar.clone()).unwrap();
            continue;
        }
        if let Some(diagnostic) = metadata.name_diagnostic(name) {
            builder
                .register_name_diagnostic(name, diagnostic.clone())
                .unwrap();
            if metadata
                .definition(name, crate::FunctionKind::Scalar)
                .is_none()
            {
                continue;
            }
        }
        let definition = metadata
            .definition(name, crate::FunctionKind::Scalar)
            .unwrap();
        ids.push(
            definition
                .binding_declaration()
                .unwrap()
                .function_id()
                .clone(),
        );
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(
            metadata
                .checked_pure_installations()
                .filter(|entry| ids.contains(&entry.identity().function)),
        )
        .unwrap()
}

/// Assemble only the contributions supplied by this test. The same builder
/// validates registration, merge order and checked installations as production.
pub fn installed_functions(
    contribute: impl FnOnce(
        &mut crate::EngineFunctionCatalogBuilder,
    ) -> Result<(), crate::FunctionCatalogError>,
) -> crate::PureEngineFunctionCatalog {
    let mut builder = crate::EngineFunctionCatalogBuilder::new();
    contribute(&mut builder).unwrap();
    install_pure_definitions(&builder.seal_bound().unwrap())
}

/// Seal the executable definitions of this exact input. Retain the original
/// metadata separately for analysis of calls without an installed owner.
pub fn install_pure_definitions(
    metadata: &crate::EngineFunctionCatalog,
) -> crate::PureEngineFunctionCatalog {
    let mut builder = crate::EngineFunctionCatalogBuilder::with_session_scalars(metadata);
    for definition in metadata.definitions() {
        if definition.pure_definition_exclusion().is_none() {
            builder.register(definition.clone()).unwrap();
        }
    }
    builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap()
}

/// A minimal identity author for catalogue and preparation tests. The two
/// variants have the same metadata and differ in actual admission.
pub fn identity_scalar(
    name: &'static str,
    visibility: crate::FunctionVisibility,
    refuse_preparation: bool,
) -> crate::FunctionDefinition {
    use crate::{
        FunctionBindingRequest, FunctionFailureBehavior, FunctionIntrinsicRowError,
        FunctionVolatility, KernelFailure, PureImplementationId, ScalarCallContract,
        authoring::{
            ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState,
            FunctionNullBehavior, ObservableEffects, PureCompileControl, ScalarFunctionFacts,
            ScalarImplementation, ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
            registration::AuthoredScalar,
            row::{Integer, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
        },
    };

    struct Identity;
    impl RowFunction for Identity {
        type Inputs = Integer;
        type Output = Integer;
        type State = ();

        fn prepare(
            &self,
            _: &ScalarCallContract,
            _: FunctionBindingRequest<'_>,
            _: &dyn PureCompileControl,
        ) -> Result<(), KernelFailure> {
            Ok(())
        }

        fn evaluate<'batch, 'row, 'control: 'row>(
            &self,
            _: &(),
            input: Option<i32>,
            _: &mut (),
            _: &'row RowWork<'control>,
        ) -> Result<RowResult<i32>, RowFailure> {
            Ok(input.map_or(RowResult::Null, RowResult::Value))
        }
    }

    AuthoredScalar::fixture(
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name,
                visibility,
                description: "",
            },
            overloads: vec![ScalarOverload {
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                signature: Signature::new(vec![TypeSpec::Int32], TypeSpec::Int32),
                effects: FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: FunctionIntrinsicRowError::NoRowError,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects::NONE,
                    environment_dependencies: Box::new([]),
                },
                implementation_id: PureImplementationId::try_new("test/identity/v1").unwrap(),
                result_type: Some(|arguments, _, _| {
                    Ok(crate::authoring::ScalarResultType::Declared {
                        nullable: arguments[0].nullable(),
                    })
                }),
                static_row_error: None,
                preimage: None,
                refine_effects: None,
                implementation: ScalarImplementation::Row(RowKernelFactory::new(Identity)),
            }],
        },
        refuse_preparation,
    )
}

/// A nonempty input for fixtures that need no product names or operators.
pub struct TextIdentity;

impl crate::FunctionBundleContributor for TextIdentity {
    fn contribute(
        &self,
        builder: &mut crate::EngineFunctionCatalogBuilder,
    ) -> Result<(), crate::FunctionCatalogError> {
        builder.register(text_identity_definition())
    }
}

/// A strict scalar for framework tests that need both offset and View carriers.
pub fn text_identity_definition() -> crate::FunctionDefinition {
    use crate::{
        FunctionBindingRequest, FunctionFailureBehavior, FunctionIntrinsicRowError,
        FunctionVolatility, KernelFailure, PureImplementationId, ScalarCallContract,
        authoring::{
            ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState,
            FunctionNullBehavior, ObservableEffects, PureCompileControl, ScalarFunctionFacts,
            ScalarImplementation, ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
            registration::AuthoredScalar,
            row::{
                RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork, Text, TextValue,
                TextWriter,
            },
        },
    };

    struct Identity;
    impl RowFunction for Identity {
        type Inputs = Text;
        type Output = Text;
        type State = ();

        fn prepare(
            &self,
            _: &ScalarCallContract,
            _: FunctionBindingRequest<'_>,
            _: &dyn PureCompileControl,
        ) -> Result<(), KernelFailure> {
            Ok(())
        }

        fn evaluate<'batch, 'row, 'control: 'row>(
            &self,
            _: &(),
            input: Option<TextValue<'batch, 'row, 'control>>,
            out: &mut TextWriter<'row, 'control>,
            _: &'row RowWork<'control>,
        ) -> Result<RowResult<()>, RowFailure> {
            let Some(value) = input else {
                return Ok(RowResult::Null);
            };
            out.append(value.as_str()?)?;
            Ok(RowResult::Value(()))
        }
    }

    AuthoredScalar::fixture(
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "test_text_identity",
                visibility: crate::FunctionVisibility::Public,
                description: "",
            },
            overloads: vec![ScalarOverload {
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                signature: Signature::new(vec![TypeSpec::Utf8], TypeSpec::Utf8),
                effects: FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: FunctionIntrinsicRowError::NoRowError,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects::NONE,
                    environment_dependencies: Box::new([]),
                },
                implementation_id: PureImplementationId::try_new("test/text_identity/v1").unwrap(),
                result_type: Some(|arguments, _, _| {
                    Ok(crate::authoring::ScalarResultType::Declared {
                        nullable: arguments[0].nullable(),
                    })
                }),
                static_row_error: None,
                preimage: None,
                refine_effects: None,
                implementation: ScalarImplementation::Row(RowKernelFactory::new(Identity)),
            }],
        },
        false,
    )
}

#[cfg(test)]
pub(crate) fn catalog_with_text_identity() -> crate::EngineFunctionCatalog {
    let definition = text_identity_definition();
    let mut builder = crate::EngineFunctionCatalogBuilder::new();
    crate::authoring::control::tests::register_controls(&mut builder);
    builder.register(definition).unwrap();
    builder.seal_bound().unwrap()
}

/// Provide a real prepared contract for tests of invocation storage.
pub fn identity_contract() -> std::sync::Arc<crate::ScalarCallContract> {
    use crate::{
        EngineFunctionCatalogBuilder, FunctionArgument, FunctionValueType, FunctionVisibility,
        PreparedPureKernel,
    };
    let name = "test_invocation_identity";
    let mut builder = EngineFunctionCatalogBuilder::new();
    let definition = identity_scalar(name, FunctionVisibility::Public, false);
    builder.register(definition.clone()).unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition).unwrap();
    let catalog = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(arrow_schema::DataType::Int32, true),
        constant: None,
    }];
    let case = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
    let control = CompileRecorder::new(None);
    let bound = case.bind(&control).unwrap();
    let prepared = case.prepare_fresh(&bound, &control).unwrap();
    let PreparedPureKernel::Scalar(kernel) = prepared.into_prepared() else {
        panic!("expected a scalar kernel")
    };
    kernel.contract().clone()
}

/// Build binary JSON cells for tests using the shared document format.
pub fn json_array(values: &[Option<&str>]) -> arrow_array::LargeBinaryArray {
    struct Fixture;
    impl crate::json_value::JsonWork for Fixture {
        type Reservation = ();
        fn step(&mut self) -> Result<(), crate::KernelFailure> {
            Ok(())
        }
        fn reserve(&mut self, _: usize) -> Result<(), crate::KernelFailure> {
            Ok(())
        }
        fn reserve_output(&mut self, _: usize) -> Result<(), crate::KernelFailure> {
            Ok(())
        }
    }
    values
        .iter()
        .map(|v| v.map(|text| crate::json_value::parse(text, &mut Fixture).unwrap()))
        .collect()
}

/// Inspect the original implementation backing without creating new records.
pub fn attached_implementations(
    definition: &crate::FunctionDefinition,
) -> &[crate::PureImplementationDeclaration] {
    &definition
        .binding
        .as_ref()
        .unwrap()
        .pure
        .as_ref()
        .unwrap()
        .implementations
}

/// Keep the original resolver and declaration, with no executable attachment.
pub fn without_implementation(
    mut definition: crate::FunctionDefinition,
) -> crate::FunctionDefinition {
    definition.binding.as_mut().unwrap().pure = None;
    definition
}

pub use crate::evaluation_failure::finish_evaluation_lifecycle;

pub use crate::aggregate_kernel::emit_aggregate_evaluation_in;

pub fn aggregate_resolver(
    definition: &crate::FunctionDefinition,
) -> &dyn crate::AggregateSignatureResolver {
    definition.aggregate_resolver.as_deref().unwrap()
}

pub fn aggregate_emission_context<'a>(
    contract: &'a std::sync::Arc<crate::AggregateCallContract>,
    indices: &'a [usize],
    row_capacity: usize,
    allocator: Option<&'a std::sync::Arc<dyn crate::AggregateStateAllocator>>,
) -> crate::AggregateEmissionContext<'a> {
    crate::AggregateEmissionContext::from_host(contract, indices, row_capacity, allocator)
}

pub fn local_stages(
    source: &std::sync::Arc<crate::AggregateCallContract>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<
    (
        std::sync::Arc<crate::AggregateCallContract>,
        std::sync::Arc<crate::AggregateCallContract>,
    ),
    crate::KernelFailure,
> {
    crate::AggregateCallContract::local_stages(source, control)
}

pub use crate::temporal_output::TemporalOutputBuilder;
