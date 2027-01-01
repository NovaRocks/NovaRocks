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

//! Production compiled-package composition and pure function support boundary.
//!
//! Complete installed pure-owner coverage decides which definitions are sealed.
//! The CLI reports the exact pure catalogue digest and deterministically sorted
//! exclusions through `--build-info`.

use std::sync::Arc;

use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_connector_types::ConnectorCodecError;
use novarocks_execution::runtime::function_set::SealedExecutionFunctionSet;
use novarocks_functions::{
    CheckedPureInstallation, EngineFunctionCatalog, EngineFunctionCatalogBuilder,
    PureEngineFunctionCatalog, validate_installed_operator_functions,
};
use novarocks_plan_codec::physical_package_v2::PackageDecodeLimits;
use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
use novarocks_worker_server::worker_application::CompiledStaticPlan;

use crate::connector_manifest::ConnectorManifest;
use crate::static_plan::CompositionControl;

/// Everything the production backend interpreter is composed from.
pub(crate) struct CompiledPackage {
    decode_limits: PackageDecodeLimits,
    decode_model: Arc<FragmentDecodeResourceModel>,

    functions: Arc<PureEngineFunctionCatalog>,
    connectors: Arc<PureConnectorProgramCatalog<ConnectorCodecError>>,
}

impl CompiledPackage {
    pub(crate) fn compose(
        function_set: &SealedExecutionFunctionSet,
        connector_manifest: &ConnectorManifest,
    ) -> anyhow::Result<Self> {
        let seal = seal_pure_catalog(function_set.catalog())?;
        tracing::info!(
            installed_definitions = seal.installed_definitions,
            excluded_definitions = seal.excluded.len(),
            pure_function_catalog_digest = %hex::encode(seal.catalog.digest()),
            "compiled-package interpreter composes a sealed pure catalogue"
        );
        tracing::debug!(excluded = ?seal.excluded, "pure catalogue exclusions");
        Ok(Self {
            decode_limits: PackageDecodeLimits::FROZEN,
            decode_model: Arc::new(FragmentDecodeResourceModel::try_new(&CompositionControl)?),

            functions: Arc::new(seal.catalog),
            connectors: Arc::new(connector_manifest.compose_pure_program_catalog()?),
        })
    }

    /// The coordinator freezes packages under the receiver's own admission.
    pub(crate) fn coordinator_carrier(
        &self,
    ) -> novarocks_query::preparation::package_freeze::CompiledPackageCarrier {
        novarocks_query::preparation::package_freeze::CompiledPackageCarrier::new(
            Arc::clone(&self.decode_model),
            self.decode_limits.wire,
        )
    }

    pub(crate) fn backend_interpreter(&self) -> CompiledStaticPlan {
        CompiledStaticPlan::new(
            Arc::clone(&self.decode_model),
            self.decode_limits.clone(),
            Arc::clone(&self.functions),
            Arc::clone(&self.connectors),
        )
    }

    /// Required FE constants use the same sealed function catalogue as the BE.
    /// Live Root capacity is supplied separately for each actual computation.
    pub(crate) fn coordinator_required_constant_interpreter(
        &self,
    ) -> novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter {
        novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter::new(
            Arc::clone(&self.functions),
            novarocks_functions::ConstantValidation::INPUT_DERIVED,
        )
    }
}

/// The production pure catalogue and the definitions outside its support boundary.
pub(crate) struct PureCatalogSeal {
    pub(crate) catalog: PureEngineFunctionCatalog,
    pub(crate) installed_definitions: usize,
    /// A deterministic name, kind and reason for every excluded definition.
    pub(crate) excluded: Vec<PureCatalogExclusion>,
}

/// The support gap for one complete function definition.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub(crate) struct PureCatalogExclusion {
    pub(crate) name: String,
    pub(crate) kind: String,
    pub(crate) reason: String,
}

/// Compare the process declarations against the execution contributions
/// before opening either role. The seal owns the checked dispatcher.
// Design: ADR-0285 (docs/adr/ADR-0285-checked-function-installations-own-execution-admission.md)
pub(crate) fn seal_pure_catalog(
    metadata: &EngineFunctionCatalog,
) -> anyhow::Result<PureCatalogSeal> {
    seal_pure_installations(metadata, metadata.checked_pure_installations())
}

pub(crate) fn seal_pure_installations(
    metadata: &EngineFunctionCatalog,
    installed: impl IntoIterator<Item = CheckedPureInstallation>,
) -> anyhow::Result<PureCatalogSeal> {
    let mut builder = EngineFunctionCatalogBuilder::with_session_scalars(metadata);
    let mut installed_definitions = 0;
    let mut excluded = Vec::new();
    for definition in metadata.definitions() {
        if let Some(reason) = definition.pure_definition_exclusion() {
            excluded.push(PureCatalogExclusion {
                name: definition.canonical_name().to_owned(),
                kind: format!("{:?}", definition.kind()),
                reason,
            });
        } else {
            builder.register(definition.clone()).map_err(|error| {
                anyhow::anyhow!(
                    "register pure definition {}: {error}",
                    definition.canonical_name()
                )
            })?;
            installed_definitions += 1;
        }
    }
    excluded.sort_by(|left, right| (&left.name, &left.kind).cmp(&(&right.name, &right.kind)));
    anyhow::ensure!(
        installed_definitions > 0,
        "no process function definition has an installed pure owner"
    );
    let catalog = builder
        .seal_checked_pure(installed)
        .map_err(|error| anyhow::anyhow!("seal the production pure function catalogue: {error}"))?;
    validate_installed_operator_functions(&catalog, &CompositionControl)?;
    Ok(PureCatalogSeal {
        catalog,
        installed_definitions,
        excluded,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composition::compose_process_function_set;
    use novarocks_functions::FunctionKind;

    #[test]
    fn collection_lambda_overloads_are_installed_in_the_production_seal() {
        use novarocks_functions::{FunctionIntrinsicRowError, PureKernelAbi};
        use novarocks_scalar_types::{ArgumentControl, EvaluationDemand, FunctionNullBehavior};

        let function_set = compose_process_function_set().unwrap();
        let seal = seal_pure_catalog(function_set.catalog()).unwrap();
        let catalog = seal.catalog.metadata();
        for (name, expected_row_error) in [
            ("transform", FunctionIntrinsicRowError::NoRowError),
            ("filter", FunctionIntrinsicRowError::NoRowError),
            ("any_match", FunctionIntrinsicRowError::NoRowError),
            ("all_match", FunctionIntrinsicRowError::NoRowError),
            ("none_match", FunctionIntrinsicRowError::NoRowError),
            ("array_first", FunctionIntrinsicRowError::NoRowError),
            ("reduce", FunctionIntrinsicRowError::NoRowError),
            ("zip_with", FunctionIntrinsicRowError::NoRowError),
            ("map_zip_with", FunctionIntrinsicRowError::MayRaise),
            ("array_sort", FunctionIntrinsicRowError::MayRaise),
            ("map_filter", FunctionIntrinsicRowError::NoRowError),
            ("transform_keys", FunctionIntrinsicRowError::MayRaise),
            ("transform_values", FunctionIntrinsicRowError::NoRowError),
        ] {
            let definition = catalog.definition(name, FunctionKind::Scalar).unwrap();
            let declaration = definition.binding_declaration().unwrap();
            let comparator_or_lambda = declaration
                .overloads()
                .iter()
                .find(|d| {
                    matches!(
                        d.effects.as_ref().map(|effects| &effects.argument_control),
                        Some(ArgumentControl::HigherOrder { .. })
                    )
                })
                .unwrap()
                .identity
                .clone();
            let installed = catalog
                .pure_overload_declaration_observed(
                    declaration.function_id(),
                    FunctionKind::Scalar,
                    &comparator_or_lambda,
                    &CompositionControl,
                )
                .unwrap();
            assert_eq!(installed.implementation().abi, PureKernelAbi::HigherOrderV1);
            assert_eq!(installed.effects().own_row_error, expected_row_error);
            assert_eq!(
                installed.effects().null_behavior,
                FunctionNullBehavior::ControlDefined
            );
            assert_eq!(
                installed.effects().argument_control,
                ArgumentControl::HigherOrder {
                    layout: if name == "reduce" {
                        novarocks_scalar_types::HigherOrderLayout {
                            strict_inputs: 1,
                            first_body: 2,
                            first_demand: EvaluationDemand::Value,
                            second_demand: Some(EvaluationDemand::Value),
                        }
                    } else {
                        novarocks_scalar_types::HigherOrderLayout::strict_single(
                            if matches!(name, "zip_with" | "map_zip_with") {
                                2
                            } else {
                                1
                            },
                            EvaluationDemand::Value,
                        )
                    },
                }
            );
            assert!(seal.catalog.public_function_overloads().any(|entry| {
                entry.name == name
                    && entry.function_id == declaration.function_id()
                    && entry.overload_id == &comparator_or_lambda
            }));
            if matches!(name, "array_sort" | "array_first") {
                let natural = seal
                    .catalog
                    .public_function_overloads()
                    .find(|entry| entry.name == name && entry.overload_id != &comparator_or_lambda)
                    .expect("scalar and lambda overloads share a public definition");
                assert_eq!(natural.function_id, declaration.function_id());
                let installed = catalog
                    .pure_overload_declaration_observed(
                        natural.function_id,
                        FunctionKind::Scalar,
                        natural.overload_id,
                        &CompositionControl,
                    )
                    .unwrap();
                assert_eq!(installed.implementation().abi, PureKernelAbi::ScalarV1);
                assert_eq!(
                    installed.effects().null_behavior,
                    FunctionNullBehavior::Strict
                );
                assert_eq!(
                    installed.effects().argument_control,
                    ArgumentControl::OrderedNull
                );
            }
        }
    }

    #[test]
    fn aggregate_window_inventory_uses_the_production_seal_and_selected_types() {
        use arrow::datatypes::DataType;
        use novarocks_functions::{
            FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionValueType,
            PureCallLifecycle, PureKernelAbi,
        };

        let function_set = compose_process_function_set().unwrap();
        let seal = seal_pure_catalog(function_set.catalog()).unwrap();
        let catalog = seal.catalog.metadata();

        for row in seal.catalog.public_function_overloads() {
            if !matches!(row.kind, FunctionKind::Aggregate | FunctionKind::Window) {
                continue;
            }
            let installed = catalog
                .pure_overload_declaration_observed(
                    row.function_id,
                    row.kind,
                    row.overload_id,
                    &CompositionControl,
                )
                .unwrap();
            println!(
                "window-public-overload\t{}\t{}\t{}\t{}\t{}\t{:?}",
                row.name,
                row.function_id.as_str(),
                row.overload_id.as_str(),
                row.argument_types,
                row.return_type,
                installed.implementation().abi,
            );
        }
        for definition in catalog.definitions() {
            let Some(binding) = definition.binding_declaration() else {
                continue;
            };
            for overload in binding.overloads() {
                if binding.kind() == FunctionKind::Aggregate
                    && definition.is_declared_only_pure_overload(&overload.identity)
                {
                    println!(
                        "window-declared-only\t{}\t{}\t{}\t{}\t{}",
                        definition.canonical_name(),
                        binding.function_id().as_str(),
                        overload.identity.as_str(),
                        overload.argument_pattern,
                        overload.result_pattern,
                    );
                }
            }
        }

        let samples: &[(&str, &[DataType], usize, bool, bool)] = &[
            ("count", &[DataType::Int64], 1, true, true),
            ("count_if", &[DataType::Boolean], 1, false, true),
            ("count_if", &[DataType::Boolean], 1, true, true),
            ("bool_and", &[DataType::Boolean], 1, false, true),
            ("var_pop", &[DataType::Float64], 1, false, true),
            ("stddev_pop", &[DataType::Float64], 1, false, true),
            ("min", &[DataType::Utf8], 1, false, true),
            ("max", &[DataType::Utf8], 1, false, true),
            ("min", &[DataType::Int64, DataType::Int64], 2, false, true),
            ("max", &[DataType::Int64, DataType::Int64], 2, false, true),
            ("min", &[DataType::Int64, DataType::Int64], 2, true, false),
            ("max", &[DataType::Int64, DataType::Int64], 2, true, false),
            ("any_value", &[DataType::Utf8], 1, false, true),
            ("any_value", &[DataType::Utf8], 1, true, true),
            ("arbitrary", &[DataType::Utf8], 1, false, true),
            ("arbitrary", &[DataType::Utf8], 1, true, true),
            (
                "map_agg",
                &[DataType::Int64, DataType::Utf8],
                2,
                false,
                false,
            ),
            (
                "array_agg",
                &[DataType::Utf8, DataType::Int64],
                1,
                false,
                true,
            ),
            (
                "array_agg",
                &[DataType::Utf8, DataType::Utf8],
                1,
                true,
                true,
            ),
            (
                "listagg",
                &[
                    DataType::Utf8,
                    DataType::Utf8,
                    DataType::Boolean,
                    DataType::Utf8,
                    DataType::Boolean,
                    DataType::Utf8,
                ],
                5,
                true,
                true,
            ),
        ];
        for &(name, types, logical_count, distinct, available) in samples {
            let arguments = types
                .iter()
                .map(|ty| FunctionArgument::Value {
                    value_type: FunctionValueType::new(ty.clone(), true),
                    constant: None,
                })
                .collect::<Vec<_>>();
            let binding = catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Aggregate,
                    FunctionBindingRequest {
                        arguments: &arguments,
                        logical_argument_count: logical_count,
                        expected_result_type: None,
                    },
                    &CompositionControl,
                )
                .unwrap();
            let installed = catalog
                .pure_overload_declaration_observed(
                    &binding.function_id,
                    binding.kind,
                    &binding.selected.overload,
                    &CompositionControl,
                )
                .unwrap();
            let ordered = arguments.len() > logical_count;
            let admission = installed.admit_selected_lifecycle_observed(
                &binding.selected,
                logical_count,
                PureCallLifecycle::AggregateWindow { distinct, ordered },
                &CompositionControl,
            );
            if available {
                assert_eq!(
                    installed.implementation().abi,
                    PureKernelAbi::AggregateWindowV1
                );
                assert!(admission.is_ok(), "{name} {types:?}: {admission:?}");
            } else {
                assert!(
                    matches!(&admission, Err(FunctionBindingError::UnavailableImplementation(id))
                        if *id == binding.selected.overload),
                    "{name} {types:?}: {admission:?}"
                );
            }
            println!(
                "window-selected-profile\t{}\t{}\t{}\t{:?}\t{}\t{}\t{}\t{:?}",
                name,
                binding.function_id.as_str(),
                binding.selected.overload.as_str(),
                types,
                logical_count,
                distinct,
                ordered,
                admission,
            );
        }
    }

    #[test]
    fn missing_actual_array_sort_comparator_rejects_the_process_seal() {
        let function_set = compose_process_function_set().unwrap();
        let metadata = function_set.catalog();
        let expected = metadata
            .definition("array_sort", FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap();
        let actual = metadata
            .checked_pure_installations()
            .find(|entry| {
                entry.identity().function == *expected.function_id()
                    && entry.identity().implementation.abi
                        == novarocks_functions::PureKernelAbi::HigherOrderV1
            })
            .expect("the process composes the checked comparator route");
        let withheld = &actual.identity().implementation.overload;
        assert!(
            expected
                .overloads()
                .iter()
                .any(|overload| &overload.identity == withheld)
        );
        let error = seal_pure_installations(
            metadata,
            metadata
                .checked_pure_installations()
                .filter(|entry| entry.identity() != actual.identity()),
        )
        .err()
        .expect("a declaration cannot stand in for an absent checked route");
        let message = error.to_string();
        assert!(
            message.contains(expected.function_id().as_str()),
            "{message}"
        );
        assert!(message.contains(withheld.as_str()), "{message}");
        assert!(
            message.contains("missing checked installation"),
            "{message}"
        );
    }

    #[cfg(novarocks_dev_controls)]
    #[test]
    fn pure_seal_checks_scalar_admission_and_preserves_installation_order_independence() {
        use novarocks_functions::{
            FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionKind,
            FunctionValueType, FunctionVisibility, PureCallLifecycle,
            testkit::{CallBinding, CallCase, identity_scalar},
        };

        let process = compose_process_function_set().unwrap();
        const NAME: &str = "identity_fixture";
        let compose = |refuse| {
            let mut builder = EngineFunctionCatalogBuilder::new();
            for definition in process.catalog().definitions() {
                builder.register(definition.clone()).unwrap();
            }
            builder
                .register(identity_scalar(NAME, FunctionVisibility::Public, refuse))
                .unwrap();
            builder.seal_bound().unwrap()
        };
        let metadata = compose(false);
        let other_metadata = compose(true);
        assert_eq!(metadata.digest(), other_metadata.digest());

        let supported_seal = seal_pure_catalog(&metadata).unwrap();
        let other_seal = seal_pure_catalog(&other_metadata).unwrap();
        let mut reverse: Vec<_> = metadata.checked_pure_installations().collect();
        reverse.reverse();
        let reordered_seal = seal_pure_installations(&metadata, reverse).unwrap();

        let arguments = [FunctionArgument::Value {
            value_type: FunctionValueType::new(arrow_schema::DataType::Int32, false),
            constant: None,
        }];
        let selected = metadata
            .resolve_bound_user(
                NAME,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 1,
                    expected_result_type: None,
                },
                &CompositionControl,
            )
            .unwrap();
        let lookup = |seal: &PureCatalogSeal| {
            let entry = seal
                .catalog
                .installed_overload_observed(
                    &selected.function_id,
                    selected.kind,
                    &selected.selected.overload,
                    &CompositionControl,
                )
                .unwrap();
            let installation = entry.checked_installation().unwrap();
            assert_eq!(
                installation.support(),
                novarocks_functions::InstallationSupport::RegisteredScalar
            );
            let record = installation.identity();
            let admission = entry.admit_selected_lifecycle_observed(
                &selected.selected,
                selected.logical_argument_count,
                PureCallLifecycle::Scalar,
                &CompositionControl,
            );
            (record.clone(), admission)
        };
        let (supported_record, admitted) = lookup(&supported_seal);
        let (other_record, refused) = lookup(&other_seal);
        assert_eq!(supported_record, other_record);
        assert!(admitted.is_ok());
        assert!(matches!(
            refused,
            Err(FunctionBindingError::UnavailableImplementation(overload))
                if overload == selected.selected.overload
        ));
        let call = CallCase::scalar(
            NAME,
            &supported_seal.catalog,
            CallBinding::User(NAME),
            &arguments,
        );
        let bound = call.bind(&CompositionControl).unwrap();
        assert_eq!(bound.selected.overload, selected.selected.overload);
        call.prepare_fresh(&bound, &CompositionControl).unwrap();
        let restricted = CallCase::scalar(
            NAME,
            &other_seal.catalog,
            CallBinding::User(NAME),
            &arguments,
        );
        assert!(matches!(
            restricted.prepare_fresh(&bound, &CompositionControl),
            Err(novarocks_functions::FunctionSpecializationFailure::Kernel(
                novarocks_functions::KernelFailure::InvalidProgram(_)
            ))
        ));
        assert_eq!(lookup(&reordered_seal).0, supported_record);

        assert_eq!(
            supported_seal.catalog.digest(),
            reordered_seal.catalog.digest()
        );
        assert_eq!(supported_seal.catalog.digest(), other_seal.catalog.digest());
    }

    /// The production seal holds exactly the definitions with installed pure
    /// owners: RAND is one, so it is sealed with its owner's own records, and
    /// the seal is a strict subset whose digest is not the metadata digest.
    #[test]
    fn the_seal_is_exactly_the_installed_pure_owners() {
        let function_set = compose_process_function_set().expect("process function set");
        let metadata = function_set.catalog();
        let seal = seal_pure_catalog(metadata).expect("production seal");

        assert!(seal.installed_definitions > 0);
        assert_eq!(
            seal.installed_definitions + seal.excluded.len(),
            metadata.definitions().len(),
            "every process definition is either sealed or reported excluded"
        );
        let rand = seal
            .catalog
            .metadata()
            .definition("rand", FunctionKind::Scalar)
            .expect("RAND has an installed pure owner")
            .binding_declaration()
            .expect("RAND binding");
        for overload in rand.overloads() {
            seal.catalog
                .metadata()
                .pure_overload_declaration_observed(
                    rand.function_id(),
                    rand.kind(),
                    &overload.identity,
                    &CompositionControl,
                )
                .expect("every RAND overload is sealed with its installed implementation");
        }
        for definition in seal.catalog.metadata().definitions() {
            let binding = definition.binding_declaration().unwrap();
            for overload in binding.overloads() {
                let actual = seal.catalog.installed_overload_observed(
                    binding.function_id(),
                    binding.kind(),
                    &overload.identity,
                    &CompositionControl,
                );
                if definition.is_declared_only_pure_overload(&overload.identity) {
                    assert!(matches!(
                        actual,
                        Err(novarocks_functions::FunctionSpecializationFailure::MissingPureImplementation(id))
                        if id == overload.identity
                    ));
                } else {
                    let loan = actual.unwrap();
                    assert!(loan.checked_installation().is_some());
                }
            }
        }
        if !seal.excluded.is_empty() {
            assert_ne!(seal.catalog.digest(), metadata.digest());
        }
        // Both the catalogue digest and the reported support gaps are deterministic.
        let again = seal_pure_catalog(metadata).expect("second seal");
        assert_eq!(again.catalog.digest(), seal.catalog.digest());
        assert_eq!(again.excluded, seal.excluded);
        assert!(
            seal.excluded
                .windows(2)
                .all(|pair| { (&pair[0].name, &pair[0].kind) < (&pair[1].name, &pair[1].kind) })
        );
        assert!(seal.excluded.iter().all(|entry| !entry.reason.is_empty()));
    }
}
