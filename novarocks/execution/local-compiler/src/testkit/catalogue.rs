// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Install only the functions requested by a lowering fixture. The test binaries
//! supply the real bundles so the compiler keeps its production dependencies.

use novarocks_functions::{
    EngineFunctionCatalog, FunctionBundleContributor, FunctionKind, PureEngineFunctionCatalog,
    testkit::{bundle_metadata, installed_functions, scalar_subset},
};
use novarocks_scalar_types::OperatorFunction;
use std::sync::OnceLock;

type Bundle = &'static (dyn FunctionBundleContributor + Sync);

pub struct Catalogues {
    numeric: Bundle,
    value: Bundle,
    relational: [Bundle; 3],
    rng: OnceLock<PureEngineFunctionCatalog>,
    controls: OnceLock<EngineFunctionCatalog>,
    predicates: OnceLock<EngineFunctionCatalog>,
    relations: OnceLock<EngineFunctionCatalog>,
}

impl Catalogues {
    pub const fn new(numeric: Bundle, value: Bundle, relational: [Bundle; 3]) -> Self {
        Self {
            numeric,
            value,
            relational,
            rng: OnceLock::new(),
            controls: OnceLock::new(),
            predicates: OnceLock::new(),
            relations: OnceLock::new(),
        }
    }

    pub fn rng_subset(&self) -> PureEngineFunctionCatalog {
        self.rng
            .get_or_init(|| scalar_subset(&bundle_metadata(&[self.numeric]), &["rand"]))
            .clone()
    }

    pub fn controls(&self, names: &[&str]) -> PureEngineFunctionCatalog {
        let metadata = self
            .controls
            .get_or_init(|| bundle_metadata(&[self.numeric, self.value]));
        scalar_subset(metadata, names)
    }

    pub fn predicate(&self, operator: OperatorFunction) -> PureEngineFunctionCatalog {
        let metadata = self
            .predicates
            .get_or_init(|| bundle_metadata(&[self.value]));
        scalar_subset(metadata, &[operator.catalog_name()])
    }

    pub fn relational_metadata(&self) -> &EngineFunctionCatalog {
        self.relations.get_or_init(|| {
            let [aggregate, window, collection] = self.relational;
            bundle_metadata(&[aggregate, window, collection])
        })
    }

    pub fn relational(&self, calls: &[(&str, FunctionKind)]) -> PureEngineFunctionCatalog {
        relational(self.relational_metadata(), calls)
    }
}

pub(super) fn relational(
    metadata: &EngineFunctionCatalog,
    calls: &[(&str, FunctionKind)],
) -> PureEngineFunctionCatalog {
    installed_functions(|builder| {
        for &(name, kind) in calls {
            builder.register(metadata.definition(name, kind).unwrap().clone())?;
        }
        Ok(())
    })
}

/// Equal prefixes come from one canonical function name. Each installed
/// overload keeps its own derived key, complete selection and state format.
pub static ROW_COUNT: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| "fixture_row_count_".repeat(80));

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CountInput {
    Rows,
    Integer,
    Text,
}

pub fn row_count_catalog(inputs: &[CountInput]) -> PureEngineFunctionCatalog {
    use arrow_schema::DataType;
    use novarocks_functions::{
        AggregateBindingDeclaration, AggregateBindingSelection, AggregateOverloadFacts,
        AggregateStateFormatIdentity, FunctionArgumentType, FunctionBindingSelection,
        FunctionDefinition, FunctionResultType, FunctionValueType, FunctionVisibility,
        PureKernelAbi,
        authoring::{Implementation, ProtocolOverload, register_overloads},
    };
    use novarocks_local_program::testkit::relational::Owner;
    use novarocks_scalar_types::AggregateStateArgumentContract;
    use std::sync::Arc;
    let mut owner = Owner::new(FunctionKind::Aggregate, &[PureKernelAbi::AggregateWindowV1]);
    let effects = owner.declaration.overloads()[0].effects.clone().unwrap();
    let implementation = owner.implementations[0].implementation.clone();
    let state_argument_contract = AggregateStateArgumentContract::ExactSignature;
    let entries = inputs.iter().map(|input| {
        let (signature, argument, result, carrier, state) = match input {
            CountInput::Rows => (
                "()->bigint",
                None,
                "bigint",
                DataType::Int64,
                "fixture/count/rows-v1",
            ),
            CountInput::Integer => (
                "(bigint)->varbinary",
                Some(FunctionValueType::new(DataType::Int64, false)),
                "varbinary",
                DataType::Binary,
                "fixture/count/int-v1",
            ),
            CountInput::Text => (
                "(varchar)->varbinary",
                Some(FunctionValueType::new(DataType::Utf8, true)),
                "varbinary",
                DataType::Binary,
                "fixture/count/text-v1",
            ),
        };
        let state_format = AggregateStateFormatIdentity::try_new(state).unwrap();
        let output = FunctionValueType::new(carrier, argument.is_some());
        ProtocolOverload {
            variant: (argument, output, state_format.clone()),
            signature: signature.into(),
            result_pattern: result.into(),
            display: vec![],
            implementation: Implementation::Installed {
                effects: effects.clone(),
                implementation: implementation.clone(),
                abi: match input {
                    CountInput::Rows => PureKernelAbi::AggregateWindowV1,
                    CountInput::Integer | CountInput::Text => PureKernelAbi::AggregateV1,
                },
            },
            aggregate: Some((
                AggregateBindingDeclaration {
                    state_argument_contract,
                    intermediate_pattern: result.into(),
                    state_format,
                },
                AggregateOverloadFacts::default(),
            )),
        }
    });
    let registration = register_overloads(
        &ROW_COUNT,
        FunctionKind::Aggregate,
        FunctionVisibility::Public,
        entries,
        None,
    )
    .unwrap();
    owner.declaration = registration.declaration;
    owner.implementations = registration.implementations;
    owner.selections = registration
        .variants
        .into_iter()
        .map(|(overload, (argument, output, state_format))| {
            Arc::new(FunctionBindingSelection {
                overload,
                argument_types: argument
                    .into_iter()
                    .map(FunctionArgumentType::Value)
                    .collect::<Vec<_>>()
                    .into(),
                result_type: FunctionResultType::Scalar(output.clone()),
                aggregate: Some(AggregateBindingSelection {
                    state_argument_contract,
                    intermediate_type: output,
                    state_format,
                }),
            })
        })
        .collect();
    let manifest = owner.manifest();
    let definition = FunctionDefinition::try_new_pure_aggregate_window(
        ROW_COUNT.as_str(),
        FunctionVisibility::Public,
        Arc::new(owner),
    )
    .unwrap();
    novarocks_local_program::testkit::relational::seal(definition, manifest).unwrap()
}

/// Check selection independently of the diagnostic name on the local call.
pub fn assert_count_binding(
    catalog: &PureEngineFunctionCatalog,
    frozen: &novarocks_local_program::FrozenAggregateSelection,
    resolved: &novarocks_functions::ResolvedAggregateSignature,
    prepared: &novarocks_functions::AggregateCallContract,
) {
    use novarocks_functions::{FunctionArgumentType, FunctionResultType};
    let call = prepared.call();
    let selected = call.selected();
    let key = &selected.overload;
    let installed = catalog
        .installed_overload_observed(
            call.function_id(),
            FunctionKind::Aggregate,
            key,
            &crate::testkit::writer::FixtureControl,
        )
        .unwrap();
    let expected_abi = if resolved.argument_types.is_empty() {
        novarocks_functions::PureKernelAbi::AggregateWindowV1
    } else {
        novarocks_functions::PureKernelAbi::AggregateV1
    };
    assert_eq!(installed.implementation().abi, expected_abi);
    assert_eq!(&installed.implementation().overload, key);
    assert_eq!(frozen.function_id(), call.function_id());
    assert_eq!(frozen.selected(), selected);
    assert_eq!(resolved.overload.as_str(), key.as_str());
    assert_eq!(
        resolved.intermediate_type,
        *prepared.intermediate_type().data_type()
    );
    assert_eq!(resolved.output_type, *prepared.final_type().data_type());
    assert_eq!(&resolved.state_format, prepared.state_format());
    let (signature, state) = match resolved.argument_types.as_slice() {
        [] => ("()->bigint", "fixture/count/rows-v1"),
        [arrow_schema::DataType::Int64] => ("(bigint)->varbinary", "fixture/count/int-v1"),
        [arrow_schema::DataType::Utf8] => ("(varchar)->varbinary", "fixture/count/text-v1"),
        other => panic!("unexpected argument types {other:?}"),
    };
    assert_eq!(
        key,
        &novarocks_functions::aggregate_overload_id(&ROW_COUNT, signature).unwrap()
    );
    assert_eq!(resolved.state_format.as_str(), state);
    let arguments = selected
        .argument_types
        .iter()
        .map(|arg| {
            let FunctionArgumentType::Value(ty) = arg else {
                panic!("expected value")
            };
            ty.data_type().clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(resolved.argument_types, arguments);

    let matches = |selection: &novarocks_functions::FunctionBindingSelection| {
        frozen
            .matches_selection_observed::<novarocks_scalar_types::ValueTypeError>(
                call.function_id(),
                selection,
                frozen.logical_argument_count(),
                || Ok(()),
            )
            .unwrap()
    };
    assert!(matches(selected));
    let sibling = catalog
        .metadata()
        .definition(&ROW_COUNT, FunctionKind::Aggregate)
        .unwrap()
        .binding_declaration()
        .unwrap()
        .overloads()
        .iter()
        .find(|entry| entry.identity != *key)
        .unwrap();
    let shared_prefix = key
        .as_str()
        .bytes()
        .zip(sibling.identity.as_str().bytes())
        .take_while(|(left, right)| left == right)
        .count();
    assert!(shared_prefix >= ROW_COUNT.len());
    let mut wrong = selected.clone();
    wrong.overload = sibling.identity.clone();
    assert!(!matches(&wrong));
    let mut wrong = selected.clone();
    wrong.aggregate.as_mut().unwrap().state_format =
        sibling.aggregate.as_ref().unwrap().state_format.clone();
    assert!(!matches(&wrong));
    let mut wrong = selected.clone();
    wrong.result_type = FunctionResultType::Scalar(
        prepared
            .final_type()
            .with_nullable(!prepared.final_type().nullable())
            .unwrap(),
    );
    assert!(!matches(&wrong));
}
