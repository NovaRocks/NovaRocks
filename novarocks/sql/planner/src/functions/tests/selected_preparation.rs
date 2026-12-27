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

//! Exercise the private scalar effect query with the same captured execution and metadata views.
use super::super::*;
use crate::compiler::SqlFunctionCatalog;
use crate::testkit::selected_preparation::{Control, arguments, input, options};
use novarocks_functions::{FunctionSpecializationFailure, PureKernelAbi};
use novarocks_scalar_types::{ExpressionUseId, SemanticParameters};

#[test]
fn sealed_snapshot_uses_one_execution_entry_with_or_without_metadata_attachment() {
    let original = test_metadata![Numeric, Collection].clone();
    let definition = original
        .definition("cardinality", FunctionKind::Scalar)
        .unwrap();
    let mut metadata = EngineFunctionCatalogBuilder::new();
    metadata
        .register(
            FunctionDefinition::try_new_bound(
                definition.canonical_name(),
                definition.visibility(),
                definition.binding_declaration().unwrap().clone(),
                Arc::new(definition.binding_resolver().unwrap().clone()),
            )
            .unwrap(),
        )
        .unwrap();
    let metadata = metadata.seal_bound().unwrap();
    let control = Control::default();
    let arguments = arguments();
    let source =
        SqlFunctionCatalog::resolve_scalar_binding(&original, "cardinality", &arguments, &control)
            .unwrap();
    let declaration_only =
        SqlFunctionCatalog::resolve_scalar_binding(&metadata, "cardinality", &arguments, &control)
            .unwrap();
    assert_eq!(source, declaration_only);
    assert!(matches!(
        metadata.pure_overload_declaration_observed(
            &source.function_id,
            source.kind,
            &source.selected.overload,
            &control,
        ),
        Err(FunctionSpecializationFailure::MissingPureImplementation(_))
    ));
    let installed = installed![Numeric, Collection];
    let selected = Arc::new(source.selected.clone());
    let uses = [Some(ExpressionUseId::new(0))];
    let parameters = SemanticParameters::try_new([]).unwrap();
    let call = input(&source, &selected, &arguments, &uses, &parameters);
    let direct = installed
        .prepare_fresh(call, selected.clone(), options(), &control)
        .unwrap();
    let expected = installed
        .installed_overload_observed(
            &source.function_id,
            source.kind,
            &source.selected.overload,
            &control,
        )
        .unwrap()
        .static_scalar_effects_observed(&source.function_id, &source.selected, &control)
        .unwrap();

    for catalog in [&original, &metadata] {
        let sql = catalog.snapshot_with_execution(installed.clone());
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(sql.as_ref()),
            control: &control,
        };
        assert_eq!(effects.selected_call(&source).unwrap(), Some(expected));
        let binding = sql
            .resolve_scalar_binding("cardinality", &arguments, &control)
            .unwrap();
        assert_eq!(binding.selected, source.selected);
        assert_eq!(
            binding.admitted_execution_abi,
            Some(PureKernelAbi::ScalarV1)
        );
        let fresh = sql
            .prepare_fresh_selected(call, selected.clone(), options(), &control)
            .unwrap();
        assert_eq!(fresh.call_contract(), direct.call_contract());
        assert_eq!(fresh.effects(), direct.effects());
    }

    let absent = original.snapshot_with_execution(Arc::new(
        novarocks_functions::testkit::scalar_subset(test_metadata![Numeric], &["rand"]),
    ));
    let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: Some(absent.as_ref()),
        control: &control,
    };
    assert!(effects.selected_call(&source).unwrap().is_none());
    assert!(matches!(
        absent.resolve_scalar_binding("cardinality", &arguments, &control),
        Err(FunctionBindingError::UnavailableImplementation(overload)) if overload == source.selected.overload
    ));
}
