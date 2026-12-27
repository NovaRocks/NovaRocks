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

//! Inspect the private expression failure and query the window ABI against metadata without a pure owner.

use crate::FragmentCompileError;
use crate::fixtures::FUNCTIONS;
use crate::testkit::window::*;
use novarocks_functions::{EngineFunctionCatalogBuilder, FunctionKind};
use novarocks_physical_plan::NodeKind;
use std::sync::Arc;

#[test]
fn window_unknown_identity_is_not_a_capability_refusal() {
    let error = try_compile(
        FUNCTIONS.relational_metadata(),
        &Shape {
            partitioned: true,
            ordered: true,
            calls: vec![Call::uninstalled_aggregate("avg", &[Arg::Column(X)])],
        },
    )
    .unwrap_err();
    assert!(!error.is_unsupported());
    assert!(matches!(
        &error,
        FragmentCompileError::Owner { error, .. }
            if matches!(error.downcast_ref::<crate::expressions::ExpressionLoweringError>(),
                Some(crate::expressions::ExpressionLoweringError::Specialization(
                    novarocks_functions::FunctionSpecializationFailure::Binding(
                        novarocks_functions::FunctionBindingError::UnknownFunction))))
    ));
}

/// Lookup-level coverage: a pure seal cannot contain a metadata-only entry.
#[test]
fn window_metadata_without_pure_owner_remains_a_capability_refusal() {
    let catalog = catalog(FUNCTIONS.relational_metadata());
    let source = package(
        FUNCTIONS.relational_metadata(),
        &Shape {
            partitioned: true,
            ordered: true,
            calls: vec![Call::window("row_number", &[])],
        },
        &catalog,
    );
    let NodeKind::Window(spec) = &source.fragment().nodes()[&WINDOW].kind else {
        panic!("expected the fixture window")
    };
    let function = &spec.calls[0].binding;
    let original = catalog
        .metadata()
        .definition("row_number", FunctionKind::Window)
        .unwrap();
    let metadata_only = novarocks_functions::FunctionDefinition::try_new_bound(
        original.canonical_name(),
        original.visibility(),
        original.binding_declaration().unwrap().clone(),
        Arc::new(original.binding_resolver().unwrap().clone()),
    )
    .unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(metadata_only).unwrap();
    let metadata = builder.seal_bound().unwrap();
    let error = crate::window::window_function_abi(function, &metadata, &Control).unwrap_err();
    assert!(error.is_unsupported());
    assert!(matches!(
        &error,
        FragmentCompileError::Owner { error, .. }
            if matches!(error.downcast_ref::<crate::expressions::ExpressionLoweringError>(),
                Some(crate::expressions::ExpressionLoweringError::Specialization(
                    novarocks_functions::FunctionSpecializationFailure::MissingPureImplementation(actual)))
                    if actual == &function.overload)
    ));
}
