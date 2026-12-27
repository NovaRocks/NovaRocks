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

//! Check exact private specialization errors and metadata-only admission.

use crate::FragmentCompileError;
use crate::testkit::table_function::*;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionKind, FunctionOverloadId, PureEngineFunctionCatalog,
};
use novarocks_physical_plan::NodeKind;
use novarocks_scalar_types::CompilePhase;
use std::sync::Arc;

fn unnest_catalog() -> PureEngineFunctionCatalog {
    crate::fixtures::FUNCTIONS.relational(&[("unnest", FunctionKind::Table)])
}

/// A sealed catalog with no table kernel at all: only RAND is installed.
fn rand_catalog() -> PureEngineFunctionCatalog {
    crate::fixtures::rng_subset()
}

#[test]
fn ordinality_is_a_host_output_outside_the_complete_kernel_relation() {
    use novarocks_local_program::{ProgramNodeKind, TableFunctionOutputSlot};
    let catalog = unnest_catalog();
    let fixture = fixture(
        &Shape {
            lists: 2,
            ..Shape::inner(vec![Out::Result(0), Out::Result(1), Out::Ordinality])
        },
        &catalog,
    );
    let program = try_compile(fixture.package, &catalog).unwrap();
    let node = &program.graph().nodes()[program.graph().root().index()];
    let ProgramNodeKind::TableFunction {
        param_slots,
        fn_result_slots,
        output_slot_sources,
        ..
    } = node.kind()
    else {
        panic!("expected table expansion")
    };
    assert_eq!(param_slots.len(), 2);
    assert_eq!(fn_result_slots.len(), 2);
    assert!(matches!(
        output_slot_sources.as_slice(),
        [
            TableFunctionOutputSlot::Result { index: 0 },
            TableFunctionOutputSlot::Result { index: 1 },
            TableFunctionOutputSlot::Ordinality
        ]
    ));
}

#[test]
fn table_function_unknown_identity_is_not_a_capability_refusal() {
    let fixture = fixture(
        &Shape::inner(vec![Out::Key, Out::Result(0)]),
        &unnest_catalog(),
    );
    let error = try_compile(fixture.package, &rand_catalog()).unwrap_err();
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

#[test]
fn table_function_unknown_overload_is_not_a_capability_refusal() {
    let catalog = unnest_catalog();
    let fixture = fixture(&Shape::inner(vec![Out::Result(0)]), &catalog);
    let mut node = fixture.package.fragment().nodes()[&TABLE].clone();
    let NodeKind::TableFunction { function, .. } = &mut node.kind else {
        panic!("expected the fixture table function")
    };
    let unknown = FunctionOverloadId::try_new("test.table/unknown-overload/v1").unwrap();
    function.overload = unknown.clone();
    let mut work =
        novarocks_scalar_types::CompileCheckpoints::try_new(&Control, CompilePhase::LowerProgram)
            .unwrap();
    let error =
        crate::table_function::admit_table_function(&node, &catalog, &mut work).unwrap_err();
    assert!(!error.is_unsupported());
    assert!(matches!(
        &error,
        FragmentCompileError::Owner { error, .. }
            if matches!(error.downcast_ref::<crate::expressions::ExpressionLoweringError>(),
                Some(crate::expressions::ExpressionLoweringError::Specialization(
                    novarocks_functions::FunctionSpecializationFailure::Binding(
                        novarocks_functions::FunctionBindingError::UnknownOverload(actual))))
                    if actual == &unknown)
    ));
}

/// Lookup-level coverage: a pure seal cannot contain a metadata-only entry.
#[test]
fn table_function_metadata_without_pure_owner_remains_a_capability_refusal() {
    let catalog = unnest_catalog();
    let fixture = fixture(&Shape::inner(vec![Out::Result(0)]), &catalog);
    let NodeKind::TableFunction { function, .. } = &fixture.package.fragment().nodes()[&TABLE].kind
    else {
        panic!("expected the fixture table function")
    };
    let original = catalog
        .metadata()
        .definition("unnest", FunctionKind::Table)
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
    let error =
        crate::table_function::table_function_abi(function, &metadata, &Control).unwrap_err();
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
