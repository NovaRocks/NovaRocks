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

use novarocks_functions::EngineFunctionCatalogBuilder;
use novarocks_functions::FunctionKind;
use novarocks_functions::InstalledPureKernel;
use novarocks_functions::OperatorFunctionCatalogError;
use novarocks_functions::PureCatalogError;
use novarocks_functions::testkit;
use novarocks_functions::validate_installed_operator_functions;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, OperatorFunction, PureCompileControl,
};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn otherwise_valid_partial_catalogue_has_no_operator_definition() {
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(testkit::identity_scalar(
            "identity_fixture",
            novarocks_functions::FunctionVisibility::Public,
            false,
        ))
        .unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(metadata.definitions()[0].clone()).unwrap();
    let catalog = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    assert!(matches!(
        validate_installed_operator_functions(&catalog, &Control),
        Err(OperatorFunctionCatalogError::MissingDefinition(id))
            if id == OperatorFunction::Negation.function_id()
    ));
}

#[test]
fn an_operator_definition_without_all_of_its_installation_records_cannot_seal() {
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(testkit::identity_scalar(
            OperatorFunction::Negation.catalog_name(),
            novarocks_functions::FunctionVisibility::Hidden,
            false,
        ))
        .unwrap();
    let metadata = builder.seal_bound().unwrap();
    let id = OperatorFunction::Negation.function_id();
    let definition = metadata.definition_by_id(&id).unwrap();
    let mut installed: Vec<_> = definition
        .binding_declaration()
        .unwrap()
        .overloads()
        .iter()
        .map(|overload| {
            let actual = metadata
                .pure_overload_declaration_observed(
                    &id,
                    FunctionKind::Scalar,
                    &overload.identity,
                    &Control,
                )
                .unwrap();
            InstalledPureKernel {
                function: id.clone(),
                kind: FunctionKind::Scalar,
                implementation: actual.implementation().clone(),
                aggregate_state_format: None,
            }
        })
        .collect();
    assert!(installed.pop().is_some());
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition.clone()).unwrap();
    assert!(matches!(
        builder.seal_pure(installed),
        Err(PureCatalogError::InstalledManifestMismatch)
    ));
}

#[test]
fn decimal_value_operations_preserve_both_scales_and_reject_non_decimal_inputs() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        ArithmeticOperator, FunctionValueType,
        trino_decimal::{self, DecimalArithmetic},
    };

    let left = FunctionValueType::new(DataType::Decimal128(3, 1), false);
    let right = FunctionValueType::new(DataType::Decimal128(4, 3), true);
    let add = ArithmeticOperator::Add;
    assert_eq!(
        trino_decimal::result_shape(add, &left, &right).unwrap(),
        (6, 3)
    );
    assert_eq!(
        DecimalArithmetic::try_new(add, &left, &right)
            .unwrap()
            .evaluate(123, -345)
            .unwrap(),
        11955
    );
    let invalid = FunctionValueType::new(DataType::Int64, false);
    assert!(trino_decimal::result_shape(add, &left, &invalid).is_err());
    assert!(DecimalArithmetic::try_new(add, &invalid, &right).is_err());
}
