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

use arrow_array::{ArrayRef, Decimal128Array};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalog, EngineFunctionCatalogBuilder, EvaluatedArgument,
    FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionKind,
    FunctionResultType, FunctionValueType, KernelEvaluationControl, KernelFailure,
    PreparedPureKernel, PureEngineFunctionCatalog, ResolvedFunctionBinding,
    ScalarEvaluationInstance,
    testkit::{
        BoundCall, CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, ScalarReport, check_scalar},
    },
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};

pub struct Control;

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("Numeric kernels must not wait")
    }
}

pub fn catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOGUE: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        use novarocks_functions::FunctionBundleContributor;
        novarocks_numeric_functions::NumericFunctions
            .contribute(&mut builder)
            .unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata
            .definitions()
            .iter()
            .filter(|d| d.pure_definition_exclusion().is_none())
        {
            builder.register(definition.clone()).unwrap()
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    });
    &CATALOGUE
}

pub fn resolve_exact_scalar(
    catalog: &EngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    catalog
        .resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            &Control,
        )
        .unwrap_or_else(|error| panic!("{name} must bind exactly: {error}"))
}

pub fn scalar_result(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        panic!("scalar binding must have a scalar result")
    };
    result
}

pub fn argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}
pub fn arguments(arrays: &[ArrayRef]) -> Vec<FunctionArgument> {
    arrays
        .iter()
        .map(|a| {
            argument(FunctionValueType::new(
                a.data_type().clone(),
                a.null_count() != 0,
            ))
        })
        .collect()
}
pub fn bind(name: &str, types: &[DataType]) -> Result<BoundCall, FunctionBindingError> {
    let args = types
        .iter()
        .map(|t| argument(FunctionValueType::new(t.clone(), *t == DataType::Null)))
        .collect::<Vec<_>>();
    CallCase::scalar(name, catalogue(), CallBinding::User(name), &args).bind(&Control)
}
pub fn instance(kernel: &PreparedPureKernel) -> ScalarEvaluationInstance {
    let PreparedPureKernel::Scalar(kernel) = kernel else {
        panic!("expected a prepared scalar")
    };
    ScalarEvaluationInstance::instantiate(Arc::clone(kernel)).unwrap()
}
pub fn prepare(name: &str, args: &[FunctionArgument]) -> ScalarEvaluationInstance {
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), args);
    let bound = call.bind(&Control).unwrap();
    instance(call.prepare_fresh(&bound, &Control).unwrap().prepared())
}

pub fn decimal(values: Vec<i128>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .unwrap(),
    )
}
pub fn error(reason: DataFailureReason, message: &str) -> ExpectedRow<'_> {
    ExpectedRow::RowError {
        reason,
        message,
        public_diagnostic: None,
    }
}

pub fn check(
    name: &str,
    arrays: &[ArrayRef],
    expected: ArrayRef,
    nullable: bool,
    rows: &[ExpectedRow<'_>],
) -> ScalarReport {
    let bindings = arguments(arrays);
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &bindings);
    let runtime = arrays
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let result = FunctionValueType::new(expected.data_type().clone(), nullable);
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), rows);
    if expected.data_type() == &DataType::Float64 {
        case.compare_values = Some(super::binary_runtime::float_value_matches)
    }
    check_scalar(&case).unwrap()
}
