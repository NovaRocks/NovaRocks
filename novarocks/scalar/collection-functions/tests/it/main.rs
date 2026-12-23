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

mod access;
mod array_repeat_core;
mod concat;
mod generation;
mod join;
mod map;
mod map_projection;
mod order;
mod relation;
mod structure;
mod unnest;

use novarocks_collection_functions::CollectionFunctions;
use novarocks_functions::{
    EngineFunctionCatalog, EngineFunctionCatalogBuilder, FunctionArgument, FunctionBindingRequest,
    FunctionBundleContributor, FunctionId, FunctionKind, FunctionResultType, FunctionValueType,
    PreparedPureKernel, PreparedScalarKernel, PureEngineFunctionCatalog, ResolvedFunctionBinding,
    testkit::{CallBinding, CallCase, CompileRecorder, PreparedCallPair},
};
use novarocks_scalar_types::OperatorFunction;
use std::sync::{Arc, LazyLock};

fn catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOG: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        CollectionFunctions.contribute(&mut builder).unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata
            .definitions()
            .iter()
            .filter(|d| d.pure_definition_exclusion().is_none())
        {
            builder.register(definition.clone()).unwrap();
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    });
    &CATALOG
}

fn resolve_exact_scalar(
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
            novarocks_functions::binding_test_control(),
        )
        .unwrap_or_else(|error| panic!("{name} must bind exactly: {error}"))
}

fn scalar_result(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        panic!("scalar binding must have a scalar result")
    };
    result
}

fn nullable_argument(data_type: arrow_schema::DataType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::new(data_type, true),
        constant: None,
    }
}

fn prepare(name: &str, types: &[FunctionValueType]) -> PreparedCallPair {
    let args: Vec<_> = types
        .iter()
        .map(|value_type| FunctionArgument::Value {
            value_type: value_type.clone(),
            constant: None,
        })
        .collect();
    let id;
    let binding = match name {
        "__array_subscript" => CallBinding::Operator(OperatorFunction::ArraySubscript),
        "__map_subscript" => {
            id = FunctionId::try_new("builtin.scalar/__map_subscript/v1").unwrap();
            CallBinding::Trusted(&id)
        }
        _ => CallBinding::User(name),
    };
    let call = CallCase::scalar(name, catalogue(), binding, &args);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    assert!(control.snapshot().violation.is_none());
    PreparedCallPair::try_new(bound, fresh, frozen).unwrap()
}

fn kernels(pair: &PreparedCallPair) -> [Arc<dyn PreparedScalarKernel>; 2] {
    [pair.fresh(), pair.frozen()].map(|prepared| {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected a scalar kernel")
        };
        Arc::clone(kernel)
    })
}

mod collection_lambda;
mod collection_projection;

mod projection;
