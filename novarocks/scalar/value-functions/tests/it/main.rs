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

use std::sync::LazyLock;

use novarocks_functions::{EngineFunctionCatalogBuilder, PureEngineFunctionCatalog};

mod variant;

fn installed_catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOGUE: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        use novarocks_functions::FunctionBundleContributor;
        novarocks_value_functions::ValueFunctions
            .contribute(&mut builder)
            .unwrap();
        builder.finish_partial_scalars().unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata.definitions() {
            builder.register(definition.clone()).unwrap();
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    });
    &CATALOGUE
}

mod comparison;
mod extrema;
mod ip_address;
mod typeof_value;
mod uuid;

use novarocks_functions::{
    FunctionArgument, FunctionValueType, PreparedPureKernel, PreparedScalarKernel,
    testkit::{CallCase, CompileRecorder},
};
use std::sync::Arc;

fn value(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

fn prepare(call: &CallCase<'_>) -> Arc<dyn PreparedScalarKernel> {
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    let PreparedPureKernel::Scalar(kernel) = frozen.into_prepared() else {
        panic!("expected a scalar kernel")
    };
    kernel
}

mod candidate_group;

mod binding_control;
