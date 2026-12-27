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

use arrow_schema::DataType;
use novarocks_functions::{
    testkit::{CallBinding, CallCase, CompileRecorder, installed_functions},
    *,
};
use novarocks_mv_functions::MvFunctions;
use novarocks_scalar_types::FunctionNullBehavior;
use std::sync::LazyLock;

pub(super) fn catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOGUE: LazyLock<PureEngineFunctionCatalog> =
        LazyLock::new(|| installed_functions(|builder| MvFunctions.contribute(builder)));
    &CATALOGUE
}

pub(super) fn argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

pub(super) fn value(ty: DataType, nullable: bool) -> FunctionArgument {
    argument(FunctionValueType::new(ty, nullable))
}

pub(super) fn assert_dependent(
    name: &str,
    identity: &str,
    arguments: &[FunctionArgument],
    expected: &FunctionValueType,
    data: bool,
) {
    let function = FunctionId::try_new(identity).unwrap();
    let catalog = catalogue();
    let control = CompileRecorder::new(None);
    let case = CallCase::scalar(name, catalog, CallBinding::Trusted(&function), arguments);
    let bound = case.bind(&control).unwrap();
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(expected.clone())
    );
    let declaration = catalog
        .installed_overload_observed(
            &function,
            FunctionKind::Scalar,
            &bound.selected.overload,
            &control,
        )
        .unwrap();
    let summary = declaration
        .static_scalar_effects_observed(&function, &bound.selected, &control)
        .unwrap();
    assert_eq!(
        summary.own_effects.may_raise_invocation_data, data,
        "{name}"
    );
    assert!(summary.own_effects.may_raise_row_error);
    assert_eq!(
        declaration.effects().null_behavior,
        FunctionNullBehavior::CalledOnNull
    );
    // No ordinary aggregates have been contributed. Valid binding and static
    // admission must not suffice to manufacture a maintenance program.
    assert!(case.prepare_fresh(&bound, &control).is_err(), "{name}");
    assert!(control.snapshot().violation.is_none());
}

pub(super) fn assert_rejected(name: &str, identity: &str, arguments: &[FunctionArgument]) {
    let function = FunctionId::try_new(identity).unwrap();
    let case = CallCase::scalar(
        name,
        catalogue(),
        CallBinding::Trusted(&function),
        arguments,
    );
    assert!(case.bind(&CompileRecorder::new(None)).is_err(), "{name}");
}
