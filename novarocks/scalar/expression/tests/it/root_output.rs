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

//! Check a delivered root against the type its compiled unit declares.

use novarocks_expression::CompiledExprSet;
use novarocks_expression_types::RootOrdinal;
use novarocks_functions::{
    FunctionIntrinsicRowError, SelectedValues,
    testkit::output_contract::{DeliveredOutput, check_output},
};
use novarocks_scalar_types::FunctionValueType;

pub(super) fn root_type(unit: &CompiledExprSet, root: RootOrdinal) -> FunctionValueType {
    let definition = unit.root(root).unwrap().definition;
    unit.definitions()
        .node(definition)
        .and_then(|node| node.value_type())
        .expect("a root delivers one value")
        .clone()
}

#[track_caller]
pub(super) fn assert_root(declared: &FunctionValueType, output: &SelectedValues<'_>) {
    let rows = output.selection().iter().collect::<Vec<_>>();
    let checked = check_output(
        DeliveredOutput {
            values: output.values(),
            errors: output.errors(),
            original_rows: Some(&rows),
        },
        declared,
        FunctionIntrinsicRowError::MayRaise,
    );
    if let Err(violation) = checked {
        panic!("{violation}");
    }
}
