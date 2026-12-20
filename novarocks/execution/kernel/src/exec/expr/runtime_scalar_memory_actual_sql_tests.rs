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

//! Shared SQL input and compiled scan for the runtime filter fixture.

use arrow::datatypes::DataType;
use novarocks_test_compile_to_execute::compiler_results::compiler_results;
use std::sync::Arc;

/// Actual SQL supplies the installed scalar and its original checked tree.
/// The RF fixture separately authors a new complete checked occurrence.
pub(crate) fn scan_shift_source() -> (
    novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
    Arc<novarocks_functions::PureEngineFunctionCatalog>,
) {
    let functions =
        crate::test_catalogue::installed(&[&novarocks_numeric_functions::NumericFunctions]);
    let source = novarocks_sql_testkit::sql_source_with_columns_in(
        functions.clone(),
        "SELECT bitwise_left_shift(v,c) AS r FROM fixture.ndv_null_contract",
        &[("v", DataType::Int64), ("c", DataType::Int32)],
    );
    (source, functions)
}

pub(crate) fn scan_shift_base(
    source: &novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
) -> (
    novarocks_physical_plan::FragmentId,
    Arc<novarocks_local_program::LocalProgram>,
) {
    let mut found = None;
    for (fragment, program) in compiler_results(source, functions) {
        let program = program.unwrap();
        if !program.scan_inputs().is_empty() {
            assert!(found.replace((fragment, Arc::new(program))).is_none());
        }
    }
    found.unwrap()
}
