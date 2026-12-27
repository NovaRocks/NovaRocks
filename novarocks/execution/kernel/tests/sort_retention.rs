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

//! Only this test executable installs the allocator used by the server.
#![cfg(novarocks_dev_controls)]

use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_execution::{
    exec::{
        operators::{run_funded_program_for_test, sort_retention_for_test},
        pipeline::{
            operator::input_construction::try_runtime_input_construction_factory,
            pipeline::representation_construction_profile,
        },
    },
    runtime::{
        function_set::ExecutionFunctionSetBuilder, layout_probe::LayoutProbe,
        runtime_state::RuntimeErrorState,
    },
};
use novarocks_functions::FunctionBundleContributor;
use novarocks_local_program::{ProgramNodeId, ProgramNodeKind};
use novarocks_local_program_testkit::system_relation::{compile_list, list_package};
use novarocks_memory::attribution::AttributingAllocator;
use std::{alloc::System, sync::Arc};

#[global_allocator]
static ALLOCATOR: AttributingAllocator<System> = AttributingAllocator::new(System);

#[test]
fn sealed_runs_are_paid_once_until_the_original_cursor_exits() {
    let mut builder = ExecutionFunctionSetBuilder::new();
    AggregateFunctions
        .contribute(builder.catalog_builder_mut())
        .unwrap();
    let program = |sort| compile_list(list_package(sort, true, false, false));
    let input =
        run_funded_program_for_test(program(false), Arc::new(builder.seal().unwrap())).unwrap();
    let sorted = program(true);
    let sort = sorted
        .graph()
        .nodes()
        .iter()
        .position(|node| matches!(node.kind(), ProgramNodeKind::Sort { .. }))
        .unwrap();
    let construction = try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        LayoutProbe::new("retained sort"),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let [sealed, merging, released] =
        sort_retention_for_test(sorted, ProgramNodeId::new(sort), construction, &input[0]).unwrap();
    assert!(sealed > 0);
    assert!(
        merging > 0 && merging <= sealed,
        "sealed={sealed} merging={merging}"
    );
    assert_eq!(released, 0);
}
