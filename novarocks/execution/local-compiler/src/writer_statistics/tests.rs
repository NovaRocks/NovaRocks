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

//! The private lowering step reads merge facts directly from each binding.
use crate::testkit::{
    catalogue::{CountInput, ROW_COUNT, row_count_catalog},
    writer::{FixtureControl, statistics_with_catalog},
};
use novarocks_physical_plan::NodeKind;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

#[test]
fn writer_merge_facts_are_required_even_with_an_installed_overload() {
    use CountInput::{Integer, Text};
    let fixture = statistics_with_catalog(row_count_catalog(&[Integer, Text]), &ROW_COUNT);
    let NodeKind::TableWriter { target } =
        &fixture.writer.fragment().nodes()[&fixture.writer_node].kind
    else {
        panic!("writer")
    };
    let NodeKind::TableFinish(spec) = &fixture.finish.fragment().nodes()[&fixture.finish_node].kind
    else {
        panic!("finish")
    };
    let mut work =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    for call in [&target.partial_aggregates[1], &spec.final_aggregates[1]] {
        let mut binding = call.binding.clone();
        let (_, resolved) = super::resolved_signature(&binding, &mut work).unwrap();
        assert_eq!(
            resolved.overload.as_str(),
            binding.function.overload.as_str()
        );
        assert_eq!(resolved.state_format.as_str(), "fixture/count/text-v1");
        binding.merge_state = None;
        assert!(matches!(
            super::resolved_signature(&binding, &mut work),
            Err(crate::FragmentCompileError::Invalid(
                "writer aggregate has no merge state"
            ))
        ));
    }
    work.finish().unwrap();
}
