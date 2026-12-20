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

//! Check both private statistics phases with a hand-authored overload and explicit channel mapping.

use crate::testkit::writer::*;
use arrow_schema::DataType;
use novarocks_functions::{FunctionId, FunctionOverloadId};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_AGGREGATE_NAME, ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
    ICEBERG_THETA_STATE_FORMAT_IDENTITY, IcebergFunctionBundle,
};
use novarocks_local_program::ProgramRootRef;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

#[test]
fn writer_statistics_preserve_the_selected_signature_in_both_phases() {
    use crate::writer_statistics::{
        FinishStatisticsChannels, admit_finish_statistics, admit_partial_calls,
        finish_statistics_slots, lower_finish_statistics, lower_partial_calls,
    };
    use novarocks_local_program::{ProgramNodeId, ProgramUnitId, SlotId};

    let fixture = statistics_fixture(
        &IcebergFunctionBundle,
        ICEBERG_THETA_AGGREGATE_NAME,
        ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
        ICEBERG_THETA_STATE_FORMAT_IDENTITY,
    );
    let writer = &fixture.writer.fragment().nodes()[&fixture.writer_node];
    let finish = &fixture.finish.fragment().nodes()[&fixture.finish_node];
    let NodeKind::TableWriter { mut target } = writer.kind.clone() else {
        unreachable!()
    };
    let NodeKind::TableFinish(mut spec) = finish.kind.clone() else {
        unreachable!()
    };
    let key = "fixture.aggregate/sample/(bigint)->binary | (decimal(p,s))->binary";
    for binding in [
        &mut target.partial_aggregates[0].binding,
        &mut spec.final_aggregates[0].binding,
    ] {
        binding.function.function_id = FunctionId::try_new("fixture.aggregate/sample/v1").unwrap();
        binding.function.overload = FunctionOverloadId::try_new(key).unwrap();
        binding.merge_state.as_mut().unwrap().state_format =
            novarocks_functions::AggregateStateFormatIdentity::try_new("fixture/sample/state-v1")
                .unwrap();
    }
    let mut work =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    admit_partial_calls(writer, &target, &mut work).unwrap();
    admit_finish_statistics(finish, &spec, &mut work).unwrap();
    let mut request = |_| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_| Ok::<_, std::convert::Infallible>(());
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let mut next = 0u32;
    let mut slots = |len| {
        (0..len)
            .map(|_| {
                next += 1;
                SlotId(next)
            })
            .collect::<Vec<_>>()
    };
    let output = slots(target.output_schema.fields.len());
    let partial = lower_partial_calls(
        &target,
        &slots(target.input.len()),
        &output,
        &mut work,
        &mut creation,
    )
    .unwrap();
    let mut expressions = crate::expressions::RootMap::new();
    for mapping in &spec.grouped_unpivot.as_ref().unwrap().mappings {
        for constant in &mapping.constants {
            if let UnpivotConstant::Scalar(id) = constant {
                expressions.insert(*id, ProgramRootRef::new(ProgramUnitId::new(0), *id));
            }
        }
    }
    let lowered = lower_finish_statistics(
        &fixture.finish,
        &spec,
        FinishStatisticsChannels {
            node: ProgramNodeId::new(0),
            physical: fixture.finish_node,
            input_slots: &output,
            root_slots: &slots(spec.output_schema.fields.len()),
            statistics_slots: &slots(finish_statistics_slots(&spec)),
            expressions: &expressions,
        },
        &mut work,
        &mut creation,
    )
    .unwrap();
    work.finish().unwrap();
    let final_call = &lowered.plan.calls[0];
    for (resolved, frozen) in [
        (&partial[0].resolved, partial[0].frozen.as_ref().unwrap()),
        (&final_call.resolved, final_call.frozen.as_ref().unwrap()),
    ] {
        assert_eq!(resolved.overload.as_str(), key);
        assert_eq!(frozen.selected().overload.as_str(), key);
        assert_eq!(frozen.function_id().as_str(), "fixture.aggregate/sample/v1");
        assert_eq!(resolved.state_format.as_str(), "fixture/sample/state-v1");
        assert_eq!(resolved.intermediate_type, DataType::Binary);
    }
}
