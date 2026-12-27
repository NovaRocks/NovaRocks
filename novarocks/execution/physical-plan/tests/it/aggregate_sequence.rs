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
use novarocks_physical_plan::testkit::aggregate::{
    BindingDrift, add_aggregate, add_connector_scan, aggregate_binding, properties,
};
use novarocks_physical_plan::testkit::plan::{dop, ty};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;

fn invalid_finalization(
    phase: AggregatePhase,
    group_types: &[ValueType],
    state_type: ValueType,
    distribution: Distribution,
    distinct: bool,
) -> String {
    let input_properties = properties(distribution);
    let mut builder = FragmentBuilder::new(FragmentId::new(31));
    let mut field_types = group_types.to_vec();
    field_types.push(state_type);
    let (scan, values) = add_connector_scan(&mut builder, &field_types, input_properties.clone());
    let group_count = group_types.len();
    let (aggregate, _) = add_aggregate(
        &mut builder,
        scan,
        &values[..group_count],
        values[group_count],
        phase,
        BindingDrift::None,
        distinct,
        AggregateCallId::new(31),
        input_properties,
    );
    builder
        .finish_fixture_definition(
            aggregate,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap_err()
        .to_string()
}

#[test]
fn global_single_and_final_require_singleton_input() {
    assert!(
        invalid_finalization(
            AggregatePhase::Single,
            &[],
            ty(DataType::Int64, false),
            Distribution::RoundRobin,
            false,
        )
        .contains("aggregate finalization lacks complete group co-location")
    );
    assert!(
        invalid_finalization(
            AggregatePhase::Final,
            &[],
            ty(DataType::Binary, false),
            Distribution::RoundRobin,
            false,
        )
        .contains("aggregate finalization lacks complete group co-location")
    );
}

#[test]
fn grouped_final_rejects_round_robin_input() {
    assert!(
        invalid_finalization(
            AggregatePhase::Final,
            &[ty(DataType::Int64, false)],
            ty(DataType::Binary, false),
            Distribution::RoundRobin,
            false,
        )
        .contains("aggregate finalization lacks complete group co-location")
    );
}

#[test]
fn state_consuming_phase_rejects_distinct() {
    for phase in [AggregatePhase::Intermediate, AggregatePhase::Final] {
        assert!(
            invalid_finalization(
                phase,
                &[],
                ty(DataType::Binary, false),
                Distribution::Singleton,
                true,
            )
            .contains("state-consuming aggregate phase cannot apply DISTINCT again")
        );
    }
}

#[test]
fn state_consumers_require_the_selected_function_overload_and_format() {
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(
        &novarocks_physical_plan::testkit::package::Control,
        CompilePhase::Validate,
    )
    .unwrap();
    let partial = aggregate_binding(AggregatePhase::Partial, BindingDrift::None);
    for phase in [AggregatePhase::Intermediate, AggregatePhase::Final] {
        let consumer = aggregate_binding(phase, BindingDrift::None);
        assert!(aggregate_bindings_match_observed(&partial, &consumer, &mut work).unwrap());
        for drift in [
            BindingDrift::Function,
            BindingDrift::Overload,
            BindingDrift::StateFormat,
        ] {
            let changed = aggregate_binding(phase, drift);
            assert_eq!(partial.intermediate_type(), changed.intermediate_type());
            assert!(!aggregate_bindings_match_observed(&partial, &changed, &mut work).unwrap());
        }
    }
    work.finish().unwrap();
}

#[test]
fn aggregate_call_identity_is_unique_across_a_fragment() {
    let singleton = properties(Distribution::Singleton);
    let mut builder = FragmentBuilder::new(FragmentId::new(32));
    let (scan, inputs) = add_connector_scan(
        &mut builder,
        &[ty(DataType::Int64, false)],
        singleton.clone(),
    );
    let call = AggregateCallId::new(41);
    let (first, first_output) = add_aggregate(
        &mut builder,
        scan,
        &[],
        inputs[0],
        AggregatePhase::Single,
        BindingDrift::None,
        false,
        call,
        singleton.clone(),
    );
    let (second, _) = add_aggregate(
        &mut builder,
        first,
        &[],
        *first_output.last().unwrap(),
        AggregatePhase::Single,
        BindingDrift::None,
        false,
        call,
        singleton,
    );

    let error = builder
        .finish_fixture_definition(
            second,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("aggregate call identity must be unique within its fragment"));
}

#[test]
fn grouped_state_topn_key_domain_matches_comparison_and_partitioning() {
    let comparator = OrderedComparisonAlgorithm::ScalarOrderV1;
    for data_type in [
        DataType::Boolean,
        DataType::Int64,
        DataType::Utf8,
        DataType::Date32,
    ] {
        assert!(grouped_state_topn_key_supported(
            comparator,
            &ty(data_type, true)
        ));
    }
    for data_type in [
        DataType::Float64,
        DataType::Binary,
        DataType::FixedSizeBinary(16),
    ] {
        assert!(!grouped_state_topn_key_supported(
            comparator,
            &ty(data_type, false)
        ));
    }
}
