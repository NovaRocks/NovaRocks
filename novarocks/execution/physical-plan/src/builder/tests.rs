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

//! Inspect and corrupt unpublished builder nodes and values before structural and definition checks.

use super::*;
use crate::testkit::package::package_admission;
use crate::testkit::structure::*;
use crate::*;
use novarocks_scalar_types::CompileControlError;
use std::sync::Mutex;
const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];

#[test]
fn structure_stage_keeps_actual_nested_loop_placement_before_effect_proof() {
    let make = |mode: NestLoopJoinDistribution, fault: u8| {
        let mut builder = empty_builder(0);
        builder
            .add_values(
                NodeId::new(1),
                Box::from([Box::<[crate::RootOrdinal]>::default()]),
                Box::default(),
            )
            .unwrap();
        let right = builder.nodes.get_mut(&NodeId::new(1)).unwrap();
        if mode == NestLoopJoinDistribution::BroadcastRight && fault != 1 {
            right.output_properties.distribution = Distribution::Broadcast;
            right.output_properties.row_multiplicity = RowMultiplicity::Replicated;
        }
        if fault == 2 {
            right.output_properties.row_multiplicity = RowMultiplicity::Replicated;
        }
        let required_right = right.output_properties.clone();
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: NodeId::new(u32::MAX),
                inputs: Box::from([NodeId::new(0), NodeId::new(1)]),
                required_inputs: Box::from([properties(), required_right]),
                output_properties: properties(),
                output: OutputPort {
                    node: NodeId::new(u32::MAX),
                    columns: Box::default(),
                },
                kind: NodeKind::NestLoopJoin {
                    kind: if fault == 3 {
                        JoinKind::RightOuter
                    } else {
                        JoinKind::Cross
                    },
                    distribution: mode,
                    predicate: None,
                    null_extended: Box::default(),
                },
            })
            .unwrap();
        builder
    };
    for mode in [
        NestLoopJoinDistribution::Singleton,
        NestLoopJoinDistribution::BroadcastRight,
    ] {
        finish(
            make(mode, 0),
            u32::MAX,
            PlanLimits::FROZEN,
            &Control::default(),
        )
        .unwrap();
        make(mode, 0)
            .finish_fixture_definition(
                NodeId::new(u32::MAX),
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap();
    }
    for (mode, fault) in [
        (NestLoopJoinDistribution::BroadcastRight, 1),
        (NestLoopJoinDistribution::Singleton, 2),
        (NestLoopJoinDistribution::BroadcastRight, 3),
    ] {
        reject_both(|| make(mode, fault), u32::MAX);
    }
}

fn empty_builder(node: u32) -> FragmentBuilder {
    let mut builder = FragmentBuilder::new(FragmentId::new(u32::MAX));
    builder
        .add_values(
            NodeId::new(node),
            Box::from([Box::<[crate::RootOrdinal]>::default()]),
            Box::default(),
        )
        .unwrap();
    builder
}

fn project_builder() -> FragmentBuilder {
    let mut builder = empty_builder(0);
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: NodeId::new(u32::MAX),
            inputs: Box::from([NodeId::new(0)]),
            required_inputs: Box::from([properties()]),
            output_properties: properties(),
            output: OutputPort {
                node: NodeId::new(u32::MAX),
                columns: Box::default(),
            },
            kind: NodeKind::Project {
                expressions: Box::default(),
            },
        })
        .unwrap();
    builder
}
fn reject_both(make: impl Fn() -> FragmentBuilder, root: u32) {
    assert!(matches!(
        finish(make(), root, PlanLimits::FROZEN, &Control::default()),
        Err(FragmentStructureError::Structure(_))
    ));
    assert!(
        make()
            .finish_fixture_definition(
                NodeId::new(root),
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton
            )
            .is_err()
    );
}
fn compare_prefixes(
    call: impl Fn(&Control) -> Result<Fragment, FragmentStructureError>,
    success: bool,
    all: bool,
) {
    let recording = Control::default();
    assert_eq!(call(&recording).is_ok(), success);
    let trace = recording.trace.lock().unwrap().clone();
    assert!(!trace.is_empty());
    for (at, (_, units)) in trace.iter().enumerate() {
        if !all && at != 0 && at + 1 != trace.len() && *units != 256 {
            continue;
        }
        for cause in CAUSES {
            let refusing = Control {
                trace: Mutex::new(vec![]),
                refusal: Some((at, cause.clone())),
            };
            assert!(
                matches!(call(&refusing), Err(FragmentStructureError::Control(actual)) if actual == cause),
                "refusal at {at}: {cause:?}"
            );
            assert_eq!(*refusing.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn structure_stage_preserves_sparse_zero_max_and_original_one_empty_row() {
    for id in [0, u32::MAX] {
        let fragment = finish(
            empty_builder(id),
            id,
            PlanLimits::FROZEN,
            &Control::default(),
        )
        .unwrap();
        assert_eq!(fragment.id().get(), u32::MAX);
        assert_eq!(fragment.root().get(), id);
        assert_eq!(fragment.nodes().len(), 1);
        let NodeKind::Values { rows } = &fragment.nodes()[&NodeId::new(id)].kind else {
            panic!("not Values")
        };
        assert_eq!(rows.len(), 1);
        assert!(rows[0].is_empty());
        validate_fragment_definition(&fragment).unwrap();
    }
}

#[test]
fn structure_stage_defers_property_derivation_but_definition_and_package_still_reject() {
    let make = || {
        let mut builder = project_builder();
        builder
            .nodes
            .get_mut(&NodeId::new(u32::MAX))
            .unwrap()
            .output_properties
            .distribution = Distribution::RoundRobin;
        builder
    };
    let fragment = finish(make(), u32::MAX, PlanLimits::FROZEN, &Control::default()).unwrap();
    assert_eq!(
        fragment.nodes()[&fragment.root()]
            .output_properties
            .distribution,
        Distribution::RoundRobin
    );
    assert!(
        make()
            .finish_fixture_definition(
                NodeId::new(u32::MAX),
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton
            )
            .is_err()
    );

    let input = FragmentPackageInput {
        constants: ConstantPools::empty(),
        version: PlanVersionId::try_new([9; 16]).unwrap(),
        fragment,

        cuts: FragmentCuts::default(),
        result: None,
        parameters: SemanticParameters::default(),
        scans: BTreeMap::new(),
        writes: BTreeMap::new(),
        layouts: Default::default(),
    };
    assert!(FragmentPackage::try_new(input, package_admission(), &Control::default()).is_err());
}

#[test]
fn structure_stage_keeps_reference_type_owner_and_both_dag_rejection() {
    for fault in [0, 1, 4, 5] {
        reject_both(
            || {
                let mut builder = function_builder();
                match fault {
                    0 => {
                        let NodeKind::Values { rows } =
                            &mut builder.nodes.get_mut(&NodeId::new(0)).unwrap().kind
                        else {
                            unreachable!()
                        };
                        rows[0][0] = crate::RootOrdinal::new(u32::MAX);
                    }
                    1 => {
                        builder.values.get_mut(&ValueId::new(0)).unwrap().ty =
                            ValueType::new(DataType::Boolean, false);
                    }
                    4 => {
                        let node = builder.nodes.get_mut(&NodeId::new(0)).unwrap();
                        node.inputs = Box::from([node.id]);
                        node.required_inputs = Box::from([properties()]);
                    }
                    5 => {
                        builder.values.get_mut(&ValueId::new(0)).unwrap().origin =
                            ValueOrigin::NodeOutput {
                                node: NodeId::new(0),
                                output_ordinal: 1,
                            }
                    }
                    _ => unreachable!(),
                }
                builder
            },
            0,
        );
    }
}

#[test]
fn structure_stage_keeps_property_keys_requirements_and_replica_shape() {
    for fault in 0..4 {
        reject_both(
            || {
                let mut builder = project_builder();
                let root = builder.nodes.get_mut(&NodeId::new(u32::MAX)).unwrap();
                match fault {
                    0 => {
                        root.output_properties.ordering = Box::from([OrderingKey {
                            value: ValueId::new(u32::MAX),
                            direction: SortDirection::Ascending,
                            null_ordering: NullOrdering::First,
                        }])
                    }
                    1 => root.required_inputs[0].distribution = Distribution::RoundRobin,
                    2 => root.output_properties.distribution = Distribution::Broadcast,
                    3 => root.output.columns = Box::from([ValueId::new(u32::MAX)]),
                    _ => unreachable!(),
                }
                builder
            },
            u32::MAX,
        );
    }
}

#[test]
fn structure_stage_original_controls_cover_success_ordinary_tail_and_runtime_filter_quantum() {
    compare_prefixes(
        |control| finish(function_builder(), 0, PlanLimits::FROZEN, control),
        true,
        true,
    );
    compare_prefixes(
        |control| {
            let mut builder = function_builder();
            builder
                .nodes
                .get_mut(&NodeId::new(0))
                .unwrap()
                .output
                .columns = Box::from([ValueId::new(u32::MAX)]);
            finish(builder, 0, PlanLimits::FROZEN, control)
        },
        false,
        true,
    );
    let wide = |control: &Control| {
        let mut builder = empty_builder(u32::MAX);
        for id in 0..320 {
            builder
                .attach_runtime_filter(RuntimeFilterId::new(id))
                .unwrap();
        }
        finish(builder, u32::MAX, PlanLimits::FROZEN, control)
    };
    let good = Control::default();
    let fragment = wide(&good).unwrap();
    assert_eq!(fragment.runtime_filters().len(), 320);
    assert!(
        good.trace
            .lock()
            .unwrap()
            .iter()
            .any(|(_, units)| *units == 256)
    );
    compare_prefixes(wide, true, false);
}

#[test]
fn publication_and_plain_validators_reject_missing_relational_calls() {
    let fixture = crate::testkit::frozen_calls::wide_relation_fixture(3);
    let mut parts = fixture.fragment.into_parts();
    parts.calls = FrozenFragmentCalls::unpublished_empty(parts.id);
    let fragment = Fragment::from(parts);
    let seed = PlanBuilder::new(PlanVersionId::try_new([4; 16]).unwrap());
    let plan = PhysicalPlan::from(PhysicalPlanParts {
        constants: seed.constants,
        parameters: seed.parameters,
        version: seed.version,
        fragments: BTreeMap::from([(fragment.id(), fragment.clone())]),
        edges: BTreeMap::new(),
        write_layouts: BTreeMap::new(),
        runtime_filters: BTreeMap::new(),
        result_port: None,
        annotations: Box::default(),
    });
    for errors in [
        validate_plan(&plan).unwrap_err(),
        validate_fragment(&fragment, &FragmentCuts::default()).unwrap_err(),
    ] {
        assert!(
            errors
                .errors()
                .iter()
                .any(|error| error.path() == "fragment.calls"),
            "{errors:?}"
        );
    }
    assert!(matches!(
        validate_plan_observed(&plan, &Control::default()),
        Err(PlanConstructionError::Calls(FrozenCallError::MissingSite(
            _
        )))
    ));
    for cause in CAUSES {
        let control = Control {
            refusal: Some((0, cause.clone())),
            ..Default::default()
        };
        assert!(matches!(validate_plan_observed(&plan, &control),
            Err(PlanConstructionError::Constants(crate::ConstantReferenceError::Control(error))) if error == cause));
    }
}
