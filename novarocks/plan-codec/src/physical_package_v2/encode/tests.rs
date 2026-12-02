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

use super::*;
use crate::physical_package_v2::definition_sources::tests::{
    change_stream_packages, cv_package, repeated_change_stream_packages, rich_package,
    writer_constant_package,
};
use crate::physical_package_v2::prepare_package_wire_in;
use crate::physical_package_v2::provider_sources::tests::checked_read;

use crate::resource_preflight_v2::{DecodeProjectionLimits, FragmentDecodeResourceModel};
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    stop: Option<(usize, CompileControlError)>,
    trace: Mutex<Vec<u32>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        trace.push(units);
        match self.stop.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}

fn fixtures() -> Vec<(&'static str, p::FragmentPackage)> {
    let mut fixtures = vec![
        ("rich", rich_package()),
        ("cv", cv_package()),
        ("writer", writer_constant_package()),
        ("data-read", checked_read(false)),
        ("metadata-read", checked_read(true)),
    ];
    for package in change_stream_packages() {
        let name = match package.fragment().id().get() {
            1 => "change-stream-writer",
            2 => "logical-change-finish",
            3 => "independent-router-summary",
            _ => panic!("the fixture must have exactly its three declared fragments"),
        };
        fixtures.push((name, package));
    }
    for package in repeated_change_stream_packages() {
        let name = match package.fragment().id().get() {
            1 => "repeated-change-stream-writer",
            2 => "repeated-logical-change-finish",
            3 => "repeated-independent-router-summary",
            _ => unreachable!(),
        };
        fixtures.push((name, package));
    }
    fixtures
}

fn decode_limits() -> DecodeProjectionLimits {
    DecodeProjectionLimits {
        max_input_bytes: 64 << 20,
        max_requested_heap_bytes: 512 << 20,
        max_message_occurrences: 1_000_000,
        max_scalar_elements: 1_000_000,
        max_field_occurrences: 1_000_000,
        max_copied_bytes: 512 << 20,
        max_initialization_bytes: 512 << 20,
        max_wire_depth: 100,
    }
}

#[test]
fn whole_sender_emits_every_component_of_actual_checked_packages() {
    for (name, package) in fixtures() {
        let out = encode_fragment_package(&package, &Control::default())
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let fragment = out.fragment.as_ref().expect("fragment");
        let original = package.fragment();
        assert_eq!(out.plan_version.len(), 16, "{name}");
        assert!(out.required.is_some(), "{name}");
        assert!(out.types.is_some(), "{name}");
        assert!(out.calls.is_some(), "{name}");
        assert!(out.pruning.is_some(), "{name}");
        assert!(out.parameters.is_some(), "{name}");
        assert!(out.cuts.is_some(), "{name}");
        assert!(
            fragment.call_requests.is_some(),
            "{name}: present even when empty"
        );
        assert_eq!(out.result.is_some(), package.result().is_some(), "{name}");
        assert_eq!(fragment.id, original.id().get(), "{name}");
        assert_eq!(fragment.nodes.len(), original.nodes().len(), "{name}");
        assert_eq!(fragment.values.len(), original.values().len(), "{name}");
        for node in &fragment.nodes {
            match (
                node.expressions.as_ref(),
                original.unit(p::NodeId::new(node.id)),
            ) {
                (None, None) => {}
                (Some(unit), Some(source)) => {
                    assert_eq!(unit.definitions.len(), source.definitions().len(), "{name}");
                    assert_eq!(unit.roots.len(), source.roots().len(), "{name}");
                    assert_eq!(unit.ports.len(), source.ports().len(), "{name}");
                    assert_eq!(unit.requests.len(), source.requests().len(), "{name}");
                    assert_eq!(
                        unit.control.as_ref().unwrap().uses.len(),
                        source.control_flow().uses().len(),
                        "{name}"
                    );
                    assert_eq!(
                        unit.claims.as_ref().unwrap().entries.len(),
                        source.claims().len(),
                        "{name}"
                    );
                }
                _ => panic!("{name}: node unit presence differs from its exact author"),
            }
        }
        assert_eq!(
            fragment.call_requests.as_ref().unwrap().entries.len(),
            original.call_requests().entries().len(),
            "{name}"
        );
        assert_eq!(
            out.constants.len(),
            package.constants().entries().len(),
            "{name}"
        );
        assert_eq!(out.scans.len(), package.scans().len(), "{name}");
        assert_eq!(out.writes.len(), package.writes().len(), "{name}");
        assert_eq!(out.annotations.len(), package.annotations().len(), "{name}");
    }
}

#[test]
fn whole_sender_output_passes_generated_preflight_and_is_deterministic() {
    let model = FragmentDecodeResourceModel::try_new(&Control::default()).unwrap();
    for (name, package) in fixtures() {
        let first = encode_fragment_package(&package, &Control::default())
            .unwrap()
            .encode_to_vec();
        let second = encode_fragment_package(&package, &Control::default())
            .unwrap()
            .encode_to_vec();
        assert_eq!(first, second, "{name}: same package, same bytes");
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let decoded =
            prepare_package_wire_in(&first, &model, decode_limits(), &mut |_| Ok(()), &mut work)
                .and_then(|prepared| prepared.materialize_in(&mut |_| Ok(()), &mut work))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        work.finish().unwrap();
        assert_eq!(decoded.encode_to_vec(), first, "{name}");
    }
}

#[test]
fn whole_sender_preserves_original_control() {
    for (_name, package) in fixtures() {
        // Representative control: the caller's cause stays primary at the entry,
        // in the middle and at the final footer of the one Encode scope.
        let control = Control::default();
        encode_fragment_package(&package, &control).unwrap();
        let callbacks = control.trace.lock().unwrap().len();
        for at in [0, callbacks / 2, callbacks - 1] {
            let stop = Control {
                stop: Some((at, CompileControlError::Cancelled)),
                ..Default::default()
            };
            assert!(matches!(
                encode_fragment_package(&package, &stop),
                Err(PackageEncodeError::Control(CompileControlError::Cancelled))
            ));
            assert_eq!(stop.trace.lock().unwrap().len(), at + 1);
        }
    }
}

#[test]
fn zero_column_values_keep_each_original_row_in_the_package() {
    let control = Control::default();
    let id = p::FragmentId::new(1);
    let mut fragment = p::FragmentBuilder::new(id);
    let node = fragment.reserve_node_id().unwrap();
    let values_rows = (0..1_024).map(|_| Box::default()).collect();
    fragment
        .add_values(node, values_rows, Box::default())
        .unwrap();
    let fragment = fragment
        .finish_structure(
            node,
            p::FragmentSink::Result,
            p::PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            p::PlanLimits::FROZEN,
            &control,
            p::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan = p::PlanBuilder::new(p::PlanVersionId::try_new([7; 16]).unwrap());
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(p::ResultPort {
        scalar_schema: None,
        fragment: id,
        output: p::OutputPort {
            node,
            columns: Box::default(),
        },
        fields: Box::default(),
    })
    .unwrap();
    let plan = plan.finish_observed(&control).unwrap();
    let pruning = std::collections::BTreeMap::from([(
        id,
        p::FrozenFragmentPruning::try_new(id, Vec::new(), &control).unwrap(),
    )]);
    let packages = p::extract_fragment_packages_input_derived(
        &plan,
        &std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
        &pruning,
        p::PlanLimits::FROZEN,
        &control,
    )
    .unwrap();
    let encoded = encode_fragment_package(&packages[&id], &control)
        .unwrap()
        .encode_to_vec();
    let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
    let decoded = crate::physical_package_v2::decode_fragment_package(
        &encoded,
        &model,
        &crate::physical_package_v2::PackageDecodeLimits::FROZEN,
        &control,
    )
    .unwrap();
    let physical = &decoded.fragment().nodes()[&node];
    let p::NodeKind::Values { rows } = &physical.kind else {
        panic!("a Values node must round-trip as Values");
    };
    assert!(physical.output.columns.is_empty());
    assert_eq!(rows.len(), 1_024);
    assert!(rows.iter().all(|row| row.is_empty()));
}

#[test]
fn wide_filter_keeps_each_original_predicate_ordinal() {
    use arrow::{
        array::{Array, BooleanArray},
        datatypes::DataType,
    };
    use novarocks_constant_contract::ConstantValidation;
    use novarocks_expression_contract::{ExprKind, RootScope};
    use novarocks_type_contract::EvaluationDemand;
    use std::{collections::BTreeMap, sync::Arc};

    let control = Control::default();
    let id = p::FragmentId::new(1);
    let pool = p::ConstantPoolId::new(1);
    let boolean = p::ValueType::new(DataType::Boolean, false);
    let mut plan = p::PlanBuilder::new(p::PlanVersionId::try_new([7; 16]).unwrap());
    plan.insert_constant_pool(
        pool,
        p::ConstantPool::try_new(
            Arc::new(boolean.try_to_field("predicate").unwrap()),
            boolean.clone(),
            BooleanArray::from(vec![true]).to_data(),
            ConstantValidation::INPUT_DERIVED,
            CompilePhase::Validate,
            &control,
        )
        .unwrap(),
    )
    .unwrap();
    let mut fragment = p::FragmentBuilder::new(id);
    let source = fragment.reserve_node_id().unwrap();
    fragment
        .add_values(source, Box::from([Box::default()]), Box::default())
        .unwrap();
    let filter = fragment.reserve_node_id().unwrap();
    let unit = fragment.unit(filter).unwrap();
    let predicate = unit
        .add(
            None,
            boolean,
            ExprKind::Constant(p::ConstantReference { pool, ordinal: 0 }),
        )
        .unwrap();
    let predicates: Box<[_]> = (0..16_384)
        .map(|_| {
            unit.root(predicate, EvaluationDemand::TruthOnly, RootScope::Port(0))
                .unwrap()
        })
        .collect();
    fragment
        .add_filter(filter, source, predicates.clone())
        .unwrap();
    let ports = fragment.node_ports(filter).unwrap();
    let draft = fragment.take_unit_builder(filter).unwrap();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    fragment.install_unit(filter, Arc::new(unit)).unwrap();
    plan.add_fragment(
        fragment
            .finish_structure(
                filter,
                p::FragmentSink::Result,
                p::PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                p::PlanLimits::FROZEN,
                &control,
                p::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.set_result_port(p::ResultPort {
        scalar_schema: None,
        fragment: id,
        output: p::OutputPort {
            node: filter,
            columns: Box::default(),
        },
        fields: Box::default(),
    })
    .unwrap();
    let plan = plan.finish_observed(&control).unwrap();
    let pruning = BTreeMap::from([(
        id,
        p::FrozenFragmentPruning::try_new(id, Vec::new(), &control).unwrap(),
    )]);
    let packages = p::extract_fragment_packages_input_derived(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        p::PlanLimits::FROZEN,
        &control,
    )
    .unwrap();
    let encoded = encode_fragment_package(&packages[&id], &control)
        .unwrap()
        .encode_to_vec();
    let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
    let decoded = crate::physical_package_v2::decode_fragment_package(
        &encoded,
        &model,
        &crate::physical_package_v2::PackageDecodeLimits::FROZEN,
        &control,
    )
    .unwrap();
    let node = &decoded.fragment().nodes()[&filter];
    let p::NodeKind::Filter {
        predicates: received,
    } = &node.kind
    else {
        panic!("a Filter must round-trip as Filter");
    };
    assert_eq!(received, &predicates);
    assert_eq!(
        node.expressions.as_ref().unwrap().roots().len(),
        predicates.len()
    );
}

#[test]
fn wide_project_keeps_each_original_output_occurrence() {
    use novarocks_expression_contract::{ExprKind, RootScope};
    use novarocks_type_contract::EvaluationDemand;
    use std::{collections::BTreeMap, sync::Arc};

    let control = Control::default();
    let id = p::FragmentId::new(1);
    let mut fragment = p::FragmentBuilder::new(id);
    let source = fragment.reserve_node_id().unwrap();
    let ty = p::ValueType::new(arrow::datatypes::DataType::Boolean, false);
    let value = fragment
        .add_value(
            ty.clone(),
            p::ValueOrigin::NodeOutput {
                node: source,
                output_ordinal: 0,
            },
        )
        .unwrap();
    fragment
        .add_values(source, Box::default(), Box::from([value]))
        .unwrap();

    let mut expected = Vec::new();
    let mut parent = source;
    for width in [16_384, 1] {
        let project = fragment.reserve_node_id().unwrap();
        let unit = fragment.unit(project).unwrap();
        let input = unit.add(None, ty.clone(), ExprKind::input(value)).unwrap();
        let expressions: Box<[_]> = (0..width)
            .map(|_| {
                let root = unit
                    .root(input, EvaluationDemand::Value, RootScope::Port(0))
                    .unwrap();
                (root, value)
            })
            .collect();
        fragment
            .add_project(
                project,
                parent,
                expressions.clone(),
                vec![value; width].into_boxed_slice(),
            )
            .unwrap();
        let ports = fragment.node_ports(project).unwrap();
        let draft = fragment.take_unit_builder(project).unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let unit = draft
            .seal(ports, &mut work)
            .unwrap()
            .finish(BTreeMap::new(), &mut work)
            .unwrap();
        work.finish().unwrap();
        fragment.install_unit(project, Arc::new(unit)).unwrap();
        expected.push((project, expressions));
        parent = project;
    }

    let mut plan = p::PlanBuilder::new(p::PlanVersionId::try_new([7; 16]).unwrap());
    plan.add_fragment(
        fragment
            .finish_structure(
                parent,
                p::FragmentSink::Result,
                p::PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                p::PlanLimits::FROZEN,
                &control,
                p::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.set_result_port(p::ResultPort {
        scalar_schema: None,
        fragment: id,
        output: p::OutputPort {
            node: parent,
            columns: Box::from([value]),
        },
        fields: Box::from([p::ResultField {
            domain: p::ResultValueDomain::Plain,
            name: "value".into(),
            alias: None,
            value,
            ty,
        }]),
    })
    .unwrap();
    let plan = plan.finish_observed(&control).unwrap();
    let pruning = BTreeMap::from([(
        id,
        p::FrozenFragmentPruning::try_new(id, Vec::new(), &control).unwrap(),
    )]);
    let packages = p::extract_fragment_packages_input_derived(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        p::PlanLimits::FROZEN,
        &control,
    )
    .unwrap();
    let encoded = encode_fragment_package(&packages[&id], &control)
        .unwrap()
        .encode_to_vec();
    let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
    let decoded = crate::physical_package_v2::decode_fragment_package(
        &encoded,
        &model,
        &crate::physical_package_v2::PackageDecodeLimits::FROZEN,
        &control,
    )
    .unwrap();
    for (project, expected) in expected {
        let node = &decoded.fragment().nodes()[&project];
        let p::NodeKind::Project { expressions } = &node.kind else {
            panic!("expected an identity Project");
        };
        assert_eq!(expressions, &expected);
        assert_eq!(
            node.expressions.as_ref().unwrap().roots().len(),
            expected.len()
        );
        assert!(node.output.columns.iter().all(|&column| column == value));
    }
}

#[test]
fn whole_package_preserves_declared_keyed_assertion_violation() {
    use crate::physical_package_v2::{decode_fragment_package, test_support};
    use novarocks_failure_contract::sql_reason;
    let control = Control::default();
    let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
    for reason in [
        sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES,
        sql_reason::UPDATE_TARGET_ROW_MULTIPLE_MATCHES,
    ] {
        let mut wire = encode_fragment_package(&cv_package(), &control).unwrap();
        let fragment = wire.fragment.as_mut().unwrap();
        let source = fragment.root_node_id.unwrap();
        let mut assertion = fragment
            .nodes
            .iter()
            .find(|node| node.id == source)
            .unwrap()
            .clone();
        let id = u32::MAX - 1;
        assertion.id = id;
        assertion.expressions = None;
        assertion.input_node_ids = vec![source];
        assertion.required_inputs = vec![assertion.output_properties.clone().unwrap()];
        assertion.output.as_mut().unwrap().node_id = Some(id);
        assertion.kind = Some(wire::physical_node::Kind::AssertOneRow(
            wire::RowCountAssertionNode {
                kind: Some(wire::row_count_assertion_node::Kind::PerKeyAtMostOne(
                    wire::PerKeyRowCountAssertion {
                        key_value_ids: assertion.output.as_ref().unwrap().value_ids.clone(),
                        labels: vec!["file".into(), "position".into()],
                        message: "declared target uniqueness".into(),
                        applicability: Some(wire::AssertionApplicability {
                            kind: Some(wire::assertion_applicability::Kind::AllRows(
                                novarocks_proto_models::physical_control_v2::Empty {},
                            )),
                        }),
                        declared_sql_violation: Some(u32::from(reason.code())),
                    },
                )),
            },
        ));
        fragment.nodes.push(assertion);
        fragment.root_node_id = Some(id);
        wire.result
            .as_mut()
            .unwrap()
            .output
            .as_mut()
            .unwrap()
            .node_id = Some(id);
        let decoded = decode_fragment_package(
            &wire.encode_to_vec(),
            &model,
            &test_support::decode_limits(),
            &control,
        )
        .unwrap();
        let node = &decoded.fragment().nodes()[&p::NodeId::new(id)];
        assert!(
            matches!(&node.kind, p::NodeKind::AssertOneRow(p::RowCountAssertionSpec::PerKeyAtMostOne { declared_violation: Some(actual), .. }) if *actual == reason)
        );
        let encoded = encode_fragment_package(&decoded, &control).unwrap();
        let roundtrip = decode_fragment_package(
            &encoded.encode_to_vec(),
            &model,
            &test_support::decode_limits(),
            &control,
        )
        .unwrap();
        assert_eq!(roundtrip.fragment().nodes()[&p::NodeId::new(id)], *node);
    }
}
