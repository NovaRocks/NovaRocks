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

//! Check router partition authority directly and mutate private writer and plan parts after construction.

use crate::testkit::plan::{ty, unconstrained};
use crate::testkit::router_writer::{RouterWriterShape, finish_router_writer_plan};
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::ConnectorWriteFieldToken;

#[test]
fn router_affinity_is_transport_only_and_does_not_satisfy_by_key() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let plan =
        finish_router_writer_plan(RouterWriterShape::PartitionAffinity, &mut fixture_constants)
            .unwrap();
    let source = plan.fragments().get(&FragmentId::new(721)).unwrap();
    let cuts = crate::fragment_cuts(&plan, source.id()).unwrap();
    let cut = cuts
        .outbound
        .iter()
        .find(|cut| !cut.partitioning.routing_only.is_empty())
        .unwrap();
    let [(key, imported)] = cut.partitioning.routing_only.as_ref() else {
        panic!("one affinity key expected")
    };
    assert!(cut.projection.iter().all(|value| value.value != *key));
    assert!(
        cut.destination_imports
            .iter()
            .all(|mapping| mapping.destination != *imported)
    );
    let FragmentSink::Router { routes, .. } = source.sink() else {
        panic!("expected router")
    };
    let mut route = routes[0].clone();
    route.requirements.colocation = crate::WriteColocation::ByKey(Box::new([*key]));
    let mut errors = crate::validation::ValidationContext::new();
    crate::validation::validate_router_partitioning(&route, &cut.partitioning, "test", &mut errors);
    assert!(!errors.is_empty());
}

#[test]
fn stream_affinity_rejects_layout_key_leakage_and_nested_layout() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let plan =
        finish_router_writer_plan(RouterWriterShape::PartitionAffinity, &mut fixture_constants)
            .unwrap();
    let writer = plan.fragments().get(&FragmentId::new(722)).unwrap();
    let mut cuts = crate::fragment_cuts(&plan, writer.id()).unwrap();
    let cut = &mut cuts.inbound[0];
    cut.kind = EdgeKind::Stream;
    cut.payload = crate::ExchangePayloadContract::Relational;
    validate_fragment(writer, &cuts).unwrap();

    // The ordinary Stream receiver keeps the same exact writer inputs.
    let cut = &mut cuts.inbound[0];
    let (source, destination) = cut.partitioning.routing_only[0];
    let mut imports = cut.imports.to_vec();
    imports.push(crate::CutImport {
        source: crate::CutValue {
            value: source,
            ty: ty(DataType::Int64, false),
        },
        destination,
    });
    cut.imports = imports.into_boxed_slice();
    assert!(validate_fragment(writer, &cuts).is_err());

    let source = plan.fragments().get(&FragmentId::new(721)).unwrap();
    let old_root = source.root();
    let old_columns = source.nodes()[&old_root].output.columns.clone();
    let mut parts = source.clone().into_parts();
    let wrapper = NodeId::new(128);
    parts.nodes.insert(
        wrapper,
        PhysicalNode {
            expressions: None,
            id: wrapper,
            inputs: Box::new([old_root]),
            required_inputs: Box::new([unconstrained()]),
            output: OutputPort {
                node: wrapper,
                columns: old_columns,
            },
            output_properties: unconstrained(),
            kind: NodeKind::Limit {
                limit: Some(3),
                offset: 0,
                phase: crate::LimitPhase::Single,
            },
        },
    );
    parts.root = wrapper;
    let nested = Fragment::from(parts);
    let cuts = crate::fragment_cuts(&plan, source.id()).unwrap();
    let errors = validate_fragment(&nested, &cuts).unwrap_err();
    assert!(
        errors
            .errors()
            .iter()
            .any(|error| error.message().contains("sending fragment root"))
    );
}

#[test]
fn writer_projected_values_have_one_exact_private_owner_and_type() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let original = &plan.fragments()[&FragmentId::new(722)];
    let writer = original.root();
    for corruption in 0..5 {
        let mut nodes = original.nodes().clone();
        let mut values = original.values().clone();
        let node = nodes.get_mut(&writer).unwrap();
        let NodeKind::TableWriter { target } = &mut node.kind else {
            unreachable!()
        };
        let field = target.target_fields[0].clone();
        assert_ne!(field.input, field.projected);
        assert_eq!(values[&field.projected].ty, field.ty);
        let expected = match corruption {
            0 => {
                target.target_fields[0].projected = field.input;
                "projected value differs from its exact owner or output type"
            }
            1 => {
                values.get_mut(&field.projected).unwrap().origin = ValueOrigin::WriterDerived {
                    writer_node: node.inputs[0],
                    kind: WriterDerivedKind::ProjectedInput,
                };
                "projected value must belong to an exact table writer"
            }
            2 => {
                values.get_mut(&field.projected).unwrap().ty = ty(DataType::Utf8, false);
                "projected value differs from its exact owner or output type"
            }
            3 => {
                let mut duplicate = field.clone();
                duplicate.token = ConnectorWriteFieldToken::from_bytes([77; 32]);
                target.target_fields = vec![field.clone(), duplicate].into();
                "table writer fields repeat a projected value"
            }
            4 => {
                node.output.columns = vec![field.projected].into();
                "writer projected value cannot be a relational node output"
            }
            _ => unreachable!(),
        };
        let fragment = Fragment::from(crate::plan::FragmentParts {
            id: original.id(),
            root: writer,
            values,
            nodes,

            sink: original.sink().clone(),
            summaries: original.summaries().into(),
            dop_domain: original.dop_domain(),
            stage_placement: original.stage_placement().clone(),
            input_completion: crate::FragmentInputCompletion::MayShortCircuit,
            runtime_filters: original.runtime_filters().into(),
            call_requests: original.call_requests().clone(),
            calls: original.calls().clone(),
        });
        let error = crate::validation::validate_fragment_definition(&fragment)
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "corruption={corruption}: {error}");
    }
}

#[test]
fn writer_projected_values_cannot_be_transported_by_an_edge() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let writer_fragment = FragmentId::new(722);
    let fragment = &plan.fragments()[&writer_fragment];
    let NodeKind::TableWriter { target } = &fragment.nodes()[&fragment.root()].kind else {
        unreachable!()
    };
    let projected = target.target_fields[0].projected;
    let mut edges = plan.edges().clone();
    let edge = edges
        .values_mut()
        .find(|edge| edge.source.fragment == writer_fragment)
        .unwrap();
    edge.source.projection[0] = projected;
    edge.destination.receive_mapping[0].0 = projected;
    let invalid = PhysicalPlan::from(crate::plan::PhysicalPlanParts {
        constants: plan.constants().clone(),
        parameters: plan.parameters().clone(),

        version: plan.version(),
        fragments: plan.fragments().clone(),
        edges,
        runtime_filters: plan.runtime_filters().clone(),
        result_port: plan.result_port().cloned(),
        annotations: plan.annotations().into(),
        write_layouts: Default::default(),
    });
    let error = crate::validate_plan(&invalid).unwrap_err().to_string();
    assert!(
        error.contains("writer projected value cannot cross a fragment edge"),
        "{error}"
    );
}
