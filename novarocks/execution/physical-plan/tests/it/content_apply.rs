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

use novarocks_physical_plan::testkit::{
    aggregate::add_connector_scan,
    content_apply::{Shape, build, runtime_filter_content_apply_fixture, validate_content_filter},
    plan::{dop, hash_properties, singleton},
    runtime_filter::local_runtime_filter_cuts,
    unit_fixture::DefinitionFixture,
};
use novarocks_physical_plan::*;

#[test]
fn content_apply_rejects_inexact_content_position_routes_and_summary_authors() {
    for shape in [
        Shape::DifferentContentDomain,
        Shape::EmptyRoute,
        Shape::ForeignRouteOrdinal,
        Shape::MissingTargetPosition,
        Shape::MissingSummaryField,
        Shape::RelationalSummaryOutput,
        Shape::WrongAuthor,
    ] {
        assert!(build(shape).is_err());
    }
}

fn stream_partitioning(source: Distribution, destination: Distribution) -> EdgePartitioning {
    EdgePartitioning {
        source,
        destination,
        source_multiplicity: RowMultiplicity::SingleCopy,
        destination_multiplicity: RowMultiplicity::SingleCopy,
        routing_only: Box::default(),
    }
}

fn input_cut(fragment: &Fragment, node: NodeId, peer: FragmentId) -> InboundFragmentCut {
    let NodeKind::ExchangeSource { edge, imports } = &fragment.nodes()[&node].kind else {
        unreachable!()
    };
    InboundFragmentCut {
        merge_keys: Box::default(),
        edge: *edge,
        kind: EdgeKind::Stream,
        source_fragment: peer,
        destination_node: node,
        imports: imports
            .iter()
            .map(|&(source, destination)| CutImport {
                source: CutValue {
                    value: source,
                    ty: fragment.values()[&destination].ty.clone(),
                },
                destination,
            })
            .collect(),
        partitioning: stream_partitioning(
            hash_properties(imports[0].0).distribution,
            hash_properties(imports[0].1).distribution,
        ),
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::Relational,
        delivery: DeliveryRequirement::DemandDriven,
        order: ExchangeInputOrder::Unordered,
    }
}

// Retain the original inputs, content columns and verification summary. A
// verification-only root needs no writer configuration to test its input cut.
fn verification_root(fragment: &Fragment, filter: &RuntimeFilter) -> Fragment {
    let mut apply = fragment.nodes()[&filter.producer.endpoint.node].clone();
    let NodeKind::ContentApply(spec) = &mut apply.kind else {
        unreachable!()
    };
    spec.verify_only = true;
    let mut builder = FragmentBuilder::new(fragment.id());
    for node in apply.inputs.iter().copied().chain([apply.id]) {
        let node = &fragment.nodes()[&node];
        for value in &node.output.columns {
            builder
                .insert_value(fragment.values()[value].clone())
                .unwrap();
        }
        if node.id != apply.id {
            builder.insert_node_unchecked(node.clone()).unwrap();
        }
    }
    let root = apply.id;
    builder.insert_node_unchecked(apply).unwrap();
    builder.set_summaries(
        fragment
            .summaries()
            .iter()
            .copied()
            .filter(|summary| summary.kind() == SummaryKind::DeleteVerification)
            .collect(),
    );
    builder.attach_runtime_filter(filter.id).unwrap();
    builder
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
}

fn verification_cut(fragment: &Fragment) -> OutboundFragmentCut {
    let summary = fragment.summaries()[0];
    let projection: Box<[_]> = summary
        .columns
        .values()
        .iter()
        .map(|&value| CutValue {
            value,
            ty: fragment.values()[&value].ty.clone(),
        })
        .collect();
    OutboundFragmentCut {
        merge_keys: Box::default(),
        order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
        edge: summary.edge,
        kind: EdgeKind::Stream,
        destination_fragment: FragmentId::new(4),
        destination_node: NodeId::new(0),
        destination_imports: projection
            .iter()
            .map(|source| CutImport {
                source: source.clone(),
                destination: source.value,
            })
            .collect(),
        projection,
        partitioning: stream_partitioning(Distribution::Singleton, Distribution::Singleton),
        source_port: FragmentOutputPort::Summary(summary.kind()),
        payload: ExchangePayloadContract::Summary(SummaryCut {
            source: summary.columns,
            destination: summary.columns,
        }),
        delivery: DeliveryRequirement::MustDrain,
    }
}

#[test]
fn content_demand_checks_the_same_ordinal_on_both_sides_of_the_target_stream() {
    let (original, mut filter) = runtime_filter_content_apply_fixture();
    let apply = verification_root(&original, &filter);
    let [weighted, target] = apply.nodes()[&apply.root()].inputs.as_ref() else {
        unreachable!()
    };
    let weighted = input_cut(&apply, *weighted, FragmentId::new(2));
    let target = input_cut(&apply, *target, FragmentId::new(3));
    let mut builder = FragmentBuilder::new(target.source_fragment);
    let types: Vec<_> = target
        .imports
        .iter()
        .map(|import| import.source.ty.clone())
        .collect();
    let (root, values) = add_connector_scan(&mut builder, &types, singleton());
    builder.attach_runtime_filter(filter.id).unwrap();
    let scan = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Stream { edge: target.edge },
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    filter.consumers[0].endpoint = RuntimeFilterEndpoint {
        fragment: scan.id(),
        node: root,
        values: Box::from([values[0]]),
    };
    let edge = |input: &InboundFragmentCut| Edge {
        merge_keys: None,
        id: input.edge,
        role: OutputRole::Relational,
        delivery: input.delivery,
        kind: input.kind,
        source: EdgeSource {
            fragment: input.source_fragment,
            port: input.source_port,
            projection: input
                .imports
                .iter()
                .map(|import| import.source.value)
                .collect(),
        },
        destination: EdgeDestination {
            fragment: apply.id(),
            node: input.destination_node,
            receive_mapping: input
                .imports
                .iter()
                .map(|import| (import.source.value, import.destination))
                .collect(),
        },
        partitioning: input.partitioning.clone(),
    };
    let edges = [edge(&weighted), edge(&target)];
    let check = |filter: &RuntimeFilter, edges: &[Edge]| {
        validate_content_filter(&apply, &scan, edges, filter)
    };
    let diagnostics = check(&filter, &edges);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut scan_cuts = local_runtime_filter_cuts(&scan, &filter);
    scan_cuts.outbound = Box::from([OutboundFragmentCut {
        merge_keys: Box::default(),
        order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
        edge: target.edge,
        kind: target.kind,
        destination_fragment: apply.id(),
        destination_node: target.destination_node,
        projection: target
            .imports
            .iter()
            .map(|import| import.source.clone())
            .collect(),
        destination_imports: target.imports.clone(),
        partitioning: target.partitioning.clone(),
        source_port: target.source_port,
        payload: target.payload.clone(),
        delivery: target.delivery,
    }]);
    let mut apply_cuts = local_runtime_filter_cuts(&apply, &filter);
    apply_cuts.inbound = Box::from([weighted, target]);
    apply_cuts.outbound = Box::from([verification_cut(&apply)]);

    validate_fragment(&scan, &scan_cuts).unwrap();
    validate_fragment(&apply, &apply_cuts).unwrap();

    // Position is also Int64, but cannot stand in for the content key.
    let assert_mismatch = |filter: &RuntimeFilter, edges: &[Edge]| {
        let errors = check(filter, edges);
        assert!(
            errors
                .iter()
                .any(|error| error.message().contains("matching target input ordinal")),
            "{errors:?}"
        );
    };
    let mut wrong = filter.clone();
    wrong.consumers[0].endpoint.values[0] = values[2];
    assert_mismatch(&wrong, &edges);
    let mut wrong = filter.clone();
    wrong.producer.target = RuntimeFilterProducerTarget::ContentDemand { content_ordinal: 2 };
    assert_mismatch(&wrong, &edges);
    let mut wrong = edges.clone();
    wrong[1].source.projection[0] = values[2];
    assert_mismatch(&filter, &wrong);
    let mut wrong = edges;
    wrong[1].destination.receive_mapping[0].0 = values[2];
    assert_mismatch(&filter, &wrong);
}
