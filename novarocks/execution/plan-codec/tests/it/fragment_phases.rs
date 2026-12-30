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

use super::fixtures::{Control, i64_constant, package_with_input};
use novarocks_expression_types::RootScope;
use novarocks_physical_plan as p;
use novarocks_plan_codec::{
    physical_package_v2::*, resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::EvaluationDemand;
use prost::Message;

fn topn_package(phase: p::TopNPhase, with_ties: bool) -> p::FragmentPackage {
    package_with_input(i64_constant(), |builder, values, topn, definition, _| {
        let key = builder
            .unit(topn)
            .unwrap()
            .root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let order = Box::new([p::SortExpr {
            expr: key,
            direction: p::SortDirection::Descending,
            null_ordering: p::NullOrdering::Last,
        }]);
        if with_ties {
            builder.add_top_n_with_ties(topn, values, order, 3, 0, phase)
        } else {
            builder.add_top_n(topn, values, order, 3, 0, phase)
        }
        .unwrap();
    })
}

#[test]
fn topn_stages_round_trip_and_require_an_explicit_phase() {
    use novarocks_proto::physical_package_v2::physical_node::Kind;
    let model = FragmentDecodeResourceModel::try_new(&Control).unwrap();
    let mut kinds = Vec::new();
    for (phase, with_ties) in [
        (p::TopNPhase::Single, false),
        (p::TopNPhase::Partial, false),
        (p::TopNPhase::Final, false),
        (p::TopNPhase::Partial, true),
        (p::TopNPhase::Final, true),
    ] {
        let package = topn_package(phase, with_ties);
        let mut encoded = encode_fragment_package(&package, &Control).unwrap();
        let decode = |bytes: &[u8]| {
            decode_fragment_package(bytes, &model, &PackageDecodeLimits::FROZEN, &Control)
        };
        let decoded = decode(&encoded.encode_to_vec()).unwrap();
        assert_eq!(decoded.fragment().nodes(), package.fragment().nodes());
        assert_eq!(
            encode_fragment_package(&decoded, &Control).unwrap(),
            encoded
        );
        let node = encoded
            .fragment
            .as_mut()
            .unwrap()
            .nodes
            .iter_mut()
            .find_map(|node| match node.kind.as_mut()? {
                Kind::TopN(node) => Some(node),
                _ => None,
            })
            .unwrap();
        kinds.push(node.reduction.clone().unwrap());
        node.phase = None;
        assert!(decode(&encoded.encode_to_vec()).is_err());
    }
    assert_eq!(kinds[1], kinds[2]);
    assert_eq!(kinds[3], kinds[4]);
    assert_ne!(kinds[1], kinds[3]);
}

#[test]
fn limit_phases_roundtrip_actual_packages_and_prove_the_local_cut() {
    use novarocks_plan_codec::physical_package_v2::testkit::{decode_limits, roundtrip::*};
    use novarocks_proto::physical_package_v2 as wire;
    use p::{
        DeliveryRequirement, Distribution, Edge, EdgeDestination, EdgeId, EdgeKind,
        EdgePartitioning, EdgeSource, FragmentBuilder, FragmentId, FragmentOutputPort,
        FragmentSink, LimitPhase, LimitSequenceId, NodeKind, OutputRole, PipelineDopDomain,
        PlanBuilder, PlanVersionId, RowMultiplicity, StagePlacementPolicy,
    };
    let [producer, consumer] = [FragmentId::new(1), FragmentId::new(2)];
    let gather = EdgeId::new(1);
    let sequence = LimitSequenceId::new(0);
    let dop = PipelineDopDomain {
        min: 1,
        max: 4,
        requires_power_of_two: false,
    };
    let mut source = FragmentBuilder::new(producer);
    let values = source.reserve_node_id().unwrap();
    source
        .add_values(
            values,
            Box::from([Box::<[novarocks_expression_types::RootOrdinal]>::default()]),
            Box::default(),
        )
        .unwrap();
    let single = source.reserve_node_id().unwrap();
    source
        .add_limit(single, values, Some(30), 0, LimitPhase::Single)
        .unwrap();
    let partial = source.reserve_node_id().unwrap();
    source
        .add_limit(
            partial,
            single,
            Some(15),
            0,
            LimitPhase::Partial { sequence },
        )
        .unwrap();

    let mut receiver = FragmentBuilder::new(consumer);
    let exchange = receiver.reserve_node_id().unwrap();
    receiver
        .add_exchange_source(
            exchange,
            gather,
            Box::default(),
            Box::default(),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let final_node = receiver.reserve_node_id().unwrap();
    receiver
        .add_limit(
            final_node,
            exchange,
            Some(10),
            5,
            LimitPhase::Final { sequence },
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([18; 16]).unwrap());
    plan.add_fragment(
        source
            .finish_definition(
                partial,
                FragmentSink::Stream { edge: gather },
                dop,
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.add_fragment(
        receiver
            .finish_definition(
                final_node,
                FragmentSink::Noop,
                dop,
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.add_edge(Edge {
        merge_keys: None,
        id: gather,
        role: OutputRole::Relational,
        kind: EdgeKind::Stream,
        delivery: DeliveryRequirement::DemandDriven,
        source: EdgeSource {
            fragment: producer,
            port: FragmentOutputPort::Root,
            projection: Box::default(),
        },
        destination: EdgeDestination {
            fragment: consumer,
            node: exchange,
            receive_mapping: Box::default(),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            destination: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    let packages = plan_packages(&plan.finish().unwrap());
    for (fragment, nodes) in [
        (
            producer,
            vec![
                (single, LimitPhase::Single, 30, 0),
                (partial, LimitPhase::Partial { sequence }, 15, 0),
            ],
        ),
        (
            consumer,
            vec![(final_node, LimitPhase::Final { sequence }, 10, 5)],
        ),
    ] {
        let package = &packages[&fragment];
        let bytes = encode(package).unwrap();
        let decoded =
            decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default())
                .unwrap();
        for (node, phase, limit, offset) in nodes {
            assert_eq!(
                decoded.fragment().nodes()[&node].kind,
                NodeKind::Limit {
                    phase,
                    limit: Some(limit),
                    offset
                }
            );
        }
        assert_eq!(encode(&decoded).unwrap(), bytes);

        let withheld = mutated(package, |dto| {
            let cuts = dto.cuts.as_mut().unwrap();
            let must_drain = wire::DeliveryRequirement::MustDrain as i32;
            if fragment == producer {
                cuts.outbound[0].delivery = must_drain;
            } else {
                cuts.inbound[0].delivery = must_drain;
            }
        });
        assert!(
            refused(&withheld)
                .to_string()
                .contains("demand-driven ordinary gather")
        );
        for phase in [None, Some(wire::LimitPhase { kind: None })] {
            let without_phase = mutated(package, |dto| {
                let root = dto
                    .fragment
                    .as_mut()
                    .unwrap()
                    .nodes
                    .iter_mut()
                    .find(|node| {
                        node.id
                            == if fragment == producer {
                                partial.get()
                            } else {
                                final_node.get()
                            }
                    })
                    .unwrap();
                let Some(wire::physical_node::Kind::Limit(limit)) = &mut root.kind else {
                    panic!("limit fixture")
                };
                limit.phase = phase;
            });
            assert!(refused(&without_phase).to_string().contains("limit phase"));
        }
    }
}

#[test]
fn ordered_final_and_both_key_domains_survive_independent_packages() {
    use novarocks_plan_codec::physical_package_v2::testkit::{decode_limits, roundtrip::*};
    use novarocks_proto::physical_package_v2 as wire;
    let max = i64::MAX as u64;
    let plan = p::testkit::ordering::merging_plan(Some(0), Some((max, max)), |_| {}).unwrap();
    for package in plan_packages(&plan).values() {
        let bytes = encode(package).unwrap();
        let decoded =
            decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default())
                .unwrap();
        assert_eq!(encode(&decoded).unwrap(), bytes);
        let sender = !package.cuts().outbound.is_empty();
        if sender {
            assert!(decoded.fragment().nodes().values().any(
                |node| matches!(node.kind,p::NodeKind::TopN{limit,offset:0,..} if limit==u64::MAX-1)
            ));
        } else {
            assert!(
                matches!(decoded.fragment().nodes()[&decoded.fragment().root()].kind,p::NodeKind::Limit{phase:p::LimitPhase::OrderedFinal,limit:Some(k),offset:m} if (k,m)==(max,max))
            );
        }
        for mutation in 0..4 {
            let broken = mutated(package, |dto| {
                let cuts = dto.cuts.as_mut().unwrap();
                let keys = if sender {
                    &mut cuts.outbound[0].merge_keys
                } else {
                    &mut cuts.inbound[0].merge_keys
                };
                match mutation {
                    0 => keys.clear(),
                    1 => keys[0].null_ordering = wire::NullOrdering::First as i32,
                    2 => keys.swap(0, 1),
                    _ => {
                        keys.pop();
                    }
                }
            });
            refused(&broken);
        }
    }
}
