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

//! Validate the original producer union and delivery semantics.
use super::testing::fixture;
use super::*;
#[test]
fn position_shard_roster_follows_the_whole_inbound_sender_union() {
    use novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;

    let fixture = fixture();
    let original = fixture.topology.edges.values().next().unwrap();
    let [first, second] = original.producers.as_ref() else {
        panic!("expected exactly two fixture sources");
    };
    let node = original.destination_node_id;
    let edge = |id, producer| {
        SharedEdge::new(
            id,
            node,
            original.partitioning,
            MustDrain,
            original.sender_count,
            vec![producer],
            original.destinations.to_vec(),
        )
        .unwrap()
    };
    let mut left = edge(original.edge_id, *second);
    let mut right = edge(ExchangeEdgeId::new(2).unwrap(), *first);
    let ids = [left.edge_id, right.edge_id];
    let view = TaskTopologyView::new(Vec::new(), BTreeMap::from([(node, ids.to_vec())]));

    left.bind_position_shard_source_dops(|task| {
        assert_eq!(task, fixture.producers[1]);
        Ok(NonZeroU32::new(4).unwrap())
    })
    .unwrap();
    let failure =
        AttemptTopology::try_new(vec![left.clone(), right.clone()], &[&view]).unwrap_err();
    assert!(failure.to_string().contains("full sender set"));

    right
        .bind_position_shard_source_dops(|task| {
            assert_eq!(task, fixture.producers[0]);
            Ok(NonZeroU32::new(1).unwrap())
        })
        .unwrap();
    let topology = AttemptTopology::try_new(vec![left, right], &[&view]).unwrap();
    let inbound = topology.inbound(node, &ids).unwrap();
    assert_eq!(inbound.sources()[0].sender_ordinal(), 1);
    assert_eq!(inbound.sources()[1].sender_ordinal(), 0);
    assert_eq!(
        inbound
            .position_shard_source_dops()
            .unwrap()
            .iter()
            .map(|dop| dop.get())
            .collect::<Vec<_>>(),
        [1, 4],
    );
}

#[test]
fn inbound_preserves_must_drain_and_rejects_mixed_delivery() {
    let fixture = fixture();
    let mut edge = fixture.topology.edges.values().next().unwrap().clone();
    edge.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;
    let first_id = edge.edge_id;
    let node = edge.destination_node_id;
    let mut topology = AttemptTopology::try_new(vec![edge.clone()], &[]).unwrap();
    let input = topology.inbound(node, &[first_id]).unwrap();
    assert_eq!(
        input.delivery(),
        novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
    );
    edge.edge_id = ExchangeEdgeId::new(2).unwrap();
    edge.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven;
    let second_id = edge.edge_id;
    topology.edges.insert(second_id, edge);
    let error = topology.inbound(node, &[first_id, second_id]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("conflicting delivery requirements")
    );
    assert!(topology.inbound(node, &[]).is_err());
}
