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

//! Compare prices with the actual encoded descriptor, without a role or plan.
use novarocks_coordination::{
    creation::{
        testing::{Fixture, execution, fixture, fixture_with_producers},
        *,
    },
    graph::{FrozenFragment, StaticSinkTarget},
};
use novarocks_execution_types::{FrozenBytes, NodeExecutionRef};
use novarocks_proto::novarocks as proto;
use prost::Message;
use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroUsize},
    sync::Arc,
};

static SERVICES: CreationServices = CreationServices {
    codec: super::CREATION_CODEC,
    priced: || {},
    retain: FrozenBytes::freeze_encoded,
};

#[derive(Debug)]
struct Fragment(FrozenBytes);
impl FrozenFragment for Fragment {
    fn fragment_id(&self) -> u32 {
        1
    }
    fn sink_targets(&self) -> &[StaticSinkTarget] {
        &[]
    }
    fn content(&self) -> &FrozenBytes {
        &self.0
    }
}
fn producer_artifact() -> Arc<dyn FrozenFragment> {
    Arc::new(Fragment(FrozenBytes::freeze_encoded(vec![42; 128])))
}
fn seed(fixture: &Fixture, producer: usize) -> TaskCreationSeed {
    fixture.seed(producer, producer_artifact(), &SERVICES)
}

#[test]
fn position_shard_creation_freezes_the_exact_priced_inbound_roster() {
    let fixture = fixture();
    let seed = |shards| {
        let mut edge = fixture.edge().clone();
        edge.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;
        let receiver = &edge.destinations[0];
        let identity = receiver.task;
        if shards {
            edge.bind_position_shard_source_dops(|task| {
                let width = if task == fixture.producers[0] { 1 } else { 300 };
                Ok(NonZeroU32::new(width).unwrap())
            })
            .unwrap();
        }
        let view = TaskTopologyView::new(
            Vec::new(),
            BTreeMap::from([(edge.destination_node_id, vec![edge.edge_id()])]),
        );
        TaskCreationSeed::new(
            Arc::new(AttemptTopology::try_new(vec![edge], &[&view]).unwrap()),
            view,
            producer_artifact(),
            TaskCreationFacts {
                identity,
                node_execution: NodeExecutionRef::new(
                    execution(),
                    fixture.coordinator,
                    fixture.backend,
                ),
                pipeline_dop: NonZeroUsize::new(1).unwrap(),
                split_plan_nodes: Vec::new(),
            },
            &SERVICES,
        )
    };
    let ordinary = seed(false).size_without_projection().unwrap();
    let shards = seed(true);
    let priced = shards.size_without_projection().unwrap();
    let roster = proto::TaskPositionShardSourceDops {
        sender_dops: vec![1, 300],
    };
    let roster_wire =
        novarocks_rpc_codec::creation::size::message(4, roster.encoded_len()).unwrap();
    let deployment_delta = priced - ordinary;
    assert!(deployment_delta >= roster_wire);
    let parts = shards.freeze(priced).unwrap();
    assert_eq!(parts.deployment().len(), priced);
    let deployment = proto::TaskDescriptor::decode(parts.deployment().bytes().clone()).unwrap();
    let topology = deployment.topology.unwrap();
    assert_eq!(
        topology.inbound[0].position_shard_source_dops.as_ref(),
        Some(&roster)
    );
}

#[test]
fn producer_roster_width_does_not_add_lookup_work_to_quote_or_freeze() {
    for producers in [4_097, 8_194] {
        let fixture = fixture_with_producers(producers);
        let original = seed(&fixture, (producers - 1) as usize);
        // Observe the actual index at both lifecycle sites, using the
        // last producer and a fixed destination count in both runs.
        let before = producer_lookups_for_test();
        let lengths = original.size_without_projection().unwrap();
        let after_quote = producer_lookups_for_test();
        let parts = original.freeze(lengths).unwrap();
        let after_freeze = producer_lookups_for_test();
        assert_eq!(after_quote - before, 1);
        assert_eq!(after_freeze - after_quote, 1);

        let deployment = proto::TaskDescriptor::decode(parts.deployment().bytes().clone()).unwrap();
        let edge = &deployment.topology.unwrap().outbound[0];
        assert_eq!(edge.sender_ordinal, producers - 1);
        assert_eq!(edge.sender_count, producers);
    }
}

#[test]
fn a_creation_may_not_outgrow_the_length_it_was_admitted_at() {
    let fixture = fixture();
    let seed = seed(&fixture, 0);
    let priced = seed.size_without_projection().expect("priced");
    let understated = priced - 1;
    assert!(
        seed.freeze(understated).is_err(),
        "a reservation smaller than the frozen deployment is refused"
    );
}

#[test]
fn every_priced_task_matches_its_actual_fanout_and_create_framing() {
    use novarocks_execution_types::{OperationEnvelope, OperationKind};
    use novarocks_rpc_codec::operation::{encode_create_task, wire_size};
    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::CreateTask,
    );
    let mut previous = None;
    for destinations in [1, 3, 128] {
        let fixture = testing::connected(3, destinations);
        let fragment = producer_artifact();
        let mut total = 0;
        for index in 0..fixture.producers.len() {
            let seed = fixture.seed(index, fragment.clone(), &SERVICES);
            let (size, priced) = PricedTaskCreation::price(seed, envelope.max_wait()).unwrap();
            let descriptor = priced.seed.descriptor().unwrap();
            let edge = &descriptor.topology().outbound()[0];
            assert_eq!(edge.destinations().len(), destinations as usize);
            assert_eq!(edge.sender_ordinal(), index as u32);
            assert_eq!(
                priced.deployment_bytes,
                novarocks_rpc_codec::descriptor::encode_task_descriptor(&descriptor).encoded_len()
            );
            let parts = priced.seed.freeze(priced.deployment_bytes).unwrap();
            let actual = encode_create_task(envelope, fragment.content(), parts.deployment());
            assert_eq!(
                size.request,
                wire_size::batch_item(actual.encoded_len()).unwrap()
            );
            assert_eq!(size.reply, wire_size::create_reply_bound().unwrap());
            total += size.request;
        }
        if let Some(smaller) = previous {
            assert!(total > smaller);
        }
        previous = Some(total);
    }
}
