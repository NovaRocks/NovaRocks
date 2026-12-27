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

//! Exercise admitted creation and custody with an actual frozen fragment.
use crate::rpc::fragment_encoder::frozen::FragmentArtifact;
use novarocks_coordination::creation::{
    TaskCreationSeed,
    testing::{Fixture, fixture},
};
use novarocks_execution_types::{OperationEnvelope, OperationKind};
use novarocks_physical_plan::PipelineDopDomain;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::operation::encode_create_task;
use prost::Message;
use std::{cell::Cell, sync::Arc};
thread_local! {
    static DEPLOYMENT_FREEZES: Cell<usize> = const { Cell::new(0) };
}

#[cfg(novarocks_dev_controls)]
thread_local! {
    static PRICING: Cell<Option<Arc<crate::fixtures::recipe::HoldGate>>> = const { Cell::new(None) };
}

#[cfg(novarocks_dev_controls)]
pub(crate) fn pause_next_price(gate: Arc<crate::fixtures::recipe::HoldGate>) {
    PRICING.set(Some(gate));
}

#[cfg(novarocks_dev_controls)]
pub(super) fn pricing_started() {
    if let Some(gate) = PRICING.take() {
        gate.wait();
    }
}

pub(super) fn record_deployment_freeze() {
    DEPLOYMENT_FREEZES.with(|count| count.set(count.get() + 1));
}

/// How many creation deployment carriers this thread has frozen. Tests read
/// the delta around the call they measure.
pub(crate) fn deployment_freezes_on_this_thread() -> usize {
    DEPLOYMENT_FREEZES.with(Cell::get)
}

fn producer_artifact() -> Arc<FragmentArtifact> {
    crate::rpc::fragment_encoder::frozen::tests::frozen_package(
        1,
        0,
        [5; 16],
        PipelineDopDomain {
            min: 1,
            max: 4,
            requires_power_of_two: false,
        },
        Some((
            novarocks_physical_plan::EdgeId::new(0),
            2,
            20,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )),
        0,
    )
}

fn seed(fixture: &Fixture, producer: usize) -> TaskCreationSeed {
    fixture.seed(producer, producer_artifact(), &super::CREATION)
}
pub(crate) fn paired_creation_seeds() -> [TaskCreationSeed; 2] {
    let pair = fixture();
    [seed(&pair, 0), seed(&pair, 1)]
}

pub(crate) fn original_creation_seed() -> TaskCreationSeed {
    seed(&fixture(), 0)
}

#[test]
fn a_producers_descriptor_expands_the_shared_edge_at_its_own_position() {
    let fixture = fixture();
    let descriptor = seed(&fixture, 1).descriptor().expect("a legal descriptor");
    let [edge] = descriptor.topology().outbound() else {
        panic!("one outbound edge");
    };
    assert_eq!(edge.destinations().len(), 3);
    assert_eq!(
        (edge.sender_ordinal(), edge.sender_count().get()),
        (1, 2),
        "the second producer counts at ordinal one of two"
    );
}

#[test]
fn freezing_encodes_the_priced_deployment_once_and_the_codec_decodes_it() {
    let fixture = fixture();
    let seed = seed(&fixture, 0);
    let fragment = Arc::clone(seed.fragment());
    let priced = seed.size_without_projection().expect("priced");
    let before = deployment_freezes_on_this_thread();
    let parts = seed.freeze(priced).expect("frozen");
    assert_eq!(deployment_freezes_on_this_thread() - before, 1);
    assert_eq!(parts.deployment().len(), priced);
    assert!(
        parts
            .fragment()
            .content()
            .shares_backing_with(fragment.content()),
        "a creation reuses its fragment's frozen static bytes"
    );

    let deployment = proto::TaskDescriptor::decode(parts.deployment().bytes().clone())
        .expect("frozen deployment decodes");
    let descriptor = novarocks_rpc_codec::descriptor::decode_task_descriptor(
        &deployment,
        novarocks_rpc_codec::FieldPath::root("deployment"),
    )
    .unwrap();
    assert_eq!(descriptor.identity(), fixture.producers[0]);
    assert_eq!(descriptor.topology().outbound()[0].edge_id().get(), 1);
    assert_eq!(
        descriptor.node_execution().coordinator_process_id(),
        fixture.coordinator
    );

    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::CreateTask,
    );
    let operation = encode_create_task(envelope, parts.fragment().content(), parts.deployment());
    assert_eq!(
        novarocks_rpc_codec::operation::wire_size::pending_create(
            envelope.max_wait(),
            parts.fragment().content().len(),
            parts.deployment().len()
        )
        .unwrap(),
        novarocks_rpc_codec::operation::wire_size::batch_item(operation.encoded_len()).unwrap(),
        "the repeated operation includes its exact framing"
    );
}
