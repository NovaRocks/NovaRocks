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

//! Exercise the private delivery boundary with the original source receipt.

use super::*;
use novarocks_dev_controls::{
    QueryLifecycleFaultKind,
    observation_binding::{DOMAIN, binding_path},
    target_binding::{TaskObservationFact, TaskObservationKind},
};
use novarocks_worker_decisions::observation::{ObservationSource, SubscriptionId};
use novarocks_worker_execution::{
    test_controls::testkit::{bind_fixture, controlled_stream_observation, node_execution},
    test_observation_controls::WorkerObservationControls,
};

#[test]
fn only_the_delivered_catch_up_complete_of_the_successor_proves_recovery() {
    let fixture = controlled_stream_observation();
    let node = node_execution(&fixture);
    let binding = bind_fixture(
        &fixture,
        QueryLifecycleFaultKind::TaskStatusSubscriptionDrop,
    );
    let path = binding_path(
        fixture.directory.path(),
        novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
        0,
        &fixture.token,
    );
    binding.write_private(&path).unwrap();
    let observations = Arc::new(
        WorkerObservationControls::from_grants(fixture.role.scope().grants_for(DOMAIN)).unwrap(),
    );
    fixture
        .controls
        .install_observation(Arc::clone(&observations));
    let mut source = ObservationSource::new(
        node,
        crate::worker_node_projection::observation_projection()
            .max_frame_bytes
            .get(),
    );
    let dropped = SubscriptionId(1);
    source.begin_covered_subscription(dropped, 7, 0).unwrap();
    source.select_next(dropped).unwrap().unwrap();
    assert!(
        crate::task_protocol_fault::task_status_subscription_dropped(&fixture.controls, node, 7)
            .unwrap()
    );
    let successor = SubscriptionId(2);
    source.begin_covered_subscription(successor, 8, 0).unwrap();
    let selected = source.select_next(successor).unwrap().unwrap();
    let wire = encode_frame(&selected.frame, 8).unwrap();
    let recovery = TaskObservationKind::StreamRecovered;
    assert!(
        source
            .note_delivered(successor, selected.delivery_id + 1)
            .is_err()
    );
    assert!(recovery.read_private(&path).is_err());
    let receipt = source
        .note_delivered(successor, selected.delivery_id)
        .unwrap();
    let bookmark = proto::TaskStatusStreamEvent {
        event: Some(proto::task_status_stream_event::Event::Bookmark(
            Default::default(),
        )),
        ..Default::default()
    };
    observe_delivered_frame(&fixture.controls, node, &bookmark, receipt);
    assert!(recovery.read_private(&path).is_err());
    observe_delivered_frame(&fixture.controls, node, &wire, receipt);
    assert_eq!(
        recovery.read_private(&path).unwrap().fact,
        TaskObservationFact::StreamRecovered {
            coordinator: fixture.coordinator.to_string(),
            dropped_generation: 7,
            generation: 8
        }
    );
    observations.observation_result().unwrap();
}
