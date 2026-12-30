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

//! Check protocol emission independently of action claim and delivery order.

use super::*;
use crate::test_controls::testkit::{
    Controlled, bind_fixture, controlled_stream_observation, end_fixture, node_execution, task,
};
use crate::test_observation_controls::WorkerObservationControls;
use novarocks_dev_controls::{
    QueryLifecycleFaultKind,
    observation_binding::{DOMAIN, binding_path},
    target_binding::{
        StatementExecutionBinding, TaskObservationFact as Fact, TaskObservationKind as Kind,
    },
};
use novarocks_execution_types::TaskState;
use std::path::PathBuf;

const DROP: QueryLifecycleFaultKind = QueryLifecycleFaultKind::TaskStatusSubscriptionDrop;

fn observers(fixture: &Controlled) -> (Arc<WorkerObservationControls>, PathBuf) {
    let controls = Arc::new(
        WorkerObservationControls::from_grants(fixture.role.scope().grants_for(DOMAIN)).unwrap(),
    );
    fixture.controls.install_observation(Arc::clone(&controls));
    let path = binding_path(
        fixture.directory.path(),
        novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
        0,
        &fixture.token,
    );
    (controls, path)
}

#[test]
fn lane_details_require_the_original_statement_and_backend() {
    use novarocks_execution::runtime::{operator_stats::OperatorLaneDetail, profile::OperatorLane};
    let fixture = controlled_stream_observation();
    let (controls, path) = observers(&fixture);
    let identity = task(&fixture, 2);
    let lane = OperatorLane {
        pipeline: 1,
        position: novarocks_execution_types::OperatorPosition {
            pipeline_id: 4,
            operator_id: 0,
        },
        ordinal: 0,
        dop: 4,
        driver: 37,
        operator: "source (node=4)".into(),
        has_input: false,
        has_output: true,
    };
    let emit = |task| {
        operator_lane_observer(Some(&controls), task)(OperatorLaneDetail {
            node: 4,
            lane: &lane,
            input_rows: None,
            output_rows: Some(6),
        })
    };
    emit(identity);
    assert!(fixture.role.scope().observations().is_empty());
    StatementExecutionBinding::new(
        "rpc-tests".into(),
        fixture.token.clone(),
        0,
        fixture.process,
        fixture.execution,
    )
    .unwrap()
    .write_private(&path)
    .unwrap();
    emit(TaskIdentity::new(
        fixture.execution,
        identity.stage_id(),
        identity.task_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    ));
    assert!(fixture.role.scope().observations().is_empty());
    emit(identity);
    assert!(
        fixture
            .role
            .scope()
            .observations()
            .iter()
            .any(|event| event.event == "hit")
    );
    controls.observation_result().unwrap();
}

#[test]
fn task_observations_follow_their_own_binding_before_any_fault() {
    let fixture = controlled_stream_observation();
    let (controls, path) = observers(&fixture);
    let node_execution = node_execution(&fixture);
    let applied = TaskProtocolEvent::NodeExecutionCreationHeaderApplied { node_execution };
    emit(&controls, applied.clone());
    assert_eq!(
        Kind::HeaderApplied.read_private(&path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    let binding = StatementExecutionBinding::new(
        "rpc-tests".into(),
        fixture.token.clone(),
        0,
        fixture.process,
        fixture.execution,
    )
    .unwrap();
    binding.write_private(&path).unwrap();
    let foreign = NodeExecutionRef::new(
        fixture.execution,
        fixture.coordinator,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    emit(
        &controls,
        TaskProtocolEvent::NodeExecutionCreationHeaderApplied {
            node_execution: foreign,
        },
    );
    assert!(Kind::HeaderApplied.read_private(&path).is_err());
    emit(&controls, applied);
    let header = Kind::HeaderApplied.read_private(&path).unwrap();
    assert_eq!(header.binding, binding);
    assert_eq!(header.grant_id, "task-protocol");
    assert_eq!(header.launch_id, fixture.process.to_string());
    let coordinator = fixture.coordinator.to_string();
    assert_eq!(
        header.fact,
        Fact::HeaderApplied {
            coordinator: coordinator.clone()
        }
    );
    assert!(Kind::HeaderIdempotent.read_private(&path).is_err());
    emit(
        &controls,
        TaskProtocolEvent::NodeExecutionCreationHeaderIdempotent { node_execution },
    );
    emit(
        &controls,
        TaskProtocolEvent::NodeExecutionAbortApplied { node_execution },
    );
    assert_eq!(
        Kind::HeaderIdempotent.read_private(&path).unwrap().fact,
        Fact::HeaderIdempotent {
            coordinator: coordinator.clone()
        }
    );
    assert_eq!(
        Kind::AbortApplied.read_private(&path).unwrap().fact,
        Fact::AbortApplied { coordinator }
    );
    for id in [2, 3] {
        emit(
            &controls,
            TaskProtocolEvent::task_terminal_retained(task(&fixture, id), TaskState::Finished),
        );
    }
    assert_eq!(
        Kind::TerminalRetained.read_private(&path).unwrap().fact,
        Fact::TerminalRetained {
            stage: 1,
            task: 2,
            state: "FINISHED".into()
        }
    );
    controls.observation_result().unwrap();
}

#[test]
fn recovery_needs_a_real_drop_and_an_active_successor_on_the_original_node() {
    for retire in [false, true] {
        let fixture = controlled_stream_observation();
        let (controls, path) = observers(&fixture);
        let original = node_execution(&fixture);
        let binding = bind_fixture(&fixture, DROP);
        binding.write_private(&path).unwrap();
        let rpc = &fixture.controls;
        let claim = rpc
            .claim(DROP, fixture.execution, fixture.process, false)
            .unwrap()
            .unwrap();
        claim.record_hit().unwrap();
        rpc.observe_stream_recovery(original, 9);
        claim.record_stream_drop(original, 7);
        rpc.observe_stream_recovery(original, 6);
        rpc.observe_stream_recovery(original, 7);
        let other = NodeExecutionRef::new(
            fixture.execution,
            novarocks_cluster_types::testkit::coordinator_process_id(),
            fixture.process,
        );
        rpc.observe_stream_recovery(other, 8);
        assert_eq!(
            Kind::StreamRecovered
                .read_private(&path)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        if retire {
            end_fixture(&fixture, DROP, &binding);
        }
        rpc.observe_stream_recovery(original, 8);
        rpc.observe_stream_recovery(original, 9);
        let recovered = Kind::StreamRecovered.read_private(&path);
        if retire {
            assert_eq!(recovered.unwrap_err().kind(), std::io::ErrorKind::NotFound);
        } else {
            let recovered = recovered.unwrap();
            assert_eq!(recovered.binding, binding);
            assert_eq!(
                recovered.fact,
                Fact::StreamRecovered {
                    coordinator: fixture.coordinator.to_string(),
                    dropped_generation: 7,
                    generation: 8
                }
            );
        }
        controls.observation_result().unwrap();
    }
}

#[test]
fn an_existing_private_record_cannot_be_replaced_or_mask_a_publication_error() {
    let fixture = controlled_stream_observation();
    let (controls, path) = observers(&fixture);
    let binding = bind_fixture(&fixture, DROP);
    binding.write_private(&path).unwrap();
    let original = novarocks_dev_controls::target_binding::TaskObservationRecord {
        binding,
        grant_id: "other".into(),
        launch_id: fixture.process.to_string(),
        fact: Fact::HeaderApplied {
            coordinator: fixture.coordinator.to_string(),
        },
    };
    original.write_private(&path).unwrap();
    emit(
        &controls,
        TaskProtocolEvent::NodeExecutionCreationHeaderApplied {
            node_execution: node_execution(&fixture),
        },
    );
    assert_eq!(Kind::HeaderApplied.read_private(&path).unwrap(), original);
    assert!(controls.observation_result().is_err());
}
