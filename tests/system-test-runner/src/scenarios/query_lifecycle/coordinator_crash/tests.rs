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

//! Inspect private log correlation and the exact parked HTTP/2 connection.

use super::*;

const EXECUTION: &str = "-14:9:1";
const COORDINATOR: &str = "original-fe";
const BACKEND: &str = "original-be";

#[test]
fn offline_exit_requires_original_generation_socket_and_peer() {
    let original = format!(
        "{NODE_EXECUTION_SUBSCRIPTION} backend={BACKEND} execution_id={EXECUTION} generation=3 connection_id=4 peer=127.0.0.1:46 event=caught_up"
    );
    let exit = original.replace("caught_up", "exited");
    for wrong in [
        exit.replace("generation=3", "generation=2"),
        exit.replace("connection_id=4", "connection_id=5"),
        exit.replace(":46", ":47"),
    ] {
        assert!(!subscription_exited(&wrong, &original).unwrap());
    }
    assert!(subscription_exited(&exit, &original).unwrap());
    assert!(subscription_exited(&format!("{exit}\n{exit}"), &original).is_err());
}

fn abandonment() -> String {
    format!(
        "{NODE_EXECUTION_ABANDONED} execution_id={EXECUTION} coordinator={COORDINATOR} backend={BACKEND} close_epoch=3\n"
    )
}

fn terminal() -> String {
    format!(
        "{NODE_EXECUTION_TERMINATION_COMPLETED} execution_id={EXECUTION} coordinator={COORDINATOR} backend={BACKEND} close_epoch=3 cause=ABANDONED\n"
    )
}

fn pair(expired: Option<String>, completed: Option<String>) -> Result<bool> {
    verify_abandonment_pair(&[expired, completed], EXECUTION, COORDINATOR, BACKEND)
}

#[test]
fn accepts_exact_abandonment_before_termination_only() {
    assert!(!pair(None, None).unwrap());
    assert!(!pair(Some(abandonment()), None).unwrap());
    assert!(pair(None, Some(terminal())).is_err());
    assert!(pair(Some(abandonment()), Some(terminal())).unwrap());
}

#[test]
fn rejects_foreign_node_execution_identity_close_epoch_or_cause() {
    for terminal in [
        terminal().replace("-14:9:1", "-14:9:2"),
        terminal().replace(COORDINATOR, "successor-fe"),
        terminal().replace(BACKEND, "replacement-be"),
        terminal().replace("close_epoch=3", "close_epoch=4"),
        terminal().replace("ABANDONED", "SHUTDOWN"),
    ] {
        assert!(pair(Some(abandonment()), Some(terminal)).is_err());
    }
}

#[test]
fn rejects_partial_duplicate_and_conflicting_records() {
    for corrupt in [
        abandonment().trim_end().to_owned(),
        abandonment().replace(" close_epoch=3", ""),
        abandonment().replace("close_epoch=3", "close_epoch=3 close_epoch=3"),
        format!("{}{}", abandonment(), abandonment()),
    ] {
        assert!(pair(Some(corrupt), Some(terminal())).is_err());
    }
}

fn probe(event: &str) -> String {
    format!(
        "{EXCHANGE_GRANT_ONLY_PROBE} event={event} execution_id={EXECUTION} source={BACKEND} source_stage=3 source_task=8 destination=join-be destination_stage=2 destination_task=5 node_id=0 sender_ordinal=1"
    )
}

#[test]
fn probe_exit_requires_original_park_and_cancellation_then_exact_retirement() {
    let parked = probe("dispatch_parked");
    let stopped = probe("parked_dispatch_stopped");
    let retired = format!(
        "{TASK_TERMINAL_RETAINED} execution_id={EXECUTION} backend={BACKEND} stage=3 task=8 state=ABORTED"
    );
    let before = probe_exit(&parked, &parked).unwrap();
    assert!(verify_probe_held_after_coordinator_exit(&before).is_ok());
    assert!(probe_exit(&format!("{parked}\n{retired}"), &parked).is_err());
    assert!(probe_exit(&format!("{stopped}\n{parked}"), &parked).is_err());
    let ended = probe_exit(&format!("{parked}\n{stopped}\n{retired}"), &parked).unwrap();
    assert!(verify_probe_held_after_coordinator_exit(&ended).is_err());
    assert!(ended.stopped.is_some() && ended.task_retired.is_some());
}
