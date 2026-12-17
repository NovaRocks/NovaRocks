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
use novarocks_connector_types::ConnectorInstanceId;

#[test]
fn same_object_actions_and_children_exit_independently() {
    let table = ConnectorTableIdentity {
        instance_id: ConnectorInstanceId::parse("ice").unwrap(),
        namespace: "db".into(),
        table: "state".into(),
    };
    let object =
        ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"state-original")).unwrap();
    let other =
        ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"state-successor")).unwrap();
    let gate = MvActivityGate::default();
    let first = gate.begin().unwrap();
    let second = gate.begin().unwrap();
    let child = first.clone();
    for action in [&first, &second, &child] {
        action.protect(&table, &object);
    }
    assert!(!gate.protects(&table, &other));
    let state_table = ConnectorTableIdentity {
        table: "private_aggregate".into(),
        ..table.clone()
    };
    assert!(!gate.protects(&state_table, &other));
    // Discover the private aggregate only after the original S was registered.
    first.registration().protect(&state_table, &other);
    assert!(gate.protects(&state_table, &other));
    drop(first);
    gate.begin_stopping();
    assert!(matches!(
        gate.begin(),
        Err(MvActivityAdmissionError::Stopping)
    ));
    assert!(gate.protects(&table, &object));
    drop(second);
    assert!(gate.has_active_activity());
    assert!(gate.protects(&table, &object));
    assert!(gate.protects(&state_table, &other));
    drop(child);
    assert!(!gate.protects(&state_table, &other));
    assert!(!gate.protects(&table, &object));
    assert!(!gate.has_active_activity());
}
