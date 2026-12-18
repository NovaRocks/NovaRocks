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

//! Check launch identity and release files across success and early case exit.

use super::super::tests::{inputs, plan, step};
use crate::types::QueryMeta;

fn hold() -> QueryMeta {
    QueryMeta {
        tags: vec![crate::parser::MV_INDEX_FIRST_SCAN_HOLD_TAG.into()],
        ..Default::default()
    }
}
fn restart() -> QueryMeta {
    QueryMeta {
        restart_fe_after_step: true,
        ..Default::default()
    }
}

#[test]
fn first_scan_never_attaches_to_an_initial_or_inherited_launch() {
    assert!(plan(&inputs(vec![step(1, "SELECT 1", hold())])).is_err());
    let mut cases = inputs(vec![step(1, "SELECT 1", restart())]);
    let mut other = cases[0].cases[0].clone();
    other.case_id = "two".into();
    other.steps = vec![step(1, "SELECT 1", hold())];
    cases[0].cases.push(other);
    assert!(plan(&cases).is_err());
}

#[test]
fn same_launch_shares_a_hold_and_each_successor_releases_its_own() {
    let (_plan, execution) = plan(&inputs(vec![
        step(1, "SELECT 1", restart()),
        step(2, "SELECT 2", hold()),
        step(3, "SELECT 3", hold()),
        step(4, "SELECT 4", restart()),
        step(5, "SELECT 5", hold()),
    ]))
    .unwrap();
    let grants = execution
        .planned_launches
        .iter()
        .flat_map(|launch| {
            launch
                .grants
                .iter()
                .filter(|g| g.parameters["action"] == "index-first")
                .map(|_| launch.generation)
        })
        .collect::<Vec<_>>();
    assert_eq!(grants, [1, 2]);
    let mut windows = execution.index_windows.enter("selected", "one");
    let paths = windows
        .pending
        .iter()
        .map(|w| w.directory.join(format!("{}.release", w.token)))
        .collect::<Vec<_>>();
    windows.release_before(Some(3)).unwrap();
    assert!(!paths[0].exists());
    windows.release_before(Some(4)).unwrap();
    assert!(paths[0].exists() && !paths[1].exists());
    drop(windows);
    assert!(paths[1].exists());
}
