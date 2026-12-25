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

mod delivery;
mod fixtures;
mod placement;

use super::*;

#[test]
fn split_source_error_names_the_scan_it_belongs_to() {
    assert!(
        SplitAssignmentSchedulerError::SplitSource {
            scan: Some(ScanNodeKey::new(FragmentId::from(3u32), 7)),
            detail: "closed".to_owned()
        }
        .to_string()
        .contains("fragment 3 node 7")
    );
}

#[test]
fn two_fragments_scanning_at_the_same_node_keep_their_own_tasks() {
    // What this catches: a plan that numbers its nodes per fragment gives
    // every fragment a node 0, so keying admitted tasks by the node alone
    // merges two scans and leaves one of them reading nothing.
    let left = ScanNodeKey::new(FragmentId::from(1u32), 0);
    let right = ScanNodeKey::new(FragmentId::from(2u32), 0);
    assert_ne!(left, right);
    let tasks = BTreeMap::from([(left, vec![fixtures::target(0)]), (right, Vec::new())]);
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[&left], vec![fixtures::target(0)]);
    assert!(tasks[&right].is_empty());
}
