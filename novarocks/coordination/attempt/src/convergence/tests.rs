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

//! Remote evidence and the local exit latch have independent lifetimes.

use super::*;
use std::time::Duration;
#[test]
fn expiry_does_not_invent_closure_or_local_exit() {
    let (graph, _) = crate::test_support::graph_with_strict_input(false);
    let mut remote = RemoteConvergence::new(&graph);
    let end = Time::from_origin(Duration::from_secs(4));
    remote.begin(end);
    remote.begin(end.saturating_add(Duration::from_secs(4)));
    remote.ack(remote.exact[0]);
    remote.observe(remote.exact[1], Evidence::WorkerProcessReplaced);
    assert!(remote.take_closure(Time::ORIGIN).is_none());
    assert!(
        matches!(&*remote.take_closure(end).unwrap(),Closure::RemoteTrackingEnded{exact_node_executions,resolved}
        if exact_node_executions.len()==3 && resolved.get(&remote.exact[0])==Some(&Evidence::ClosureAcknowledged)
        && resolved.get(&remote.exact[1])==Some(&Evidence::WorkerProcessReplaced) && !resolved.contains_key(&remote.exact[2]))
    );
    assert!(remote.take_closure(end).is_none());
    assert!(!remote.local_exited);
}
#[test]
fn closure_acknowledgement_does_not_require_retirement_or_prove_local_exit() {
    let (graph, _) = crate::test_support::graph_with_strict_input(false);
    let mut remote = RemoteConvergence::new(&graph);
    remote.begin(Time::from_origin(Duration::from_secs(4)));
    for &p in graph.node_executions() {
        remote.ack(p);
    }
    assert!(
        matches!(&*remote.take_closure(Time::ORIGIN).unwrap(),Closure::Evidence(items) if items.len()==3)
    );
    assert!(!remote.local_exited);
}
