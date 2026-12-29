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
use crate::compiler::{SqlCancellationObservation, SqlCompileIntent, SqlCompiler};
use crate::explain::ExplainLevel;
use crate::testkit::completion::display_request;

#[test]
fn repeated_input_keeps_both_positions_and_leaves_the_next_id_free() {
    let fragment = FragmentId::new(0);
    let root = NodeId::new(9);
    let shared = NodeId::new(7);
    let last = NodeId::new(3);
    let inputs = [shared, shared, last];
    let mut visited = Vec::new();
    let mut ids = Ids::default();
    ids.visit(
        fragment,
        root,
        |node| {
            visited.push(node);
            Some(if node == root { inputs.as_slice() } else { &[] })
        },
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(visited, [root, shared, last]);
    let source = |node| DisplaySource::Real(SqlExplainNodeKey::new(fragment, node));
    let [first, second, third] = inputs.map(|node| ids.id(source(node)).unwrap());
    assert_eq!(first, second);
    assert_ne!(second, third);
    assert_eq!(ids.reverse.get(first), Some(&source(shared)));
    assert_eq!(ids.reverse.get(third), Some(&source(last)));
    let original = first.to_owned();
    assert!(!ids.assign(source(shared)));
    assert_eq!(ids.id(source(shared)), Some(original.as_str()));
}

#[test]
fn fragment_roots_and_operator_references_share_one_plan_index() {
    let control = SqlCompileControl::unbounded();
    let request = display_request(
        installed![Numeric, Value, Aggregate],
        "WITH p AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 1000))),
              b AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 10)))
         SELECT COUNT(*) AS cnt FROM p JOIN b ON p.k = b.k",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        17,
        control.clone(),
    );
    let completed = SqlCompiler::start(request.try_into_completion().unwrap(), &control)
        .unwrap()
        .into_complete()
        .unwrap();
    let plan = completed.plan();
    let mut index = DisplayIndex::new(plan, &control).unwrap();
    assert!(std::ptr::eq(index.plan(), plan));
    let result = plan.result_port().unwrap().fragment;
    let output = index.root(result).unwrap().to_owned();
    assert_eq!(index.source(&output), Some(DisplaySource::Output(result)));
    assert!(!index.ids.assign(DisplaySource::Output(result)));
    assert_eq!(index.root(result), Some(output.as_str()));

    let mut by_local_id = HashMap::new();
    let mut reused = None;
    for (&fragment_id, fragment) in plan.fragments() {
        let root = SqlExplainNodeKey::new(fragment_id, fragment.root());
        let actual = index.real(root).unwrap();
        if fragment_id == result {
            assert_ne!(actual, output);
        } else {
            assert_eq!(index.root(fragment_id), Some(actual));
        }
        for &node in fragment.nodes().keys() {
            let key = SqlExplainNodeKey::new(fragment_id, node);
            let id = index.real(key).unwrap();
            assert_eq!(index.source(id), Some(DisplaySource::Real(key)));
            if let Some(previous) = by_local_id.insert(node, key) {
                reused = Some((previous, key));
            }
        }
    }
    let (first, second) = reused.expect("two fragments reuse a local node number");
    assert_ne!(first.fragment(), second.fragment());
    let summaries = [(first, 1), (second, 2), (second, 3)];
    let mapped = summaries.map(|(key, operator)| (index.real(key).unwrap(), operator));
    assert_ne!(mapped[0].0, mapped[1].0);
    assert_eq!(mapped[1].0, mapped[2].0);
    assert_ne!(mapped[1].1, mapped[2].1);
    assert_eq!(index.source("absent"), None);
    assert_eq!(index.root(FragmentId::new(u32::MAX)), None);
    assert_eq!(
        index.real(SqlExplainNodeKey::new(result, NodeId::new(u32::MAX))),
        None
    );
}

#[test]
fn traversal_checks_cancellation_between_nodes() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Stop(AtomicBool);
    impl SqlCancellationObservation for Stop {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::Relaxed)
        }
    }
    let stop = Arc::new(Stop(AtomicBool::new(false)));
    let control = SqlCompileControl::new(None, stop.clone());
    let root = NodeId::new(0);
    let child = [NodeId::new(1)];
    let mut ids = Ids::default();
    let traversal = ids.visit(
        FragmentId::new(0),
        root,
        |node| {
            assert_eq!(node, root);
            stop.0.store(true, Ordering::Relaxed);
            Some(child.as_slice())
        },
        &control,
    );
    assert_eq!(traversal, Err(SqlCompileError::Cancelled));
}
