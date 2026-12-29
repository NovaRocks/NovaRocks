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

use novarocks_query_admission::{
    QueryAdmission, QueryPriority, SelectionCriteria, StatementClaim, StatementPlace,
    StatementScheduling, Usage, UsageSource,
};
use novarocks_server_process::deployment_config::resource_group_manager_for_test;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

struct Idle;

impl UsageSource for Idle {
    fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
        0
    }

    fn read_usage(&self) -> Usage {
        Usage::default()
    }
}

const GROUPS: &[u8] = br#"{
    "rootGroups": [{
        "name": "root", "schedulingPolicy": "weighted", "hardConcurrencyLimit": 1, "maxQueued": 3,
        "subGroups": [
            {"name":"A","hardConcurrencyLimit":1,"maxQueued":1,"softConcurrencyLimit":1,
             "schedulingPolicy":"fair","schedulingWeight":1},
            {"name":"B","hardConcurrencyLimit":1,"maxQueued":2,"softConcurrencyLimit":0,
             "schedulingPolicy":"weighted","schedulingWeight":3},
            {"name":"C","hardConcurrencyLimit":1,"maxQueued":0,"softConcurrencyLimit":1,
             "schedulingPolicy":"fair","schedulingWeight":1}
        ]
    }],
    "selectors": [
        {"source":"A","group":"root.A"},
        {"source":"B","group":"root.B"},
        {"source":"C","group":"root.C"}
    ]
}"#;

fn submit(
    admission: &QueryAdmission,
    source: &str,
    value: i32,
) -> (Arc<StatementPlace>, StatementClaim) {
    let group = admission
        .select(SelectionCriteria {
            user: "alice",
            groups: &[],
            original_user: "alice",
            authenticated_user: None,
            source: Some(source),
            client_tags: &Default::default(),
            estimates: Default::default(),
            query_text: "SELECT 1",
            query_type: None,
        })
        .unwrap();
    let priority = QueryPriority {
        value,
        ..QueryPriority::DEFAULT
    };
    let place = admission.statement();
    let claim = place
        .submit(
            StatementScheduling { group, priority },
            None,
            Arc::new(Idle),
        )
        .unwrap();
    (place, claim)
}

#[test]
fn weighted_parent_and_leaf_choose_the_claimant_from_file_settings() {
    const M: u128 = i32::MAX as u128;
    for (draws, expected_totals, winner) in [
        (vec![M - 1], vec![M + 3], 0),
        (vec![M, 0], vec![M + 3, 4], 1),
        (vec![M, 1], vec![M + 3, 4], 2),
    ] {
        let manager = resource_group_manager_for_test(GROUPS).unwrap();
        let admission = QueryAdmission::with_manager(manager, Waker::wake);
        admission.open();
        let mut cx = Context::from_waker(Waker::noop());
        let (holder, mut claim) = submit(&admission, "C", 1);
        assert!(matches!(
            Pin::new(&mut claim).poll(&mut cx),
            Poll::Ready(Ok(None))
        ));
        let mut candidates = [
            submit(&admission, "A", 1),
            submit(&admission, "B", 1),
            submit(&admission, "B", 3),
        ];
        for (_, claim) in &mut candidates {
            assert!(Pin::new(claim).poll(&mut cx).is_pending());
        }
        let mut totals = Vec::new();
        let mut tickets = draws.into_iter();
        assert!(holder.settle_with_draw_for_test(|total| {
            totals.push(total);
            tickets.next().unwrap_or(0)
        }));
        assert_eq!(totals, expected_totals);
        assert!(tickets.next().is_none());
        for (i, (_, claim)) in candidates.iter_mut().enumerate() {
            let result = Pin::new(claim).poll(&mut cx);
            if i == winner {
                assert!(matches!(result, Poll::Ready(Ok(None))));
            } else {
                assert!(result.is_pending());
            }
        }
        let before = admission.snapshot();
        assert_eq!((before.admitted_queries, before.queued_queries), (1, 2));
        let running = candidates[winner].0.clone();
        drop(candidates);
        assert!(running.settle());
        let after = admission.snapshot();
        assert_eq!((after.admitted_queries, after.queued_queries), (0, 0));
    }
}
