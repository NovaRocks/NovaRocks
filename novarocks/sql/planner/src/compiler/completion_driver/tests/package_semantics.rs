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

//! Completed SQL sources already own the calls consumed by package extraction.

use novarocks_physical_plan::{FrozenFragmentPruning, NodeKind, PhysicalCallSite};

use super::super::SqlCompileIntent;
use super::complete_with_exact_statistics;
use crate::compiler::{SqlAuthoredPhysicalPlan, SqlCompileControl};

fn owner(sql: &str) -> SqlAuthoredPhysicalPlan {
    complete_with_exact_statistics(installed![Aggregate], sql, SqlCompileIntent::Query, 13)
        .into_parts()
        .0
}

#[test]
fn aggregate_scan_statement_authors_every_fragment_and_covers_each_aggregate_call() {
    let owner = owner("SELECT MIN(order_key) AS lo FROM orders");
    let control = SqlCompileControl::unbounded();
    let mut aggregate_calls = 0;
    for (id, fragment) in owner.plan().fragments() {
        let authored = fragment.calls();
        authored.validate_fragment(fragment, &control).unwrap();
        let pruning = FrozenFragmentPruning::try_new(*id, Vec::new(), &control).unwrap();
        assert_eq!(pruning.fragment(), *id);
        for node in fragment.nodes().values() {
            if let NodeKind::Aggregate { calls, .. } = &node.kind {
                for ordinal in 0..calls.len() {
                    let site = PhysicalCallSite::Aggregate {
                        node: node.id,
                        call: ordinal as u32,
                    };
                    assert!(
                        authored.entries().contains_key(&site),
                        "aggregate call {site:?} is frozen"
                    );
                    aggregate_calls += 1;
                }
            }
        }
    }
    assert!(aggregate_calls >= 1);
}
