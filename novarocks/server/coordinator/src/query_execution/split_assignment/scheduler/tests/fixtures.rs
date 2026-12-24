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

//! Scans 1 and 2 over several targets behind one controlled port.
use std::collections::BTreeMap;
use std::sync::Arc;

use super::super::*;
pub(super) use crate::fixtures::splits::*;
use novarocks_execution_types::AttemptId;

pub(super) fn scan(node: i32) -> ScanNodeKey {
    ScanNodeKey::new(FragmentId::from(1u32), node)
}

pub(super) fn target(index: usize) -> AssignmentTarget {
    AssignmentTarget {
        worker_index: index,
        task_key: UniqueId::new(8, 9 + index as i64),
    }
}

pub(super) fn query(low: i64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(1, low), AttemptId::new(1).unwrap()).unwrap()
}

/// Scans 1 and 2 read on every target. All targets are installed with empty
/// queues unless a test says otherwise.
pub(super) struct Bench {
    pub(super) scheduler: SplitAssignmentScheduler,
    pub(super) port: Arc<Port>,
    pub(super) splits: Splits,
}

impl Bench {
    pub(super) fn new(targets: usize) -> Self {
        let mut bench = Self::with(query(2), targets, 8, 64 << 20);
        // Cases list targets from the first one. The seeded start has its own.
        for assignment in bench.scheduler.scans.values_mut() {
            assignment.next_target = 0;
        }
        bench
    }

    pub(super) fn with(
        execution: QueryExecutionId,
        targets: usize,
        body: usize,
        operation_limit: usize,
    ) -> Self {
        let splits = Splits::new(body);
        let port = Port::installed(targets, &[1, 2], operation_limit);
        let all: Vec<_> = (0..targets).map(target).collect();
        let encoder = splits.encoder();
        let scheduler = SplitAssignmentScheduler::new(
            execution,
            port.clone(),
            BTreeMap::from([(scan(1), all.clone()), (scan(2), all)]),
            BTreeMap::from([(scan(1), encoder.clone()), (scan(2), encoder)]),
            SplitAssignmentStop::default(),
        );
        Self {
            scheduler,
            port,
            splits,
        }
    }

    /// Hands over one batch of `(weight, bytes)` splits.
    pub(super) fn give(&mut self, node: i32, splits: &[(u64, u64)], ended: bool) {
        let splits = splits
            .iter()
            .map(|&(weight, bytes)| Split::new(self.splits.split(weight, bytes)))
            .collect();
        self.scheduler
            .accept_batch(scan(node), splits, ended)
            .unwrap();
    }

    /// Runs rounds until one moves nothing.
    pub(super) fn settle(&mut self) {
        for _ in 0..64 {
            if !self.scheduler.drive_delivery().unwrap() {
                return;
            }
        }
        panic!("the scheduler never came to rest")
    }

    pub(super) fn suffix(&self, node: i32) -> usize {
        self.scheduler.scans[&scan(node)].suffix.len()
    }
}
