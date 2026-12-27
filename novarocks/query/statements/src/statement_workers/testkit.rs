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

//! A worker topology whose membership a test publishes by hand.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use novarocks_cluster_types::{InstallationNodeId, NodeVersion, testkit::worker_process_id};
use novarocks_execution_types::{RuntimeEndpoint, WorkerProcessDescriptor};
use tokio::sync::watch;

use super::{StatementWorkers, WorkerWaitPolicy};
use crate::cancellation::QueryCancellationSource;
use novarocks_coordination::{
    LiveWorkerTarget, WorkerTopologyError, WorkerTopologyPort, WorkerTopologySnapshot,
    WorkerTopologyValidationError,
};

/// A wait with the default policy over a fixed number of active workers.
pub fn statement_workers(active: usize) -> Arc<StatementWorkers> {
    Arc::new(StatementWorkers::new(
        TestWorkerTopology::new(active),
        WorkerWaitPolicy::default(),
        None,
        QueryCancellationSource::new().view(),
    ))
}

pub struct TestWorkerTopology {
    snapshot: Mutex<Result<WorkerTopologySnapshot, WorkerTopologyError>>,
    changes: Mutex<Option<watch::Sender<u64>>>,
    subscription: watch::Receiver<u64>,
    reads: AtomicUsize,
}

impl TestWorkerTopology {
    pub fn new(active: usize) -> Arc<Self> {
        let (changes, subscription) = watch::channel(0);
        Arc::new(Self {
            snapshot: Mutex::new(Ok(snapshot(0, active))),
            changes: Mutex::new(Some(changes)),
            subscription,
            reads: AtomicUsize::new(0),
        })
    }

    pub fn set_active(&self, active: usize) {
        self.publish(|revision| Ok(snapshot(revision, active)));
    }

    /// Make every later read fail with this error.
    pub fn fail(&self, error: WorkerTopologyError) {
        self.publish(|_| Err(error));
    }

    pub fn close_changes(&self) {
        *self.changes.lock().unwrap() = None;
    }

    /// How many times the topology was read.
    pub fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn publish(
        &self,
        next: impl FnOnce(u64) -> Result<WorkerTopologySnapshot, WorkerTopologyError>,
    ) {
        let changes = self.changes.lock().unwrap();
        let changes = changes.as_ref().expect("the change stream is open");
        let revision = *changes.borrow() + 1;
        *self.snapshot.lock().unwrap() = next(revision);
        changes.send_replace(revision);
    }
}

impl WorkerTopologyPort for TestWorkerTopology {
    fn snapshot(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.snapshot.lock().unwrap().clone()
    }

    fn subscribe_changes(&self) -> watch::Receiver<u64> {
        let mut subscription = self.subscription.clone();
        subscription.mark_unchanged();
        subscription
    }

    fn validate_snapshot(
        &self,
        expected: &WorkerTopologySnapshot,
    ) -> Result<(), WorkerTopologyValidationError> {
        let current = self
            .snapshot
            .lock()
            .unwrap()
            .clone()
            .map_err(WorkerTopologyValidationError::Unavailable)?;
        if current == *expected {
            Ok(())
        } else {
            Err(WorkerTopologyValidationError::RevisionChanged {
                captured_revision: expected.revision(),
                current_revision: current.revision(),
            })
        }
    }
}

fn snapshot(revision: u64, active: usize) -> WorkerTopologySnapshot {
    let targets = (0..active)
        .map(|index| {
            let host = format!("worker-{index}.test.invalid");
            let descriptor = WorkerProcessDescriptor::try_new(
                worker_process_id(),
                RuntimeEndpoint::new(host.as_str(), 19060).unwrap(),
                RuntimeEndpoint::new(host.as_str(), 19061).unwrap(),
                "test-deployment",
                "test-build",
                NodeVersion::try_new("novarocks-test").unwrap(),
                Some(InstallationNodeId::try_new(&format!("worker-{index}")).unwrap()),
            )
            .unwrap();
            LiveWorkerTarget::for_test(index, descriptor)
        })
        .collect();
    WorkerTopologySnapshot::try_new(revision, targets).unwrap()
}
