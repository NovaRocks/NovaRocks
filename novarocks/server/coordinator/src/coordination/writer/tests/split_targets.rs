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

//! What each target of a scan is sent.

use super::split_bench::Bench;
use super::*;
use crate::{
    fixtures::splits::{STANDARD, ScriptedSource, Splits, Turn, sent},
    rpc::task_transport::tests::Loopback,
    task_execution::{
        clock::ManualClock,
        send::tests::{bind, env, roster, shutdown},
    },
};
use novarocks_attempt::effect::DispatchBatch;
use novarocks_coordination::closing::ClosingRoster;
use novarocks_coordination::send::PreparedSendBatch;
use novarocks_coordination::send::SendPayloads;
use novarocks_coordination::send::report::SendReport;
use novarocks_coordination::send::report::SendState;
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{PlanNodeId, SplitProgress};
use novarocks_proto::novarocks as proto;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{Notify, mpsc};

const SCAN: i32 = 7;
const SLOW: usize = 0;
/// One split of this weight fills a window on its own.
const FULL: u64 = 256 * STANDARD;

/// The splits' sizes are their names.
fn batch(splits: &Splits, weight: u64, ids: impl IntoIterator<Item = u64>) -> Turn {
    Turn::Batch(ids.into_iter().map(|id| splits.split(weight, id)).collect())
}

fn dequeued(through: u64) -> impl Fn(&mut SplitProgress) {
    move |queue| {
        queue.received_through = Some(through);
        queue.dequeued_through = Some(through);
    }
}

impl Bench {
    /// How many splits each target of the first stage received.
    fn received(&self) -> Vec<usize> {
        self.stages[0]
            .iter()
            .map(|task| self.sent_to(*task).iter().map(|s| s.sequences.len()).sum())
            .collect()
    }

    /// Runs until nothing moves without a new report from a Worker.
    async fn rest(&mut self, received: &[usize]) {
        self.until(|bench| bench.received() == received && bench.jobs.split.is_empty())
            .await;
        for _ in 0..3 {
            self.step();
        }
        assert_eq!(self.received(), received);
    }

    fn sealed(&self) -> Vec<bool> {
        self.stages[0]
            .iter()
            .map(|task| self.sent_to(*task).last().is_some_and(|sent| sent.sealed))
            .collect()
    }
}

/// One split request a Worker received: `(sequence, name)` pairs and the seal.
type Received = (Vec<(u64, u64)>, bool);

struct Send {
    worker: usize,
    state: SendState,
    reports: mpsc::UnboundedReceiver<SendReport>,
    job: tokio::task::JoinHandle<()>,
    _roster: ClosingRoster,
}

/// The bench with real senders and one real peer for each Worker.
struct Network {
    bench: Bench,
    peers: Vec<Loopback>,
    failures: SendFailures,
    sends: Vec<Send>,
    /// Holds the first receipt of the slow Worker.
    withheld: Option<Arc<Notify>>,
}

impl Network {
    async fn new(mut bench: Bench, withheld: Arc<Notify>) -> Self {
        bench.silent = bench.stages[0].iter().copied().collect();
        let mut peers = Vec::new();
        for _ in &bench.stages[0] {
            peers.push(Loopback::start().await);
        }
        Self {
            bench,
            peers,
            failures: SendFailures::default(),
            sends: Vec::new(),
            withheld: Some(withheld),
        }
    }

    async fn until(&mut self, reached: impl Fn(&Self) -> bool) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.step().await;
                if reached(self) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("split supply stopped moving");
    }

    async fn step(&mut self) {
        let mut index = 0;
        while index < self.sends.len() {
            if !self.sends[index].job.is_finished() {
                index += 1;
                continue;
            }
            let mut send = self.sends.remove(index);
            send.job.await.unwrap();
            while let Ok(report) = send.reports.try_recv() {
                if let Some(fact) = send.state.settle(report, &mut self.failures) {
                    self.bench.script.fact(fact);
                }
            }
        }
        self.bench.step();
        assert!(self.bench.failure().is_none(), "{:?}", self.bench.failure());
        for update in std::mem::take(&mut self.bench.outstanding) {
            self.send(update.id, &update.batch);
        }
    }

    fn send(&mut self, id: AttemptActionId, batch: &DispatchBatch) {
        let tasks = &self.bench.stages[0];
        let worker = tasks
            .iter()
            .position(|task| task.worker_process_id() == batch.backend)
            .unwrap();
        let peer = &self.peers[worker];
        match self.withheld.take_if(|_| worker == SLOW) {
            Some(release) => peer.expect_matching_receipts_after(release),
            None => peer.expect_matching_receipts(),
        }
        let node = self.bench.script.stream(tasks[worker]).node_execution;
        let prepared = PreparedSendBatch::resolve(
            id,
            batch,
            &self.bench.requests,
            &SendPayloads::new(BTreeMap::new()),
        )
        .unwrap();
        let clock = ManualClock::default();
        clock.advance(self.bench.script.now.since_origin());
        let mut env = env(peer, node, &self.bench.data);
        env.clock = Arc::new(clock);
        let mut roster = roster(node, env.clock.clone());
        let (state, job, reports) = bind(prepared, &mut roster, env);
        self.sends.push(Send {
            worker,
            state,
            reports,
            job: tokio::spawn(job.run()),
            _roster: roster,
        });
    }

    fn idle(&self, worker: usize) -> bool {
        self.sends.iter().all(|send| send.worker != worker)
    }

    /// Read from what the Worker received, not from what was meant to be sent.
    fn received(&self, worker: usize) -> Vec<Received> {
        use proto::{task_operation::Operation, update_task_request::Update};
        let requests = self.peers[worker].applied_requests();
        requests
            .iter()
            .map(|request| {
                let [operation] = &*request.operations else {
                    panic!("one update per request")
                };
                let Some(Operation::UpdateTask(update)) = &operation.operation else {
                    panic!("unexpected operation")
                };
                let Some(Update::SplitAssignment(assignment)) = &update.update else {
                    panic!("unexpected update")
                };
                assert_eq!(assignment.plan_node_id, SCAN);
                let splits = assignment.splits.iter().map(|item| {
                    let split = item.split.as_ref().unwrap();
                    (item.sequence_id, split.retained_size_in_bytes)
                });
                (splits.collect(), assignment.no_more_splits)
            })
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withheld_receipt_leaves_the_other_workers_supplied_and_sealed() {
    let splits = Splits::new(8);
    let source = ScriptedSource::new([
        batch(&splits, STANDARD, 1..=3),
        Turn::Last((4..=6).map(|id| splits.split(STANDARD, id)).collect()),
    ]);
    let log = source.log();
    let mut bench = Bench::open(&[(3, &[SCAN])], &splits, vec![(0, SCAN, source)]);
    bench.install_all();
    let release = Arc::new(Notify::new());
    let mut network = Network::new(bench, release.clone()).await;
    network
        .until(|network| {
            [1, 2]
                .iter()
                .all(|&worker| network.received(worker).len() == 2 && network.idle(worker))
                && network.received(SLOW).len() == 1
        })
        .await;

    // The slow Worker's receipt is still withheld by this test.
    assert!(!network.idle(SLOW));
    let held = network.received(SLOW);
    assert!(matches!(&*held, [(splits, false)] if splits.len() == 1 && splits[0].0 == 1));
    for worker in [1, 2] {
        let requests = network.received(worker);
        let shape: Vec<_> = requests
            .iter()
            .map(|(splits, sealed)| {
                let sequences: Vec<_> = splits.iter().map(|split| split.0).collect();
                (sequences, *sealed)
            })
            .collect();
        assert_eq!(shape, [(vec![1], false), (vec![2], true)]);
    }

    release.notify_one();
    network
        .until(|network| network.received(SLOW).len() == 2 && network.sends.is_empty())
        .await;
    network.step().await;
    let slow = network.received(SLOW);
    assert_eq!(slow[0], held[0]);
    assert!(matches!(&slow[1], (splits, true) if splits.len() == 1 && splits[0].0 == 2));
    // Nothing placed on the slow Worker was handed to another one.
    let mut names: Vec<_> = (0..3)
        .flat_map(|worker| network.received(worker))
        .flat_map(|(splits, _)| splits)
        .map(|split| split.1)
        .collect();
    names.sort_unstable();
    assert_eq!(names, [1, 2, 3, 4, 5, 6]);
    assert_eq!(log.counts(), (2, 1, 1));

    let Network {
        mut bench,
        mut peers,
        ..
    } = network;
    for peer in &mut peers {
        shutdown(peer, &mut bench.data).await;
    }
    bench.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_split_reaches_one_target_and_every_queue_still_open_gets_its_seal() {
    for closed in [None, Some(0), Some(2)] {
        let splits = Splits::new(8);
        let source = ScriptedSource::new([Turn::Last(vec![splits.split(STANDARD, 9)])]);
        let log = source.log();
        let mut bench = Bench::open(&[(3, &[SCAN])], &splits, vec![(0, SCAN, source)]);
        bench.install_all();
        let tasks = bench.stages[0].clone();
        if let Some(closed) = closed {
            bench.report(tasks[closed], |queue| queue.closed = true);
        }
        bench.until_closed().await;
        let mut received = Vec::new();
        for (target, task) in tasks.iter().enumerate() {
            let updates = bench.sent_to(*task);
            assert_eq!(updates.len(), usize::from(Some(target) != closed));
            for update in updates {
                assert!(update.sealed);
                received.extend(update.sizes);
            }
        }
        assert_eq!(received, [9]);
        assert_eq!(log.counts(), (1, 1, 1));
        bench.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_windows_take_one_more_batch_and_then_wait_for_dequeues() {
    let splits = Splits::new(8);
    let source = ScriptedSource::new([
        batch(&splits, FULL, 1..=3),
        batch(&splits, FULL, 4..=5),
        Turn::Last(vec![splits.split(STANDARD, 6)]),
    ]);
    let log = source.log();
    let mut bench = Bench::open(&[(3, &[SCAN])], &splits, vec![(0, SCAN, source)]);
    bench.install_all();
    // The first batch left no suffix, so a second one is fetched and held.
    bench.rest(&[1, 1, 1]).await;
    assert_eq!(log.counts(), (2, 0, 0));
    let tasks = bench.stages[0].clone();
    bench.report(tasks[0], dequeued(1));
    bench.rest(&[2, 1, 1]).await;
    assert_eq!(log.counts(), (2, 0, 0));
    // Only the last held split lets the source move again.
    bench.report(tasks[1], dequeued(1));
    bench.rest(&[2, 2, 1]).await;
    assert_eq!(log.counts(), (3, 1, 1));
    // The full targets are sealed too, and the last split waits for room.
    bench.report(tasks[2], dequeued(1));
    bench.rest(&[2, 2, 2]).await;
    assert_eq!(bench.sealed(), [true; 3]);
    bench.until_closed().await;
    bench.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_that_is_not_installed_does_not_stop_the_source() {
    let splits = Splits::new(8);
    let source = ScriptedSource::new([
        batch(&splits, STANDARD, 1..=3),
        Turn::Last((4..=6).map(|id| splits.split(STANDARD, id)).collect()),
    ]);
    let log = source.log();
    let mut bench = Bench::open(&[(3, &[SCAN])], &splits, vec![(0, SCAN, source)]);
    let tasks = bench.stages[0].clone();
    bench.install(tasks[1]);
    bench.install(tasks[2]);
    bench.rest(&[0, 2, 2]).await;
    assert_eq!(log.counts(), (2, 1, 1));
    assert_eq!(bench.sealed(), [false, true, true]);

    bench.install(tasks[0]);
    bench.rest(&[2, 2, 2]).await;
    let updates = bench.sent_to(tasks[0]);
    assert_eq!((updates.len(), updates[0].sealed), (1, true));
    bench.shutdown().await;
}

/// The Worker's own queue, its status codec and the writer agree on what a
/// dequeue frees. Nothing is in flight that could move the rest instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dequeue_reported_by_the_real_queue_frees_its_window() {
    use novarocks_execution::connector::scan_queue::{
        ScheduledSplitFacts, SplitQueue, SplitQueueConfig,
    };
    use novarocks_execution_types::{TaskState, TaskStatus, TaskStatusVersion};
    use novarocks_rpc_codec::{
        FieldPath,
        status::{decode_task_status, encode_task_status},
    };
    struct Item(u64);
    impl ScheduledSplitFacts for Item {
        fn sequence_id(&self) -> u64 {
            self.0
        }
        fn plan_node_id(&self) -> i32 {
            SCAN
        }
        fn retained_size_in_bytes(&self) -> u64 {
            30 << 20
        }
    }
    let splits = Splits::new(8);
    // Three splits of this size fill the byte window.
    let large = |id: u64| splits.split(STANDARD, (30 << 20) + id);
    let source = ScriptedSource::new([
        Turn::Batch((1..=4).map(large).collect()),
        Turn::Last(Vec::new()),
    ]);
    let mut bench = Bench::open(&[(1, &[SCAN])], &splits, vec![(0, SCAN, source)]);
    bench.install_all();
    bench.rest(&[3]).await;

    let task = bench.stages[0][0];
    let queue = SplitQueue::new(SCAN, SplitQueueConfig::default());
    queue
        .offer_splits(SCAN, vec![Item(1), Item(2), Item(3)], false)
        .unwrap();
    let progress = || {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Running,
            None,
            Default::default(),
        )
        .unwrap()
        .with_split_progress(Arc::from([queue.progress(PlanNodeId::new(SCAN).unwrap())]));
        decode_task_status(&encode_task_status(&status), FieldPath::root("status"))
            .unwrap()
            .split_progress()[0]
    };
    let full = progress();
    bench.report(task, |queue| *queue = full);
    bench.rest(&[3]).await;
    let _ = queue.poll();
    let freed = progress();
    bench.report(task, |queue| *queue = freed);
    bench.until_closed().await;
    // What the full window held back leaves before the source is asked again.
    assert_eq!(
        bench.sent_to(task)[1..],
        [
            sent(SCAN, &[4], &[(30 << 20) + 4], false),
            sent(SCAN, &[], &[], true),
        ]
    );
    bench.shutdown().await;
}
