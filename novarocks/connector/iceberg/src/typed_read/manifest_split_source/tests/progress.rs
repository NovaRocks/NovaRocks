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
//! When a waiting source runs again, and how waiting differs from the end.

use super::*;

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn manifests_without_a_matching_file_give_way_between_polls() {
    const MANIFESTS: usize = JOBS_PER_POLL * 2 + 1;
    let (table, probe) = regions(&vec!["a"; MANIFESTS]).await;
    probe.hold(0..MANIFESTS);
    let jobs = jobs(MANIFESTS);
    let stop = StopSource::new();
    let mut source = Opening {
        predicate: region_is(&table, &["b"]),
        ..Opening::with_jobs(&jobs)
    }
    .open(&table, &request(&stop));
    let everything = Filter::all_complete();
    while probe.started() < MANIFESTS {
        assert!(poll(&mut source, &everything).is_pending());
        settle().await;
    }
    // Every job ends before the source looks at any of them.
    for manifest in 0..MANIFESTS {
        probe.release(manifest);
    }
    // Decode returns its slot before the async job publishes its result.
    // Requeue those exact results and wait for every join to be observable
    // before measuring the poll budget, independent of blocking-pool timing.
    let completed = std::mem::take(&mut source.running).join_all().await;
    assert_eq!(completed.len(), MANIFESTS);
    let handles: Vec<_> = completed
        .into_iter()
        .map(|result| source.running.spawn(std::future::ready(result)))
        .collect();
    while handles.iter().any(|task| !task.is_finished()) {
        tokio::task::yield_now().await;
    }

    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    for poll in 1..=2 {
        tokio::task::yield_now().await;
        assert!(
            source
                .poll_next_batch(&mut cx, 256, &everything)
                .is_pending()
        );
        assert_eq!(wakes.0.load(Ordering::SeqCst), poll);
    }
    tokio::task::yield_now().await;
    let Poll::Ready(Ok(last)) = source.poll_next_batch(&mut cx, 256, &everything) else {
        panic!("the last manifest ended before this poll");
    };
    assert!(last.is_empty() && last.no_more_splits());
    close(&mut source).await;
}

#[tokio::test]
async fn a_slot_returned_by_another_statement_wakes_the_source() {
    let (table, probe) = data_manifests(2).await;
    let jobs = jobs(1);
    let taken = jobs.claim().await;
    let stop = StopSource::new();
    let mut source = Opening::with_jobs(&jobs).open(&table, &request(&stop));
    let everything = Filter::all_complete();
    let (all, ()) = tokio::join!(drain(&mut source, &everything), async {
        settle().await;
        assert_eq!(probe.started(), 0);
        drop(taken);
    });
    assert_eq!(all, ["data-0", "data-1"]);
    close(&mut source).await;
}

#[tokio::test]
async fn a_source_that_returned_a_batch_leaves_the_queue_for_slots() {
    let (table, probe) = data_manifests(3).await;
    probe.hold(0..3);
    let jobs = jobs(1);
    let stop = StopSource::new();
    let mut source = Opening::with_jobs(&jobs).open(&table, &request(&stop));
    let everything = Filter::all_complete();
    let (first, ()) = tokio::join!(batch(&mut source, 256, &everything), async {
        probe.until(|probe| probe.active() == 1).await;
        probe.release(0);
    });
    assert_eq!(paths(&first.unwrap()), ["data-0"]);
    // The second read ends while nobody polls the source.
    probe.release(1);
    probe
        .until(|probe| probe.finished.load(Ordering::SeqCst) == 2)
        .await;
    drop(jobs.claim().await);
    settle().await;
    assert_eq!(probe.started(), 2);
    assert_eq!(free_slots(&jobs), 1);

    probe.release(2);
    assert_eq!(drain(&mut source, &everything).await, ["data-1", "data-2"]);
    close(&mut source).await;
}

#[tokio::test]
async fn pruning_the_files_that_held_back_a_read_starts_it() {
    let (table, _probe) = regions(&["a", "a", "a"]).await;
    let jobs = jobs(1);
    let stop = StopSource::new();
    let mut source = Opening {
        ready_file_limit: 1,
        dynamic_filter_columns: BTreeSet::from([region(&table)]),
        ..Opening::with_jobs(&jobs)
    }
    .open(&table, &request(&stop));
    // The selection has to run before the filter arrives.
    assert!(poll(&mut source, &Filter::all_complete()).is_pending());
    settle().await;
    let filter = Filter::new(region_is(&table, &["b"]), true);
    let drained = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        drain(&mut source, &filter),
    );
    assert!(
        drained
            .await
            .expect("the source runs to its end")
            .is_empty()
    );
    assert_eq!(source.profile_snapshot().files_pruned, 3);
    close(&mut source).await;
}

#[tokio::test]
async fn an_empty_snapshot_ends_with_an_empty_last_batch() {
    let (table, _probe) = data_manifests(0).await;
    let stop = StopSource::new();
    let mut source = Opening::with_jobs(&jobs(1)).open(&table, &request(&stop));
    let everything = Filter::all_complete();
    assert!(poll(&mut source, &everything).is_pending());
    assert!(!source.is_finished());
    let last = batch(&mut source, 256, &everything).await.unwrap();
    assert!(last.is_empty() && last.no_more_splits());
    assert!(source.is_finished());
    close(&mut source).await;
}
