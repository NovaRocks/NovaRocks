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
//! What a source stops, waits for and gives back when it ends early.

use super::*;

/// A source with two reads in flight and four manifests waiting.
async fn reading_two_of_six(
    stop: &StopSource,
    jobs: &ManifestJobs,
) -> (ManifestSplitSource, Arc<ReadProbe>) {
    let (table, probe) = data_manifests(6).await;
    probe.hold(0..6);
    let mut source = Opening::with_jobs(jobs).open(&table, &request(stop));
    while probe.active() < 2 {
        assert!(poll(&mut source, &Filter::all_complete()).is_pending());
        settle().await;
    }
    (source, probe)
}

#[tokio::test]
async fn closing_early_ends_the_reads_in_flight_and_starts_no_other() {
    let jobs = jobs(2);
    let stop = StopSource::new();
    let (mut source, probe) = reading_two_of_six(&stop, &jobs).await;
    close(&mut source).await;
    assert_eq!(probe.active(), 0);
    assert_eq!(free_slots(&jobs), 2);
    let after = batch(&mut source, 256, &Filter::all_complete())
        .await
        .unwrap();
    assert!(after.is_empty() && after.no_more_splits());
    close(&mut source).await;
    settle().await;
    assert_eq!(probe.started(), 2);
}

#[tokio::test]
async fn a_filter_that_admits_nothing_ends_the_source() {
    let jobs = jobs(2);
    let stop = StopSource::new();
    let (mut source, probe) = reading_two_of_six(&stop, &jobs).await;
    let nothing = Filter::new(TupleDomain::none(), false);
    let Poll::Ready(Ok(last)) = poll(&mut source, &nothing) else {
        panic!("no result of a running read is needed any more");
    };
    assert!(last.is_empty() && last.no_more_splits());
    close(&mut source).await;
    assert_eq!((probe.started(), probe.active()), (2, 0));
    assert_eq!(free_slots(&jobs), 2);
}

#[tokio::test]
async fn a_cancelled_statement_reads_nothing_more() {
    let jobs = jobs(2);
    let stop = StopSource::new();
    let (mut source, probe) = reading_two_of_six(&stop, &jobs).await;
    let everything = Filter::all_complete();
    let (cancelled, ()) = tokio::join!(batch(&mut source, 256, &everything), async {
        stop.request_stop();
    });
    assert_eq!(cancelled.unwrap_err().kind(), ConnectorErrorKind::Cancelled);
    close(&mut source).await;
    assert_eq!((probe.started(), probe.active()), (2, 0));
    assert_eq!(free_slots(&jobs), 2);
}

#[tokio::test]
async fn a_failed_read_fails_every_later_batch() {
    let jobs = jobs(2);
    let stop = StopSource::new();
    let (mut source, probe) = reading_two_of_six(&stop, &jobs).await;
    probe.fail(1);
    probe.release(1);
    let everything = Filter::all_complete();
    let failure = batch(&mut source, 256, &everything).await.unwrap_err();
    assert!(failure.message().contains("manifest-1"), "{failure:?}");
    let again = batch(&mut source, 256, &everything).await.unwrap_err();
    assert_eq!(again.message(), failure.message());
    assert_eq!(again.kind(), failure.kind());
    close(&mut source).await;
    assert_eq!((probe.started(), probe.active()), (2, 0));
    assert_eq!(free_slots(&jobs), 2);
}

#[tokio::test]
async fn reads_in_flight_finish_and_return_their_slots_without_another_poll() {
    let (table, probe) = data_manifests(2).await;
    probe.hold(0..2);
    let jobs = jobs(2);
    let stop = StopSource::new();
    let mut source = Opening::with_jobs(&jobs).open(&table, &request(&stop));
    let everything = Filter::all_complete();
    while probe.active() < 2 {
        assert!(poll(&mut source, &everything).is_pending());
        settle().await;
    }
    probe.release(0);
    probe.release(1);
    drop(futures::future::join(jobs.claim(), jobs.claim()).await);
    assert_eq!((probe.started(), probe.active()), (2, 0));
    assert_eq!(drain(&mut source, &everything).await, ["data-0", "data-1"]);
    close(&mut source).await;
}

#[test]
fn closing_waits_for_the_thread_that_decodes() {
    // The only blocking thread is busy, so the decode stays queued.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (table, probe) = data_manifests(1).await;
        probe.hold(0..1);
        let jobs = jobs(1);
        let stop = StopSource::new();
        let mut source = Opening::with_jobs(&jobs).open(&table, &request(&stop));
        while probe.active() < 1 {
            assert!(poll(&mut source, &Filter::all_complete()).is_pending());
            settle().await;
        }
        let (release, busy) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || busy.recv().unwrap());
        probe.release(0);
        probe
            .until(|probe| probe.finished.load(Ordering::SeqCst) == 1)
            .await;
        settle().await;
        {
            let mut closing = Box::pin(close(&mut source));
            assert!(futures::poll!(closing.as_mut()).is_pending());
            settle().await;
            assert!(futures::poll!(closing.as_mut()).is_pending());
            assert_eq!(free_slots(&jobs), 0);
            release.send(()).unwrap();
            blocker.await.unwrap();
            closing.await;
        }
        assert_eq!(free_slots(&jobs), 1);
    });
}

#[tokio::test]
async fn admitted_storage_returns_with_the_source_and_its_splits() {
    let (table, _probe) = table_with_deletes().await;
    let backing = Arc::new(std::sync::Mutex::new(MetadataBackingProbe::default()));
    // The context does not keep its admission port alive.
    let port = Arc::new(MetadataProbePort(Arc::clone(&backing)));
    let stop = StopSource::new();
    let context = request(&stop).with_io_admission(port.clone());
    let live = || backing.lock().unwrap().live;

    let jobs = jobs(2);
    let mut source = Opening::with_jobs(&jobs).open(&table, &context);
    let everything = Filter::all_complete();
    let first = batch(&mut source, 1, &everything).await.unwrap();
    assert_eq!(first.splits().len(), 1);
    assert!(live() > 0);
    close(&mut source).await;
    drop(source);
    assert!(live() > 0, "the split keeps its deletes");
    drop(first);
    drop(context);
    assert_eq!(live(), 0);
}
