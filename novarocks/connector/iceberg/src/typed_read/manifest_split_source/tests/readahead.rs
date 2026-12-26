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
//! How far manifest reads run ahead of the splits taken from them.

use super::*;

#[tokio::test]
async fn a_manifest_still_being_read_does_not_hold_back_another() {
    for first in [0, 1] {
        let (table, probe) = data_manifests(2).await;
        probe.hold(0..2);
        let jobs = jobs(2);
        let stop = StopSource::new();
        let mut source = Opening::with_jobs(&jobs).open(&table, &request(&stop));
        let everything = Filter::all_complete();
        let (early, ()) = tokio::join!(batch(&mut source, 256, &everything), async {
            probe.until(|probe| probe.active() == 2).await;
            probe.release(first);
        });
        let early = early.unwrap();
        assert_eq!(paths(&early), [format!("data-{first}")]);
        assert!(!early.no_more_splits());
        assert_eq!(probe.active(), 1);

        probe.release(1 - first);
        let late = batch(&mut source, 256, &everything).await.unwrap();
        assert_eq!(paths(&late), [format!("data-{}", 1 - first)]);
        assert!(late.no_more_splits());
        close(&mut source).await;
    }
}

#[tokio::test]
async fn reading_ahead_pauses_at_the_limit_and_resumes_when_files_are_taken() {
    let (table, probe) = data_manifests(6).await;
    probe.hold(0..6);
    let jobs = jobs(2);
    let stop = StopSource::new();
    let mut source = Opening {
        ready_file_limit: 2,
        ..Opening::with_jobs(&jobs)
    }
    .open(&table, &request(&stop));
    let everything = Filter::all_complete();
    while probe.started() < 2 {
        assert!(poll(&mut source, &everything).is_pending());
        settle().await;
    }
    for manifest in 0..6 {
        probe.release(manifest);
    }
    probe
        .until(|probe| probe.finished.load(Ordering::SeqCst) == 2)
        .await;
    // One slot goes to the source, which waits for it. A second one is free
    // only when both reads have ended.
    drop(jobs.claim().await);
    settle().await;

    // Both files wait and both slots are free, yet nothing starts.
    let first = batch(&mut source, 1, &everything).await.unwrap();
    assert_eq!(first.splits().len(), 1);
    settle().await;
    assert_eq!(probe.started(), 2);
    assert_eq!(free_slots(&jobs), 2);

    let second = batch(&mut source, 1, &everything).await.unwrap();
    assert_eq!(second.splits().len(), 1);
    settle().await;
    assert_eq!(probe.started(), 4);
    assert_eq!(drain(&mut source, &everything).await.len(), 4);
    close(&mut source).await;
}

#[tokio::test]
async fn a_catalog_without_slots_reads_one_manifest_at_a_time() {
    let (table, probe) = data_manifests(5).await;
    let stop = StopSource::new();
    let mut source = Opening {
        jobs: None,
        ..Opening::with_jobs(&jobs(1))
    }
    .open(&table, &request(&stop));
    assert_eq!(drain(&mut source, &Filter::all_complete()).await.len(), 5);
    assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
    close(&mut source).await;
}
