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

//! Private custody must survive loss of the observer itself. HTTP can see
//! the gauge but cannot distinguish retention from destroying the captures.

use super::*;
use prometheus::Registry;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

struct Witness(Arc<AtomicBool>);
impl Drop for Witness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn query() -> DetachedQuery {
    DetachedQuery {
        query_id: "original".into(),
        kind: QueryWorkKind::Statement,
        waited: Duration::from_secs(1),
        effects: Default::default(),
    }
}

fn observed(registry: &Registry) -> (i64, u64) {
    let mut current = 0;
    let mut total = 0;
    for family in registry.gather() {
        for sample in family.get_metric() {
            if family.get_name() == "novarocks_detached_work_current" {
                current += sample.get_gauge().get_value() as i64;
            } else {
                total += sample.get_counter().get_value() as u64;
            }
        }
    }
    (current, total)
}

#[tokio::test(start_paused = true)]
async fn awaiting_a_join_counts_once_even_after_a_task_panic() {
    for panic in [false, true] {
        let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let termination = Termination::coordinator(Duration::from_secs(1));
        let registry = Registry::new();
        termination.register(&registry).unwrap();
        let (release, waiting) = tokio::sync::oneshot::channel();
        let task = runtime.spawn(async move {
            waiting.await.unwrap();
            assert!(!panic, "local query panic");
        });
        let reaper = QueryReaper::new(runtime, termination);
        let (finished, done) = tokio::sync::oneshot::channel();
        reaper.continue_cleanup(
            query(),
            Box::pin(async move {
                let result = task.await;
                assert_eq!(result.as_ref().is_err_and(|e| e.is_panic()), panic);
                finished.send(()).unwrap();
                Ok("joined")
            }),
        );
        tokio::task::yield_now().await;
        assert_eq!(observed(&registry), (1, 1));
        release.send(()).unwrap();
        done.await.unwrap();
        assert_eq!(observed(&registry), (0, 1));
    }
}

#[tokio::test(start_paused = true)]
async fn unproven_and_unpolled_originals_survive_observer_drop() {
    let termination = Termination::coordinator(Duration::from_secs(1));
    let registry = Registry::new();
    termination.register(&registry).unwrap();
    let reaper = QueryReaper::new(
        CoordinatorDataRuntime::new(tokio::runtime::Handle::current()),
        termination,
    );
    let dropped = Arc::new(AtomicBool::new(false));
    reaper.retain(query(), Box::new(Witness(dropped.clone())));
    let witness = Witness(dropped.clone());
    let cleanup = Cleanup {
        work: Some(Box::pin(async move {
            drop(witness);
            Ok("returned")
        })),
        retained: reaper.retained.clone(),
    };
    drop(cleanup.run(reaper.observe(query(), DetachReason::Shutdown)));
    drop(reaper);
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(observed(&registry), (2, 2));
}
