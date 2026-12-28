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

//! Drive exact admission, retirement and retry decisions on real REST pins.
use super::*;
use futures::FutureExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forbidden_catalog_backs_off_while_healthy_catalog_publishes_and_success_clears_retry() {
    let a = RestTestCatalog::with_script(scripted().on_sequence(
        "GET",
        NS,
        vec![Reply::status(403), empty()],
    ));
    let b = RestTestCatalog::with_script(scripted().on("GET", NS, empty()));
    let mut f = Fixture::new();
    let (name, id) = f.install(&a, "alpha").await;
    let (other, healthy) = f.install(&b, "beta").await;
    f.put(&name, id, "sales", "a");
    f.put(&other, healthy, "sales", "b");
    assert_eq!(f.next().await, Outcome::Partial);
    assert_eq!(
        f.schedule.retries().cloned().collect::<Vec<_>>(),
        [(name.clone(), id)]
    );
    let counts = f.sources.index.partition_counts();
    assert!(counts.contains(&(name.clone(), id, 1)) && counts.contains(&(other, healthy, 0)));
    assert_eq!(f.next().await, Outcome::Complete);
    assert_eq!(f.schedule.retries().count(), 0);
    assert_eq!(a.requests_to("GET", NS).len(), 2);
    assert_eq!(b.requests_to("GET", NS).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_with_identical_handle_consumes_one_more_batch_after_discard() {
    let server = RestTestCatalog::with_script(scripted().on("GET", NS, empty()));
    let mut f = Fixture::new();
    let (name, old) = f.install(&server, "ice").await;
    assert_eq!(f.next().await, Outcome::Complete);
    f.put(&name, old, "sales", "x");
    novarocks_catalog::test_support::retire_current(&f.controls, &name).unwrap();
    let (_, next) = f.install(&server, "ice").await;
    assert_ne!(old, next);
    f.sources.wake.request(name.clone());
    assert_eq!(f.next().await, Outcome::Partial);
    assert!(f.sources.index.partition_counts().is_empty());
    assert_eq!(f.next().await, Outcome::Complete);
    assert_eq!(
        f.sources.index.partition_counts(),
        [(name.clone(), next, 0)]
    );
    assert!(f.schedule.next(&f.sources.wake).now_or_never().is_none());
    assert_eq!(server.requests_to("GET", NS).len(), 3);
    f.put(&name, next, "sales", "y");
    f.application.0.lock().unwrap().remove(&name);
    f.sources.wake.request(name.clone());
    assert_eq!(f.next().await, Outcome::Partial);
    assert_eq!(
        f.sources.index.partition_counts(),
        [(name.clone(), next, 1)]
    );
    f.desired.lock().unwrap().clear();
    f.sources.wake.request(name);
    assert_eq!(f.next().await, Outcome::Complete);
    assert!(f.sources.index.partition_counts().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unusable_inventory_abandons_the_round_and_static_skip_never_opens_a_retry() {
    let server = RestTestCatalog::with_script(Script::new().on(
        "GET",
        "/v1/config",
        Reply::config(&[], &[], Some(&["GET /v1/{prefix}/namespaces"])),
    ));
    let mut f = Fixture::new();
    let (name, id) = f.install(&server, "ice").await;
    f.put(&name, id, "sales", "x");
    assert_eq!(f.next().await, Outcome::Complete);
    assert_eq!(server.requests_to("GET", NS).len(), 0);
    assert_eq!(f.schedule.retries().count(), 0);
    f.sources.desired = Arc::new(|| Err("inventory unavailable".into()));
    f.sources.wake.request(name.clone());
    let batch = f.schedule.next(&f.sources.wake).await.unwrap();
    assert!(
        f.sources
            .reconcile(&batch, &f.schedule, f.metrics.as_ref())
            .await
            .is_err()
    );
    assert_eq!(f.sources.index.partition_counts(), [(name, id, 1)]);
    assert!(f.schedule.next(&f.sources.wake).now_or_never().is_none());
}
