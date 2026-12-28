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

//! Verify failed page boundaries before the temporary coverage reaches the index.
use super::super::scan::scan;
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_view_and_failed_second_page_have_distinct_scopes() {
    let catalog = RestTestCatalog::with_script(
        scripted()
            .on(
                "GET",
                NS,
                Reply::json(200, &json!({"namespaces":[["sales"],["finance"]]})),
            )
            .on_sequence(
                "GET",
                "/v1/namespaces/finance/views",
                vec![
                    Reply::json(200, &json!({"identifiers":[],"next-page-token":"more"})),
                    Reply::status(403),
                ],
            )
            .on(
                "GET",
                "/v1/namespaces/sales/views",
                Reply::json(
                    200,
                    &json!({"identifiers":[{"namespace":["sales"],"name":"b"}]}),
                ),
            )
            .on("GET", "/v1/namespaces/sales/views/b", Reply::status(404)),
    );
    let f = Fixture::new();
    let (name, _) = f.install(&catalog, "ice").await;
    let pin = f.controls.acquire_current(&name).unwrap();
    let coverage = scan(&pin, f.sources.wake.stop_view(), f.metrics.as_ref())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(coverage.failed_namespaces, ["finance".into()].into());
    assert_eq!(
        coverage.failed_views,
        [ConnectorViewIdentity {
            catalog_name: name,
            namespace: "sales".into(),
            view: "b".into()
        }]
        .into()
    );
    assert!(coverage.candidates.is_empty());
    assert_eq!(
        catalog
            .requests_to("GET", "/v1/namespaces/finance/views")
            .len(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_namespace_or_repeated_token_abandons_catalog_before_view_io() {
    for last in [
        json!({"namespaces":[["sales"]]}),
        json!({"namespaces":[],"next-page-token":"page"}),
    ] {
        let catalog = RestTestCatalog::with_script(scripted().on_sequence(
            "GET",
            NS,
            vec![
                Reply::json(
                    200,
                    &json!({"namespaces":[["sales"]],"next-page-token":"page"}),
                ),
                Reply::json(200, &last),
            ],
        ));
        let mut f = Fixture::new();
        let (name, id) = f.install(&catalog, "ice").await;
        f.put(&name, id, "sales", "x");
        assert_eq!(f.next().await, Outcome::Partial);
        assert_eq!(f.schedule.retries().count(), 1);
        assert_eq!(catalog.requests_to("GET", NS).len(), 2);
        assert!(
            catalog
                .requests_to("GET", "/v1/namespaces/sales/views")
                .is_empty()
        );
        assert_eq!(f.sources.index.partition_counts(), [(name, id, 1)]);
    }
}

#[tokio::test(start_paused = true)]
async fn each_page_gets_its_own_deadline_but_an_expired_last_page_cannot_publish() {
    for expire in [false, true] {
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let server = RestTestCatalog::with_script(scripted().on_fn("GET", NS, move |_, i| {
            let (release, gate) = std::sync::mpsc::channel();
            send.send(release).unwrap();
            gate.recv_timeout(Duration::from_secs(10)).unwrap();
            if i == 11 {
                empty()
            } else {
                Reply::json(
                    200,
                    &json!({"namespaces":[],"next-page-token":format!("next-{i}")}),
                )
            }
        }));
        // Keep Tokio from auto-advancing while waiting for loopback sockets.
        let (end, wait) = std::sync::mpsc::channel();
        let clock = tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(30)));
        let mut f = Fixture::new();
        let (name, id) = f.install(&server, "ice").await;
        f.put(&name, id, "sales", "x");
        let mut round = Box::pin(f.next());
        for i in 0..12 {
            let release = tokio::select! {
                reached=receive.recv()=>reached.unwrap(),
                early=&mut round=>panic!("round finished before page {i}: {early:?}"),
            };
            tokio::time::advance(Duration::from_secs(if expire && i == 11 {
                301
            } else {
                26
            }))
            .await;
            release.send(()).unwrap();
        }
        let outcome = round.await;
        assert_eq!(
            outcome,
            if expire {
                Outcome::Partial
            } else {
                Outcome::Complete
            }
        );
        assert_eq!(
            f.sources.index.partition_counts(),
            [(name, id, usize::from(expire))]
        );
        assert_eq!(f.schedule.retries().count(), usize::from(expire));
        end.send(()).unwrap();
        clock.await.unwrap().unwrap();
    }
}
