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
    let coverage = scan(&pin, f.sources.wake.stop_view(), &f.metrics)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(coverage.failed_namespaces, ["finance".into()].into());
    assert_eq!(
        coverage.failed_views,
        [ConnectorViewIdentity {
            instance_id: name,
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
