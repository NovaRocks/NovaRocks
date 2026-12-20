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

//! The private generation fixture exposes exact HTTP request targets and
//! shared listing admission, which the public SPI intentionally hides.

use crate::catalog_control::views::tests::{
    listing_request,
    local_refusal::{load_view_value, rest_runtime},
    test_context, view_connector,
};
use crate::rest_protocol::test_server::{Reply, Script, TestServer};
use novarocks_connector_api::connector::{
    ConnectorListNamespacesRequest, ConnectorListTablesRequest, ConnectorListingMode,
    ConnectorListingPageSize, ConnectorMetadata, ConnectorMvInventoryTablePageRequest,
    ConnectorMvStorageReferenceRequest, ConnectorNamespacePageRequest, ConnectorRequestContext,
    ConnectorViewMetadata, ConnectorViewPageRequest,
};
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorMvStorageReferenceSearch, ConnectorTableIdentity,
};
use novarocks_resource_api::stop::StopSource;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

fn small_context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(30),
        StopSource::new().view(),
        64,
        64,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

#[test]
fn mv_reference_inventory_lists_each_exact_parent_and_namespace_once() {
    let mut view = load_view_value();
    view["metadata"]["versions"][0]["storage-table"] =
        json!({"namespace": ["a"], "name": "__novarocks_mv_storage_kept", "catalog": null});
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_sequence(
                "GET",
                "/v1/namespaces",
                vec![
                    Reply::json(200, &json!({"namespaces": [["a"], ["b"]]})),
                    Reply::json(200, &json!({"namespaces": [["b", "nested"]]})),
                ],
            )
            .on(
                "GET",
                "/v1/namespaces/a/views",
                Reply::json(200, &json!({"identifiers": []})),
            )
            .on(
                "GET",
                "/v1/namespaces/b/views",
                Reply::json(200, &json!({"identifiers": []})),
            )
            .on(
                "GET",
                "/v1/namespaces/b%1Fnested/views",
                Reply::json(
                    200,
                    &json!({
                        "identifiers": [{"namespace": ["b", "nested"], "name": "v"}]
                    }),
                ),
            )
            .on(
                "GET",
                "/v1/namespaces/b%1Fnested/views/v",
                Reply::json(200, &view),
            ),
    );
    let (executor, runtime) = rest_runtime(&server);
    let connector = view_connector(runtime);
    let request = listing_request(&connector, small_context());
    let outcome = executor
        .block_on(
            connector.find_mv_storage_reference(ConnectorMvStorageReferenceRequest {
                storage: ConnectorTableIdentity {
                    catalog_name: request.namespace.catalog_name,
                    namespace: Arc::from("a"),
                    table: Arc::from("__novarocks_mv_storage_kept"),
                },
                context: request.context,
            }),
        )
        .unwrap();
    let ConnectorMvStorageReferenceSearch::Referenced {
        namespace, view, ..
    } = outcome
    else {
        panic!("the nested view retains the exact original private table");
    };
    assert_eq!(namespace.as_ref(), [Arc::from("b"), Arc::from("nested")]);
    assert_eq!(view.as_ref(), "v");
    let requests = server.requests_to("GET", "/v1/namespaces");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].query(), None);
    assert_eq!(requests[1].query(), Some("parent=b"));
    for path in [
        "/v1/namespaces/a/views",
        "/v1/namespaces/b/views",
        "/v1/namespaces/b%1Fnested/views",
    ] {
        let views = server.requests_to("GET", path);
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].query(), None);
    }
}

#[test]
fn mv_reference_inventory_requires_closed_and_authorized_pages() {
    for (terminal, expected) in [
        (Reply::json(200, &json!({"identifiers": []})), None),
        (
            Reply::status(403),
            Some(ConnectorErrorKind::PermissionDenied),
        ),
        (
            Reply::json(200, &json!({"identifiers": [], "next-page-token": "next"})),
            Some(ConnectorErrorKind::CorruptData),
        ),
    ] {
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on_sequence(
                    "GET",
                    "/v1/namespaces",
                    vec![
                        Reply::json(200, &json!({"namespaces": [["db"]]})),
                        Reply::json(200, &json!({"namespaces": []})),
                    ],
                )
                .on("GET", "/v1/namespaces/db/views", terminal),
        );
        let (executor, runtime) = rest_runtime(&server);
        let connector = view_connector(runtime);
        let request = listing_request(&connector, test_context());
        let outcome = executor.block_on(connector.find_mv_storage_reference(
            ConnectorMvStorageReferenceRequest {
                storage: ConnectorTableIdentity {
                    catalog_name: request.namespace.catalog_name,
                    namespace: request.namespace.namespace,
                    table: Arc::from("__novarocks_mv_storage_unreferenced"),
                },
                context: request.context,
            },
        ));
        if let Some(kind) = expected {
            assert_eq!(outcome.unwrap_err().kind(), kind);
        } else {
            assert_eq!(
                outcome.unwrap(),
                ConnectorMvStorageReferenceSearch::CompleteNoReference
            );
        }
        assert_eq!(server.count("GET", "/v1/namespaces/db/views"), 1);
    }
}

#[test]
fn mv_reference_inventory_refuses_unclassified_views_and_unresolved_local_aliases() {
    let malformed = json!({"metadata": {"view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385"}});
    for (view, expected) in [
        (malformed, ConnectorErrorKind::CorruptData),
        (
            {
                let mut view = load_view_value();
                view["metadata"]["versions"][0]["storage-table"] = json!({
                    "namespace": ["db"], "name": "__novarocks_mv_storage_target", "catalog": "outside"
                });
                view
            },
            ConnectorErrorKind::Unsupported,
        ),
        (
            {
                let mut view = load_view_value();
                view["metadata"]["versions"][0]["storage-table"] = json!({
                    "namespace": ["DB"], "name": "__novarocks_mv_storage_TARGET"
                });
                view
            },
            ConnectorErrorKind::Unsupported,
        ),
    ] {
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on(
                    "GET",
                    "/v1/namespaces",
                    Reply::json(200, &json!({"namespaces": [["db"]]})),
                )
                .on(
                    "GET",
                    "/v1/namespaces/db/views",
                    Reply::json(
                        200,
                        &json!({
                            "identifiers": [{"namespace": ["db"], "name": "v"}]
                        }),
                    ),
                )
                .on("GET", "/v1/namespaces/db/views/v", Reply::json(200, &view)),
        );
        let (executor, runtime) = rest_runtime(&server);
        let connector = view_connector(runtime);
        let request = listing_request(&connector, test_context());
        let refusal = executor
            .block_on(
                connector.find_mv_storage_reference(ConnectorMvStorageReferenceRequest {
                    storage: ConnectorTableIdentity {
                        catalog_name: request.namespace.catalog_name,
                        namespace: request.namespace.namespace,
                        table: Arc::from("__novarocks_mv_storage_target"),
                    },
                    context: request.context,
                }),
            )
            .unwrap_err();
        assert_eq!(refusal.kind(), expected);
    }
}

#[test]
fn mv_raw_table_inventory_preserves_private_names_and_denied_continuations() {
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_sequence(
                "GET",
                "/v1/namespaces/db/tables",
                vec![
                    Reply::json(
                        200,
                        &json!({
                            "identifiers": [
                                {"namespace": ["db"], "name": "__novarocks_mv_storage_private"},
                                {"namespace": ["db"], "name": "__novarocks_mv_state_private"},
                            ],
                            "next-page-token": "next"
                        }),
                    ),
                    Reply::status(403),
                ],
            ),
    );
    let (executor, runtime) = rest_runtime(&server);
    let connector = view_connector(runtime);
    let request = listing_request(&connector, test_context());
    let listing = ConnectorListTablesRequest {
        namespace: request.namespace,
        page_size: ConnectorListingPageSize::new(2).unwrap(),
        context: request.context,
    };
    let page = executor
        .block_on(
            connector.list_mv_inventory_table_page(ConnectorMvInventoryTablePageRequest {
                listing: listing.clone(),
                mode: ConnectorListingMode::Page(None),
            }),
        )
        .unwrap();
    assert_eq!(
        page.tables
            .iter()
            .map(|table| table.table.as_ref())
            .collect::<Vec<_>>(),
        [
            "__novarocks_mv_storage_private",
            "__novarocks_mv_state_private",
        ]
    );
    let denied = executor
        .block_on(
            connector.list_mv_inventory_table_page(ConnectorMvInventoryTablePageRequest {
                listing,
                mode: ConnectorListingMode::Page(page.next_page_token),
            }),
        )
        .unwrap_err();
    assert_eq!(denied.kind(), ConnectorErrorKind::PermissionDenied);
    assert_eq!(server.count("GET", "/v1/namespaces/db/tables"), 2);
}

#[test]
fn namespace_pages_use_the_original_token_and_validate_before_hiding_internal_names() {
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_sequence(
                "GET",
                "/v1/namespaces",
                vec![
                    Reply::json(
                        200,
                        &json!({"namespaces":[[".hidden"]],"next-page-token":"root +%"}),
                    ),
                    Reply::json(
                        200,
                        &json!({"namespaces":[["Foo +"],["Bar"]],"next-page-token":null}),
                    ),
                    Reply::json(200, &json!({"namespaces":[],"next-page-token":"again"})),
                    Reply::status(403),
                    Reply::json(
                        200,
                        &json!({"namespaces":[[".hidden"],["db"]],"next-page-token":"too many"}),
                    ),
                    Reply::json(200, &json!({"namespaces":[["db"],["db"]]})),
                    Reply::json(200, &json!({"namespaces":[["db","nested"]]})),
                    Reply::json(200, &json!({"namespaces":[],"next-page-token":""})),
                    Reply::json(200, &json!({"namespaces":[],"next-page-token":"again"})),
                ],
            ),
    );
    let (executor, runtime) = rest_runtime(&server);
    let connector = view_connector(runtime);
    let page = |page_token| {
        executor.block_on(
            connector.list_namespace_page(ConnectorNamespacePageRequest {
                listing: ConnectorListNamespacesRequest {
                    catalog_name: connector.descriptor().catalog_name.clone(),
                    context: small_context(),
                    page_size: ConnectorListingPageSize::new(1).unwrap(),
                },
                page_token,
            }),
        )
    };
    let first = page(None).unwrap();
    assert!(first.namespaces.is_empty());
    assert_eq!(first.next_page_token.as_deref(), Some("root +%"));
    let end = page(first.next_page_token).unwrap();
    assert_eq!(
        end.namespaces
            .iter()
            .map(|n| n.namespace.as_ref())
            .collect::<Vec<_>>(),
        ["Foo +", "Bar"]
    );
    assert!(end.next_page_token.is_none());
    let empty = page(None).unwrap();
    assert!(empty.namespaces.is_empty());
    assert_eq!(
        page(empty.next_page_token).unwrap_err().kind(),
        ConnectorErrorKind::PermissionDenied
    );
    for token in [None, None, None, None, Some(Arc::from("again"))] {
        assert_eq!(
            page(token).unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
    }
    let requests = server.requests_to("GET", "/v1/namespaces");
    assert_eq!(requests.len(), 9);
    assert_eq!(requests[0].query(), Some("pageSize=1&pageToken="));
    assert_eq!(
        requests[1].query(),
        Some("pageSize=1&pageToken=root+%2B%25")
    );
    assert_eq!(requests[3].query(), Some("pageSize=1&pageToken=again"));
}

#[test]
fn incomplete_or_ambiguous_inventories_are_refused_without_a_followup_request() {
    let responses = || {
        vec![
            Reply::json(200, &json!({"identifiers":[],"next-page-token":"more"})),
            Reply::json(200, &json!({"identifiers":[],"next-page-token":""})),
            Reply::json(
                200,
                &json!({"identifiers":[{"namespace":["db"],"name":"v"},{"namespace":["db"],"name":"v"}]}),
            ),
            Reply::json(
                200,
                &json!({"identifiers":[{"namespace":["db"],"name":"ok"},{"namespace":["db"],"name":".."}]}),
            ),
            Reply::status(403),
        ]
    };
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on(
                "GET",
                "/v1/namespaces",
                Reply::json(
                    200,
                    &json!({"namespaces":[["db"]],"next-page-token":"next"}),
                ),
            )
            .on_sequence("GET", "/v1/namespaces/db/views", responses())
            .on_sequence("GET", "/v1/namespaces/db/tables", responses()),
    );
    let (executor, runtime) = rest_runtime(&server);
    let connector = view_connector(runtime);
    let listing = listing_request(&connector, small_context());
    let storage = ConnectorTableIdentity {
        catalog_name: listing.namespace.catalog_name.clone(),
        namespace: listing.namespace.namespace.clone(),
        table: "__novarocks_mv_storage_default".into(),
    };
    let outcome = executor.block_on(connector.find_mv_storage_reference(
        ConnectorMvStorageReferenceRequest {
            storage,
            context: test_context(),
        },
    ));
    assert_eq!(outcome.unwrap_err().kind(), ConnectorErrorKind::CorruptData);
    assert_eq!(server.count("GET", "/v1/namespaces"), 1);
    assert_eq!(server.count("GET", "/v1/namespaces/db/views"), 0);
    for kind in [
        ConnectorErrorKind::CorruptData,
        ConnectorErrorKind::CorruptData,
        ConnectorErrorKind::CorruptData,
        ConnectorErrorKind::Unsupported,
        ConnectorErrorKind::PermissionDenied,
    ] {
        let views = executor.block_on(connector.list_view_page(ConnectorViewPageRequest {
            listing: listing.clone(),
            mode: ConnectorListingMode::Complete,
        }));
        assert_eq!(views.unwrap_err().kind(), kind);
        let tables = executor.block_on(connector.list_mv_inventory_table_page(
            ConnectorMvInventoryTablePageRequest {
                listing: ConnectorListTablesRequest {
                    namespace: listing.namespace.clone(),
                    page_size: listing.page_size,
                    context: listing.context.clone(),
                },
                mode: ConnectorListingMode::Complete,
            },
        ));
        assert_eq!(tables.unwrap_err().kind(), kind);
    }
    for path in ["/v1/namespaces/db/tables", "/v1/namespaces/db/views"] {
        let calls = server.requests_to("GET", path);
        assert_eq!(calls.len(), 5);
        assert!(calls.iter().all(|r| r.query().is_none()));
    }
}

#[test]
fn offset_discovery_may_miss_the_last_name_but_complete_inventories_retain_it() {
    for size in [2, 256] {
        let names: Vec<_> = std::iter::once("a".to_owned())
            .chain((1..size).map(|i| format!("b{i}")))
            .chain(std::iter::once("c".to_owned()))
            .collect();
        let deleted = Arc::new(AtomicBool::new(false));
        let mut script = Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on(
                "GET",
                "/v1/namespaces",
                Reply::json(200, &json!({"namespaces":[["db"]]})),
            );
        for path in ["/v1/namespaces/db/tables", "/v1/namespaces/db/views"] {
            let names = names.clone();
            let deleted = Arc::clone(&deleted);
            script = script.on_fn("GET", path, move |req, _| {
                let rows = &names[usize::from(deleted.load(Ordering::SeqCst))..];
                let (rows, next) = match req.query() {
                    None => (rows, None),
                    Some(q) if q == format!("pageSize={size}&pageToken=") => {
                        (&rows[..size], (rows.len() > size).then(|| size.to_string()))
                    }
                    Some(q) if q == format!("pageSize={size}&pageToken={size}") => {
                        (&rows[size..], None)
                    }
                    _ => return Reply::status(400),
                };
                let ids: Vec<_> = rows
                    .iter()
                    .map(|name| json!({"namespace":["db"],"name":name}))
                    .collect();
                Reply::json(200, &json!({"identifiers":ids,"next-page-token":next}))
            });
        }
        let mut reference = load_view_value();
        reference["metadata"]["versions"][0]["storage-table"] =
            json!({"namespace":["db"],"name":"kept","catalog":null});
        let removed = Arc::clone(&deleted);
        let server = TestServer::start(
            script
                .on(
                    "GET",
                    "/v1/namespaces/db/views/c",
                    Reply::json(200, &reference),
                )
                .otherwise(move |req| {
                    if req.method != "GET" || !req.path().starts_with("/v1/namespaces/db/views/") {
                        return Reply::status(400);
                    }
                    if req.path().ends_with("/a") {
                        removed.store(true, Ordering::SeqCst);
                    }
                    Reply::json(200, &load_view_value())
                }),
        );
        let (executor, runtime) = rest_runtime(&server);
        let connector = view_connector(runtime);
        let mut listing = listing_request(&connector, small_context());
        listing.page_size = ConnectorListingPageSize::new(size).unwrap();
        for tables in [true, false] {
            let read = |mode| -> (Vec<String>, Option<Arc<str>>) {
                if tables {
                    let page = executor
                        .block_on(connector.list_mv_inventory_table_page(
                            ConnectorMvInventoryTablePageRequest {
                                listing: ConnectorListTablesRequest {
                                    namespace: listing.namespace.clone(),
                                    page_size: listing.page_size,
                                    context: small_context(),
                                },
                                mode,
                            },
                        ))
                        .unwrap();
                    (
                        page.tables
                            .into_iter()
                            .map(|t| t.table.to_string())
                            .collect(),
                        page.next_page_token,
                    )
                } else {
                    let page = executor
                        .block_on(connector.list_view_page(ConnectorViewPageRequest {
                            listing: listing.clone(),
                            mode,
                        }))
                        .unwrap();
                    (
                        page.views.into_iter().map(|v| v.view.to_string()).collect(),
                        page.next_page_token,
                    )
                }
            };
            deleted.store(false, Ordering::SeqCst);
            let (first, token) = read(ConnectorListingMode::Page(None));
            assert_eq!(first, names[..size]);
            assert!(token.is_some());
            deleted.store(true, Ordering::SeqCst);
            assert_eq!(read(ConnectorListingMode::Page(token)), (Vec::new(), None));
            assert_eq!(
                read(ConnectorListingMode::Page(None)),
                (names[1..].to_vec(), None)
            );
            deleted.store(false, Ordering::SeqCst);
            let (all, token) = read(ConnectorListingMode::Complete);
            assert_eq!(all.first().unwrap(), "a");
            deleted.store(true, Ordering::SeqCst);
            assert!(token.is_none());
            assert_eq!(all, names);
        }
        deleted.store(false, Ordering::SeqCst);
        let found = executor
            .block_on(
                connector.find_mv_storage_reference(ConnectorMvStorageReferenceRequest {
                    storage: ConnectorTableIdentity {
                        catalog_name: listing.namespace.catalog_name,
                        namespace: listing.namespace.namespace,
                        table: "kept".into(),
                    },
                    context: small_context(),
                }),
            )
            .unwrap();
        assert!(
            matches!(found, ConnectorMvStorageReferenceSearch::Referenced { view, .. } if view.as_ref() == "c")
        );
        assert!(deleted.load(Ordering::SeqCst));
        assert_eq!(server.count("GET", "/v1/namespaces/db/views/c"), 1);
        assert!(server.requests().iter().all(|r| r.method == "GET"));
    }
}

#[test]
fn complete_namespace_inventory_keeps_the_only_reference_in_the_last_namespace() {
    let removed = Arc::new(AtomicBool::new(false));
    let saw_a = Arc::clone(&removed);
    let mut document = load_view_value();
    document["metadata"]["versions"][0]["storage-table"] =
        json!({"namespace":["db"],"name":"kept","catalog":null});
    let deleted = Arc::clone(&removed);
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_fn("GET", "/v1/namespaces", move |request, _| {
                if request.query().is_some() {
                    return Reply::status(400);
                }
                let start = usize::from(deleted.load(Ordering::SeqCst));
                let namespaces = (start..=256)
                    .map(|i| [format!("ns{i}")])
                    .collect::<Vec<_>>();
                Reply::json(200, &json!({"namespaces":namespaces}))
            })
            .on(
                "GET",
                "/v1/namespaces/ns256/views",
                Reply::json(
                    200,
                    &json!({"identifiers":[{"namespace":["ns256"],"name":"last"}]}),
                ),
            )
            .on(
                "GET",
                "/v1/namespaces/ns256/views/last",
                Reply::json(200, &document),
            )
            .otherwise(move |request| {
                if request.path() == "/v1/namespaces/ns0/views" {
                    saw_a.store(true, Ordering::SeqCst);
                }
                if request.method == "GET"
                    && request.path().ends_with("/views")
                    && request.query().is_none()
                {
                    return Reply::json(200, &json!({"identifiers":[]}));
                }
                Reply::status(400)
            }),
    );
    let (executor, runtime) = rest_runtime(&server);
    let connector = view_connector(runtime);
    let found = executor
        .block_on(
            connector.find_mv_storage_reference(ConnectorMvStorageReferenceRequest {
                storage: ConnectorTableIdentity {
                    catalog_name: connector.descriptor().catalog_name.clone(),
                    namespace: "db".into(),
                    table: "kept".into(),
                },
                context: small_context(),
            }),
        )
        .unwrap();
    assert!(
        matches!(found, ConnectorMvStorageReferenceSearch::Referenced {namespace, view, ..} if namespace[0].as_ref() == "ns256" && view.as_ref() == "last")
    );
    assert!(removed.load(Ordering::SeqCst));
    assert_eq!(server.count("GET", "/v1/namespaces"), 1);
    assert_eq!(
        server
            .requests()
            .iter()
            .filter(|r| r.path().ends_with("/views"))
            .count(),
        257
    );
    assert!(server.requests().iter().all(|r| r.method == "GET"));
}

#[tokio::test(start_paused = true)]
async fn listing_admission_distinguishes_per_page_and_original_deadlines() {
    use crate::catalog::listing_admission::ListingAdmission;
    use std::time::Duration;
    use tokio::time::{Instant, sleep};
    let admission = ListingAdmission::default();
    let slots = admission.available_positions();
    let stop = StopSource::new();
    let request = || {
        ConnectorRequestContext::try_new(
            (Instant::now() + Duration::from_secs(300)).into_std(),
            stop.view(),
            64,
            64,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    };
    let page = || async {
        sleep(Duration::from_secs(26)).await;
        Ok(())
    };
    let start = Instant::now();
    for _ in 0..12 {
        admission.run(&request(), page()).await.unwrap();
        assert_eq!(admission.available_positions(), slots);
    }
    assert!(start.elapsed() >= Duration::from_secs(312));
    let original = request();
    let mut completed = 0;
    let expired = admission
        .run(&original, async {
            for _ in 0..12 {
                page().await?;
                completed += 1;
            }
            Ok(())
        })
        .await
        .unwrap_err();
    assert_eq!(expired.kind(), ConnectorErrorKind::DeadlineExceeded);
    assert_eq!(completed, 11);
    assert_eq!(admission.available_positions(), slots);
    let context = request();
    let mut pending = std::pin::pin!(admission.run(&context, page()));
    assert!(futures::poll!(&mut pending).is_pending());
    assert_eq!(admission.available_positions(), slots - 1);
    stop.request_stop();
    assert_eq!(
        pending.await.unwrap_err().kind(),
        ConnectorErrorKind::Cancelled
    );
    let mut entered = false;
    let after_stop = admission
        .run(&request(), async {
            entered = true;
            Ok(())
        })
        .await;
    assert_eq!(
        after_stop.unwrap_err().kind(),
        ConnectorErrorKind::Cancelled
    );
    assert!(!entered);
    assert_eq!(admission.available_positions(), slots);
}
