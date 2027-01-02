// SPDX-License-Identifier: Apache-2.0

//! Drive the private coordinator cursor through the role's real S3 parser.
//! The loopback script counts LISTs independently of the cache's hit flag.
use super::*;
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorControlRuntimeId, ConnectorIdentity,
    OperationIdentity,
};
use novarocks_fs::{
    FsAccessResolver, FsAccessResources, ObjectStoreProviderPool, ObjectStoreProviderPoolOptions,
    TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
};
use novarocks_resource_api::stop::StopSource;
use novarocks_storage_deployment::{S3DeploymentInput, prepare_s3_deployment};
use std::time::{Duration, Instant};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

fn request() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        StopSource::new().view(),
        OperationIdentity::Statement(ConnectorIdentity::new("reader", vec![]).unwrap()),
    )
    .unwrap()
}

fn unfiltered(stop: &FileCancellation) -> DirectoryScan<'_> {
    DirectoryScan { stop, filter: None }
}

async fn fixture(filter: &str) -> (TcpListener, Listing) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut deployment = prepare_s3_deployment(S3DeploymentInput {
        role: ClusterRole::Coordinator,
        enabled: true,
        vended: false,
        rest_signing: false,
        endpoint: Some(&endpoint),
        region: Some("us-east-1"),
        protocol: None,
        path_style_access: Some(true),
        cross_region_access: None,
        auth_type: None,
        iam_role: None,
        role_session_name: None,
        external_id: None,
        sts_endpoint: None,
        sts_region: None,
        access_key: Some("listing"),
        secret_key: Some("test-signing-secret"),
        session_token: None,
        credential_source: None,
        role_name: None,
        ecs_scopes: None,
    })
    .unwrap()
    .unwrap();
    deployment.install_storage().await.unwrap();
    let runtime = tokio::runtime::Handle::current();
    let storage = deployment
        .bind_reads(
            CatalogHandle::new(
                CatalogName::parse("lake").unwrap(),
                CatalogVersion::from_bytes([1; 32]),
            ),
            FsAccessResources::new(
                Arc::new(
                    ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default())
                        .unwrap(),
                ),
                FsAccessResolver::new(),
                Arc::new(TokioFileIoRuntime::new(runtime.clone())),
                TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(TokioFileIoSpawner::new(runtime.clone())),
            ),
        )
        .unwrap();
    let config = crate::properties::Config::parse(
        &BTreeMap::from([
            (
                "hive.metastore.uri".into(),
                "thrift://localhost:9083".into(),
            ),
            (
                "hive.file-status-cache-tables".into(),
                "sales.orders".into(),
            ),
            ("hive.s3-glacier-filter".into(), filter.into()),
        ]),
        true,
    )
    .unwrap();
    let id = ConnectorControlRuntimeId::from_bytes([1; 16]);
    (
        listener,
        Listing {
            file_cache: Arc::new(DirectoryCache::new(id, config.file_cache)),
            client: Arc::new(Metastore::new(id, config.cache, config.client.unwrap())),
            storage: Arc::new(storage),
            settings: config.files,
            slots: tokio::sync::Semaphore::new(config.loaders.catalog_concurrency),
            loaders: config.loaders,
            runtime,
        },
    )
}

struct Response {
    expected: &'static str,
    status: &'static str,
    body: String,
}

impl Response {
    fn page(expected: &'static str, contents: &str, more: bool) -> Self {
        let next = if more {
            "<NextContinuationToken>next</NextContinuationToken>"
        } else {
            ""
        };
        Self {
            expected,
            status: "200 OK",
            body: format!(
                "<ListBucketResult><IsTruncated>{more}</IsTruncated>{contents}{next}</ListBucketResult>"
            ),
        }
    }
}

async fn exercise(listener: TcpListener, script: Vec<Response>, client: impl Future<Output = ()>) {
    let server = async move {
        for response in script {
            let (socket, _) = listener.accept().await.unwrap();
            let mut input = BufReader::new(socket);
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                assert_ne!(input.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                headers.push_str(&line);
            }
            let path = headers.lines().next().unwrap().replace("%2F", "/");
            assert!(
                path.starts_with("GET ") && path.contains(response.expected),
                "{path}"
            );
            if path.contains("list-type=2") {
                assert_eq!(
                    path.contains("continuation-token="),
                    response.expected == "continuation-token=next"
                );
                assert!(
                    headers
                        .to_ascii_lowercase()
                        .contains("x-amz-optional-object-attributes: restorestatus")
                );
            }
            let wire = format!(
                "HTTP/1.1 {}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                response.status,
                response.body.len(),
                response.body
            );
            input.into_inner().write_all(wire.as_bytes()).await.unwrap();
        }
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        futures::future::join(server, client),
    )
    .await
    .expect("directory script timed out");
}

fn object(path: &str, size: usize) -> String {
    format!(
        "<Contents><Key>{path}</Key><Size>{size}</Size><LastModified>2024-01-01T00:00:00Z</LastModified></Contents>"
    )
}

fn projected_table(limit: usize) -> (Table, TupleDomain<String>) {
    let (partitions, exact) = partition::Prepared::deferred_integer(limit);
    let table = Table {
        id: [3; 16],
        source: Some(SchemaTableName::try_new("sales", "orders").unwrap()),
        directory: None,
        file_domains: Default::default(),
        path_filter: None,
        statistics: None,
        metadata_kind: None,
        metadata: None,
        partitions: Some(Arc::new(partitions)),
        recursive: false,
        by_name: true,
        blocked: false,
        splittable: true,
        columns: Vec::new(),
        row_count: "$rows".into(),
    };
    (table, exact)
}

#[tokio::test]
async fn only_exclusions_before_the_detail_batch_reduce_the_scan_count() {
    let (_, mut listing) = fixture("READ_ALL").await;
    listing.loaders.first_batch = 3;
    listing.loaders.max_batch = 3;
    let ctx = request();
    let stop = FileCancellation::from_connector_request(&ctx);
    for (early, limit) in [(true, 2), (false, 3), (false, 2)] {
        let (table, exact) = projected_table(limit);
        let (current, filter) = watch::channel(if early {
            exact.clone()
        } else {
            TupleDomain::all()
        });
        let mut details = table
            .partitions
            .as_ref()
            .unwrap()
            .load(&listing, &ctx, &stop, &table, &filter);
        assert_eq!(details.try_next().await.unwrap().unwrap().name, "p=1");
        // The three names in the original window are already selected.
        // Rechecking before returning p=2 can save its LIST but not its pull.
        current.send_replace(exact);
        let next = details.try_next().await;
        if !early && limit == 2 {
            use novarocks_failure_types::{
                FailureProjection, connector_reason::HIVE_EXCEEDED_PARTITION_LIMIT,
            };
            let Err(error) = next else {
                panic!("the third metadata pull must exceed the partition limit");
            };
            assert_eq!(error.failure_fact().reason(), HIVE_EXCEEDED_PARTITION_LIMIT);
            assert_eq!(
                error.public_failure_detail(),
                Some("Query over table 'sales.orders' can potentially read more than 2 partitions")
            );
        } else {
            assert_eq!(next.unwrap().unwrap().name, "p=3");
            assert!(details.try_next().await.unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn a_filtered_window_does_not_finish_the_scan() {
    use novarocks_connector_types::Domain;
    let (_, mut listing) = fixture("READ_ALL").await;
    listing.loaders.first_batch = 1;
    let (table, _) = projected_table(1);
    let (_, filter) = watch::channel(
        TupleDomain::with_column_domains(BTreeMap::from([(
            "p".into(),
            Domain::single_value(ConnectorValue::Integer(3)).unwrap(),
        )]))
        .unwrap(),
    );
    let ctx = request();
    let stop = FileCancellation::from_connector_request(&ctx);
    let mut details = table
        .partitions
        .as_ref()
        .unwrap()
        .load(&listing, &ctx, &stop, &table, &filter);
    assert_eq!(details.try_next().await.unwrap().unwrap().name, "p=3");
    assert!(details.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn a_late_exclusion_after_three_pulls_skips_the_parked_list() {
    let (_, mut listing) = fixture("READ_ALL").await;
    listing.slots = tokio::sync::Semaphore::new(1);
    let ctx = request();
    let stop = FileCancellation::from_connector_request(&ctx);
    let (table, exact) = projected_table(3);
    let (current, filter) = watch::channel(TupleDomain::all());
    let mut pulled = table
        .partitions
        .as_ref()
        .unwrap()
        .load(&listing, &ctx, &stop, &table, &filter)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(pulled.len(), 3);
    let second = pulled.remove(1);
    assert_eq!(second.name, "p=2");
    let permit = listing.slots.acquire().await.unwrap();
    let mut files = directory(&listing, &ctx, &table, Some(second), false, &stop, &filter);
    let mut next = Box::pin(files.try_next());
    assert!(futures::poll!(&mut next).is_pending());
    current.send_replace(exact);
    drop(permit);
    // No server is running. Resuming must finish synchronously without LIST.
    assert!(matches!(futures::poll!(&mut next), Poll::Ready(Ok(None))));
    assert_eq!(listing.slots.available_permits(), 1);
}

#[test]
fn path_matcher_distinguishes_null_domains_unknown_roots_and_errors() {
    use novarocks_connector_types::{ConnectorValueType, Domain};

    let ctx = request();
    let stop = FileCancellation::from_connector_request(&ctx);
    let path = "s3://one/p//f";
    let domain = |domain| {
        TupleDomain::with_column_domains(BTreeMap::from([("$path".into(), domain)])).unwrap()
    };
    for summary in [
        TupleDomain::none(),
        domain(Domain::only_null(ConnectorValueType::Varchar)),
    ] {
        let filter = PathFilter {
            summary,
            predicate: Some(Arc::new(|_, _, _| panic!("domain rejects first"))),
        };
        assert!(!path_matcher(Some(&filter), &ctx, &stop)(path).unwrap());
    }
    let deadline = ctx.deadline();
    let mixed = PathFilter {
        summary: TupleDomain::all(),
        predicate: Some(Arc::new(move |values, limit, cancelled| {
            assert_eq!(limit, deadline);
            if cancelled() {
                return Err(Error::new(Kind::Cancelled, "stopped path predicate"));
            }
            assert_eq!(values.len(), 1);
            assert_eq!(values["$path"], Some(ConnectorValue::Varchar(path.into())));
            // The other side of the OR still needs a row value.
            Ok(!values.contains_key("amount"))
        })),
    };
    let matches = path_matcher(Some(&mixed), &ctx, &stop);
    assert!(matches(path).unwrap());
    stop.cancel();
    assert_eq!(matches(path).unwrap_err().kind(), Kind::Cancelled);
}

#[tokio::test]
async fn path_filters_see_manifest_targets_without_changing_cached_directories_or_duplicates() {
    use novarocks_connector_types::Domain;

    let (listener, listing) = fixture("READ_ALL").await;
    let body = "s3://one/p//a\ns3://one/p//b\ns3://one/p//a";
    let mut script = Vec::new();
    for first in [true, false] {
        script.push(Response::page(
            "prefix=links/",
            &object("links/ref", body.len()),
            false,
        ));
        script.push(Response {
            expected: "/one/links/ref ",
            status: "200 OK",
            body: body.into(),
        });
        if first {
            let contents = object("p//a", 7) + &object("p//b", 9);
            script.push(Response::page("prefix=p//", &contents, false));
        }
    }
    exercise(listener, script, async {
        let b = Domain::single_value(ConnectorValue::Varchar("s3://one/p//b".into())).unwrap();
        let by_domain = PathFilter {
            summary: TupleDomain::with_column_domains(BTreeMap::from([("$path".into(), b)])).unwrap(),
            predicate: None,
        };
        let by_expression = PathFilter {
            summary: TupleDomain::all(),
            predicate: Some(Arc::new(|values, _, _| {
                Ok(matches!(&values["$path"], Some(ConnectorValue::Varchar(s)) if s.ends_with("/a")))
            })),
        };
        for (filter, expected) in [
            (by_domain, vec![("s3://one/p//b", 9)]),
            (by_expression, vec![("s3://one/p//a", 7), ("s3://one/p//a", 7)]),
        ] {
            let table = Table {
                id: [3; 16],
                source: Some(SchemaTableName::try_new("sales", "orders").unwrap()),
                directory: Some(Directory::Symlink("s3://one/links".into())),
                file_domains: Default::default(),
                path_filter: Some(filter),
                statistics: None,
        metadata_kind: None,
                metadata: None,
                partitions: None,
                recursive: false,
                by_name: true,
                blocked: false,
                splittable: true,
                columns: Vec::new(),
                row_count: "$rows".into(),
            };
            let ctx = request();
            let stop = FileCancellation::from_connector_request(&ctx);
            let (_, current) = watch::channel(TupleDomain::all());
            let mut files = directory(&listing, &ctx, &table, None, false, &stop, &current);
            for (path, size) in expected {
                let mut file = files.try_next().await.unwrap().unwrap();
                let split = file.take(table.id, listing.loaders.splits).unwrap();
                assert!(split.belongs_to(&table));
                assert_eq!(split.path, path);
                assert_eq!(split.size, size);
            }
            assert!(files.try_next().await.unwrap().is_none());
        }
    }).await;
}

#[tokio::test]
async fn a_hit_replays_only_the_archive_filtered_files_across_pages() {
    // Same wire observations as the storage deployment pagination fixture.
    let first = "<Contents><Key>p//first</Key><Size>7</Size><LastModified>2024-01-01T00:00:00.012Z</LastModified><StorageClass>DEEP_ARCHIVE</StorageClass><RestoreStatus><IsRestoreInProgress>true</IsRestoreInProgress></RestoreStatus></Contents>";
    let rest = "<Contents><Key>p/second</Key><Size>11</Size><LastModified>2024-01-01T00:00:01Z</LastModified><StorageClass>GLACIER</StorageClass><RestoreStatus><IsRestoreInProgress>false</IsRestoreInProgress><RestoreExpiryDate>2024-02-01T00:00:00Z</RestoreExpiryDate></RestoreStatus></Contents><Contents><Key>p/third</Key><Size>5</Size><LastModified>2024-01-02T00:00:00Z</LastModified><StorageClass>GLACIER_IR</StorageClass></Contents>";
    for (filter, expected) in [
        (
            "READ_ALL",
            vec![
                ("s3a://one/p//first", 7),
                ("s3a://one/p/second", 11),
                ("s3a://one/p/third", 5),
            ],
        ),
        ("READ_NON_GLACIER", vec![("s3a://one/p/third", 5)]),
        (
            "READ_NON_GLACIER_AND_RESTORED",
            vec![("s3a://one/p/second", 11), ("s3a://one/p/third", 5)],
        ),
    ] {
        let (listener, listing) = fixture(filter).await;
        let script = vec![
            Response::page("prefix=p/", first, true),
            Response::page("continuation-token=next", rest, false),
        ];
        exercise(listener, script, async {
            let table = SchemaTableName::try_new("sales", "orders").unwrap();
            let original = request();
            for (ctx, cached) in [
                (original.clone(), false),
                (original, true),
                (request(), true),
            ] {
                let stop = FileCancellation::from_connector_request(&ctx);
                let listed = files(&listing, &ctx, &table, "s3a://one/p", true, false, unfiltered(&stop))
                    .await
                    .unwrap();
                assert_eq!(listed.cached, cached);
                let actual = listed.entries.try_collect::<Vec<_>>().await.unwrap();
                let names = actual
                    .iter()
                    .map(|s| (s.path.as_str(), s.size))
                    .collect::<Vec<_>>();
                assert_eq!(names, expected);
            }
            let stop = FileCancellation::new();
            stop.cancel();
            assert!(matches!(
                files(&listing, &request(), &table, "s3a://one/p", true, false, unfiltered(&stop)).await,
                Err(error) if error.kind() == Kind::Cancelled
            ));
        })
        .await;
    }
}

#[tokio::test]
async fn a_partial_page_failed_request_or_early_close_never_warms_either_layer() {
    let (listener, listing) = fixture("READ_ALL").await;
    let first = object("p/file", 7);
    let script = vec![
        Response::page("prefix=p/", &first, true),
        Response::page("prefix=p/", &first, true),
        Response::page("prefix=p/", &first, true),
        Response {
            expected: "continuation-token=next",
            status: "403 Forbidden",
            body: String::new(),
        },
        Response::page("prefix=p/", &object("p/file", 11), false),
    ];
    exercise(listener, script, async {
        let table = SchemaTableName::try_new("sales", "orders").unwrap();
        let ctx = request();
        for step in ["drop", "cancel", "failure", "success"] {
            let stop = FileCancellation::from_connector_request(&ctx);
            let mut listed = files(
                &listing,
                &ctx,
                &table,
                "s3://one/p",
                true,
                false,
                unfiltered(&stop),
            )
            .await
            .unwrap();
            assert!(!listed.cached);
            let status = listed.entries.try_next().await.unwrap().unwrap();
            if step == "success" {
                assert_eq!(status.size, 11);
                assert!(listed.entries.try_next().await.unwrap().is_none());
                break;
            }
            assert_eq!(status.size, 7);
            if step == "drop" {
                continue;
            }
            if step == "cancel" {
                stop.cancel();
            }
            assert!(listed.entries.try_next().await.is_err());
        }
    })
    .await;
}

#[tokio::test]
async fn a_late_listing_cannot_replace_the_new_value_or_touch_a_similar_prefix() {
    let (listener, listing) = fixture("READ_ALL").await;
    let script = vec![
        Response::page("prefix=orders/new/", &object("orders/new/f", 100), false),
        Response::page("prefix=orders//new/", &object("orders//new/f", 1), false),
        Response::page("prefix=orders//new/", &object("orders//new/f", 200), false),
    ];
    exercise(listener, script, async {
        let table = SchemaTableName::try_new("sales", "orders").unwrap();
        let raw = "s3://one/orders//new/";
        let other = "s3://one/orders/new/";
        let read = async |root: &str, size: u64, cached: bool| {
            let ctx = request();
            let stop = FileCancellation::from_connector_request(&ctx);
            let listed = files(
                &listing,
                &ctx,
                &table,
                root,
                false,
                false,
                unfiltered(&stop),
            )
            .await
            .unwrap();
            assert_eq!(listed.cached, cached);
            let rows = listed.entries.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].path, format!("{root}f"));
            assert_eq!(rows[0].size, size);
        };
        read(other, 100, false).await;
        let ctx = request();
        let stop = FileCancellation::from_connector_request(&ctx);
        let mut old = files(&listing, &ctx, &table, raw, false, false, unfiltered(&stop))
            .await
            .unwrap();
        assert_eq!(old.entries.try_next().await.unwrap().unwrap().size, 1);
        listing
            .file_cache
            .invalidate_location("sales", "orders", raw);
        read(raw, 200, false).await;
        assert!(old.entries.try_next().await.unwrap().is_none());
        read(raw, 200, true).await;
        read(other, 100, true).await;
    })
    .await;
}

#[tokio::test]
async fn an_oversized_directory_streams_without_publishing_a_prefix() {
    let (listener, mut listing) = fixture("READ_ALL").await;
    let config = crate::properties::Config::parse(
        &BTreeMap::from([
            (
                "hive.metastore.uri".into(),
                "thrift://localhost:9083".into(),
            ),
            ("hive.file-status-cache-tables".into(), "*".into()),
            (
                "hive.file-status-cache.max-retained-size".into(),
                "1kB".into(),
            ),
            (
                "hive.per-transaction-file-status-cache.max-retained-size".into(),
                "1kB".into(),
            ),
        ]),
        true,
    )
    .unwrap();
    listing.file_cache = Arc::new(DirectoryCache::new(
        ConnectorControlRuntimeId::from_bytes([2; 16]),
        config.file_cache,
    ));
    let contents = (0..32)
        .map(|i| object(&format!("p/{i}"), 9))
        .collect::<String>();
    let script = vec![
        Response::page("prefix=p/", &contents, false),
        Response::page("prefix=p/", &contents, false),
    ];
    exercise(listener, script, async {
        let table = SchemaTableName::try_new("sales", "orders").unwrap();
        let ctx = request();
        let stop = FileCancellation::from_connector_request(&ctx);
        for _ in 0..2 {
            let listed = files(
                &listing,
                &ctx,
                &table,
                "s3://one/p",
                true,
                false,
                unfiltered(&stop),
            )
            .await
            .unwrap();
            assert!(!listed.cached);
            assert_eq!(
                listed.entries.try_collect::<Vec<_>>().await.unwrap().len(),
                32
            );
        }
    })
    .await;
}

#[tokio::test]
async fn stale_targets_reload_once_without_reusing_the_manifest_or_mixing_versions() {
    let (listener, listing) = fixture("READ_ALL").await;
    let mut script = vec![];
    for (body, contents) in [
        ("s3://one/p/a", object("p/a", 1)),
        (
            "s3://one/p/b\ns3://one/p/a\ns3://one/p/b",
            object("p/a", 2) + &object("p/b", 3),
        ),
        ("s3://one/p/a\ns3://one/p/c", object("p/c", 4)),
    ] {
        script.push(Response::page(
            "prefix=links/",
            &object("links/ref", body.len()),
            false,
        ));
        script.push(Response {
            expected: "/one/links/ref ",
            status: "200 OK",
            body: body.into(),
        });
        script.push(Response::page("prefix=p/", &contents, false));
    }
    exercise(listener, script, async {
        let table = SchemaTableName::try_new("sales", "orders").unwrap();
        let first = request();
        for (ctx, expected) in [
            (first.clone(), Some(vec![1])),
            (first, Some(vec![3, 2, 3])),
            (request(), None),
        ] {
            let stop = FileCancellation::from_connector_request(&ctx);
            let rows = symlink::files(&listing, &ctx, &table, "s3://one/links", unfiltered(&stop))
                .map_ok(|file| file.size)
                .try_collect::<Vec<_>>()
                .await;
            if let Some(expected) = expected {
                assert_eq!(rows.unwrap(), expected);
            } else {
                assert_eq!(rows.unwrap_err().kind(), Kind::NotFound);
            }
        }
    })
    .await;
}
