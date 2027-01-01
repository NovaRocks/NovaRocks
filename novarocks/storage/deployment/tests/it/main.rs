// SPDX-License-Identifier: Apache-2.0

use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion};
use novarocks_fs::{
    FileCancellation, FileErrorKind, FileIdentity, FileReadRange, FsAccessResolver,
    FsAccessResources, ObjectStoreProviderPool, ObjectStoreProviderPoolOptions, TokioFileIoRuntime,
    TokioFileIoSpawner, TokioRefreshExecutor,
};
use novarocks_resource_api::stop::StopSource;
use novarocks_storage_deployment::{RoleStorage, S3DeploymentInput, prepare_s3_deployment};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

fn request() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

fn resources() -> FsAccessResources {
    let handle = tokio::runtime::Handle::current();
    FsAccessResources::new(
        Arc::new(ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default()).unwrap()),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(handle.clone())),
        TokioRefreshExecutor::shared(handle.clone()),
        Arc::new(TokioFileIoSpawner::new(handle)),
    )
}

async fn install(
    resources: &FsAccessResources,
    role: ClusterRole,
    endpoint: &str,
    key: &str,
) -> RoleStorage {
    install_protocol(resources, role, endpoint, key, None).await
}

async fn install_protocol(
    resources: &FsAccessResources,
    role: ClusterRole,
    endpoint: &str,
    key: &str,
    protocol: Option<&str>,
) -> RoleStorage {
    let mut deployment = prepare_s3_deployment(S3DeploymentInput {
        role,
        enabled: true,
        vended: false,
        rest_signing: false,
        endpoint: Some(endpoint),
        region: Some("us-east-1"),
        protocol,
        path_style_access: Some(true),
        cross_region_access: Some(protocol.is_none()),
        auth_type: None,
        iam_role: None,
        role_session_name: None,
        external_id: None,
        sts_endpoint: None,
        sts_region: None,
        access_key: Some(key),
        secret_key: Some("test-signing-secret"),
        session_token: None,
        credential_source: None,
        role_name: None,
        ecs_scopes: None,
    })
    .unwrap()
    .unwrap();
    deployment.install_storage().await.unwrap();
    deployment
        .bind_reads(
            CatalogHandle::new(
                CatalogName::parse("lake").unwrap(),
                CatalogVersion::from_bytes([1; 32]),
            ),
            resources.clone(),
        )
        .unwrap()
}

async fn receive(listener: &TcpListener) -> (TcpStream, String) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut input = BufReader::new(stream);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        assert!(input.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line);
    }
    (input.into_inner(), headers)
}
async fn reply(mut stream: TcpStream, status: &str, headers: &str, body: &str) {
    let message = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(message.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn same_public_catalog_keeps_each_installation_and_signs_again_only_for_the_bucket_region() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = async move {
        for (key, region, bucket, status) in [
            ("coordinator", "us-east-1", "one", 301),
            ("coordinator", "eu-west-1", "one", 206),
            ("worker", "us-east-1", "one", 403),
            ("reinstalled", "us-east-1", "one", 206),
            ("worker", "us-east-1", "two", 206),
        ] {
            let (socket, request) = receive(&listener).await;
            assert!(request.starts_with(&format!("GET /{bucket}/data HTTP/")));
            assert!(request.contains(&format!("Credential={key}/")));
            assert!(request.contains(&format!("/{region}/s3/aws4_request")));
            assert!(request.to_ascii_lowercase().contains("range: bytes=1-3"));
            match status {
                301 => {
                    reply(
                        socket,
                        "301 Moved Permanently",
                        "x-amz-bucket-region: eu-west-1\r\n",
                        "",
                    )
                    .await
                }
                403 => {
                    reply(
                        socket,
                        "403 Forbidden",
                        "x-amz-bucket-region: eu-west-1\r\n",
                        "<Error><Code>AccessDenied</Code></Error>",
                    )
                    .await
                }
                _ => {
                    reply(
                        socket,
                        "206 Partial Content",
                        "Content-Range: bytes 1-3/5\r\n",
                        "200",
                    )
                    .await
                }
            }
        }
    };
    let client = async {
        let shared = resources();
        let fe = install(&shared, ClusterRole::Coordinator, &endpoint, "coordinator").await;
        let be = install(&shared, ClusterRole::Worker, &endpoint, "worker").await;
        let next = install(&shared, ClusterRole::Worker, &endpoint, "reinstalled").await;
        let req = request();
        let cancel = FileCancellation::from_connector_request(&req);
        for (storage, bucket, denied) in [
            (&fe, "one", false),
            (&be, "one", true),
            (&next, "one", false),
            (&be, "two", false),
        ] {
            let file = storage
                .open(
                    &req,
                    FileIdentity::new(format!("s3://{bucket}/data"), 5, None),
                    &cancel,
                )
                .await
                .unwrap();
            let read = file
                .read(FileReadRange::bounded(1, 3).unwrap(), &cancel)
                .await;
            if denied {
                assert_eq!(read.unwrap_err().kind(), FileErrorKind::Permission);
            } else {
                assert_eq!(&read.unwrap()[..], b"200");
            }
        }
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        futures::future::join(server, client),
    )
    .await
    .expect("storage fixture timed out");
}

use futures::{StreamExt, TryStreamExt};

fn page(keys: &[&str], token: Option<&str>) -> String {
    let entries = keys
        .iter()
        .map(|key| format!("<Contents><Key>{key}</Key><Size>3</Size></Contents>"))
        .collect::<String>();
    let next = token
        .map(|v| format!("<NextContinuationToken>{v}</NextContinuationToken>"))
        .unwrap_or_default();
    format!(
        "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>{}</IsTruncated>{entries}{next}</ListBucketResult>",
        token.is_some()
    )
}

#[tokio::test]
async fn listing_and_reopening_use_the_same_unmodified_object_keys() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = async move {
        let (socket, headers) = receive(&listener).await;
        assert!(headers.starts_with("GET /one?"));
        assert!(!headers.contains("prefix="));
        assert!(headers.contains("encoding-type=url"));
        reply(
            socket,
            "200 OK",
            "",
            &page(&["orders//new/f", "orders/new/f"], Some("one+two==")),
        )
        .await;
        let (socket, headers) = receive(&listener).await;
        assert!(headers.contains("continuation-token=one%2Btwo%3D%3D"));
        assert!(!headers.contains("prefix="));
        reply(
            socket,
            "200 OK",
            "",
            &page(&["/extra", "%20space%20", "a%252Fb"], None),
        )
        .await;
        for (path, value) in [
            ("orders//new/f", "200"),
            ("orders/new/f", "100"),
            ("/extra", "300"),
            ("%20space%20", "400"),
            ("a%252Fb", "500"),
        ] {
            let (socket, headers) = receive(&listener).await;
            assert!(headers.starts_with(&format!("GET /one/{path} HTTP/")));
            reply(
                socket,
                "206 Partial Content",
                "Content-Range: bytes 0-2/3\r\n",
                value,
            )
            .await;
        }
        for prefix in ["orders//", "orders/new/", "/extra/"] {
            let (socket, headers) = receive(&listener).await;
            assert!(
                headers.contains(&format!("prefix={}", prefix.replace('/', "%2F")))
                    || headers.contains(&format!("prefix={prefix} "))
            );
            assert!(!headers.contains("continuation-token"));
            reply(socket, "200 OK", "", &page(&[], None)).await;
        }
    };
    let client = async {
        let storage = install(&resources(), ClusterRole::Worker, &endpoint, "reader").await;
        let req = request();
        let cancel = FileCancellation::from_connector_request(&req);
        for location in [
            "s3://one",
            "s3://one/",
            "s3://one/dir/../oops",
            "s3://one/./oops",
        ] {
            assert!(
                storage
                    .open(&req, FileIdentity::new(location, 0, None), &cancel)
                    .await
                    .is_err()
            );
        }
        let entries = storage
            .list(&req, "s3a://one/", true, &cancel)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(entries.len(), 5);
        for (entry, (key, amount)) in entries.iter().zip([
            ("orders//new/f", "200"),
            ("orders/new/f", "100"),
            ("/extra", "300"),
            (" space ", "400"),
            ("a%2Fb", "500"),
        ]) {
            assert_eq!(entry.location(), format!("s3a://one/{key}"));
            let file = storage
                .open(
                    &req,
                    FileIdentity::new(entry.location(), entry.size(), None),
                    &cancel,
                )
                .await
                .unwrap();
            let data = file
                .read(FileReadRange::bounded(0, 3).unwrap(), &cancel)
                .await
                .unwrap();
            assert_eq!(&data[..], amount.as_bytes());
        }
        for prefix in ["orders//", "orders/new", "/extra"] {
            let mut listing = storage
                .list(&req, &format!("s3://one/{prefix}"), true, &cancel)
                .await
                .unwrap();
            assert!(listing.next().await.is_none());
        }
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        futures::future::join(server, client),
    )
    .await
    .expect("storage fixture timed out");
}

#[tokio::test]
async fn cancellation_prevents_next_page_and_page_errors_never_complete_the_listing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = async move {
        for name in ["stop", "deny", "repeat"] {
            let (socket, headers) = receive(&listener).await;
            assert!(headers.contains(&format!("prefix={name}")));
            assert!(!headers.contains("continuation-token"));
            reply(
                socket,
                "200 OK",
                "",
                &page(&[&format!("{name}/data")], Some(name)),
            )
            .await;
            if name == "stop" {
                continue;
            }
            let (socket, headers) = receive(&listener).await;
            assert!(headers.contains(&format!("continuation-token={name}")));
            if name == "deny" {
                reply(socket, "403 Forbidden", "", "").await;
            } else {
                reply(socket, "200 OK", "", &page(&[], Some(name))).await;
            }
        }
    };
    let client = async {
        let storage = install(&resources(), ClusterRole::Coordinator, &endpoint, "listing").await;
        let req = request();
        for name in ["stop", "deny", "repeat"] {
            let cancel = FileCancellation::from_connector_request(&req);
            let mut files = storage
                .list(&req, &format!("s3://one/{name}"), true, &cancel)
                .await
                .unwrap();
            assert_eq!(
                files.try_next().await.unwrap().unwrap().location(),
                format!("s3://one/{name}/data")
            );
            if name == "stop" {
                cancel.cancel();
            }
            let error = files.try_next().await.unwrap_err();
            match name {
                "deny" => assert_eq!(error.kind(), FileErrorKind::Permission),
                "stop" => assert_eq!(error.kind(), FileErrorKind::Cancelled),
                _ => assert!(error.to_string().contains("list objects")),
            }
            assert!(files.next().await.is_none());
        }
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        futures::future::join(server, client),
    )
    .await
    .expect("storage fixture timed out");
}

#[test]
fn installed_ecs_provider_survives_clones_but_not_a_role_reinstall() {
    use novarocks_fs::{AliyunEcsRamRoleConfig, EcsStorageIdentity};
    let role =
        AliyunEcsRamRoleConfig::try_new("worker", vec!["s3://bucket/table/".into()]).unwrap();
    let original = EcsStorageIdentity::new(role.clone());
    assert_eq!(original, original.clone());
    assert_ne!(original, EcsStorageIdentity::new(role));
}

#[tokio::test]
async fn archive_status_follows_each_listed_s3_object_across_pages_only() {
    use novarocks_fs::S3Archive::{DeepArchive, Glacier};
    for protocol in [None, Some("oss")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let storage = install_protocol(
            &resources(),
            ClusterRole::Coordinator,
            &endpoint,
            "listing",
            protocol,
        )
        .await;
        let server = async move {
            for (index, contents) in [
                "<Contents><Key>p//first</Key><Size>7</Size><LastModified>2024-01-01T00:00:00.012Z</LastModified><StorageClass>DEEP_ARCHIVE</StorageClass><RestoreStatus><IsRestoreInProgress>true</IsRestoreInProgress></RestoreStatus></Contents>",
                "<Contents><Key>p/second</Key><Size>11</Size><LastModified>2024-01-01T00:00:01Z</LastModified><StorageClass>GLACIER</StorageClass><RestoreStatus><IsRestoreInProgress>false</IsRestoreInProgress><RestoreExpiryDate>2024-02-01T00:00:00Z</RestoreExpiryDate></RestoreStatus></Contents><Contents><Key>p/third</Key><Size>5</Size><LastModified>2024-01-02T00:00:00Z</LastModified><StorageClass>GLACIER_IR</StorageClass></Contents>",
            ].into_iter().enumerate() {
                let (socket, headers) = receive(&listener).await;
                assert_eq!(headers.contains("continuation-token=next"), index==1);
                assert_eq!(headers.to_ascii_lowercase().contains("x-amz-optional-object-attributes: restorestatus"),protocol.is_none());
                if protocol.is_none(){
                    assert!(headers.lines().any(|line|line.to_ascii_lowercase().starts_with("authorization:")&&line.contains("x-amz-optional-object-attributes")));
                }
                let next=if index==0 {"<NextContinuationToken>next</NextContinuationToken>"} else {""};
                let xml=format!("<ListBucketResult><IsTruncated>{}</IsTruncated>{contents}{next}</ListBucketResult>",index==0);
                reply(socket,"200 OK","",&xml).await;
            }
        };
        let client = async {
            let r = request();
            let cancel = FileCancellation::from_connector_request(&r);
            let prefix = if protocol.is_some() {
                "oss://one/p"
            } else {
                "s3a://one/p"
            };
            let listed = storage
                .list(&r, prefix, true, &cancel)
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let actual = listed
                .into_iter()
                .map(|item| item.into_parts())
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                vec![
                    (
                        format!("{prefix}//first"),
                        7,
                        false,
                        Some(1_704_067_200_012),
                        protocol
                            .is_none()
                            .then_some(DeepArchive { restored: false })
                    ),
                    (
                        format!("{prefix}/second"),
                        11,
                        false,
                        Some(1_704_067_201_000),
                        protocol.is_none().then_some(Glacier { restored: true })
                    ),
                    (
                        format!("{prefix}/third"),
                        5,
                        false,
                        Some(1_704_153_600_000),
                        None
                    ),
                ]
            );
        };
        tokio::time::timeout(
            Duration::from_secs(15),
            futures::future::join(server, client),
        )
        .await
        .unwrap();
    }
}
