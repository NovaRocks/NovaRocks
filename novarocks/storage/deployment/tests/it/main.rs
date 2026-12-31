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
    let mut deployment = prepare_s3_deployment(S3DeploymentInput {
        role,
        enabled: true,
        vended: false,
        rest_signing: false,
        endpoint: Some(endpoint),
        region: Some("us-east-1"),
        protocol: None,
        path_style_access: Some(true),
        cross_region_access: Some(true),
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
    let server = tokio::spawn(async move {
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
    });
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
    server.await.unwrap();
}
