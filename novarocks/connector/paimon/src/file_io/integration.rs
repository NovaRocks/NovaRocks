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

//! Loopback S3 verifies the SDK boundary without any externally provisioned service.
use super::*;
use crate::access::Storage;
use novarocks_connector_api::connector::ConnectorIoBytes;
use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion, ConnectorRangeScope};
use novarocks_fs::{
    FileRangeScope, FileRangeService, FsAccessResolver, FsAccessResources, ObjectStoreProviderPool,
    SecretValue, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
};
use novarocks_resource_api::stop::StopSource;
use std::time::{Duration, Instant};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    runtime::Handle,
};

fn installation(endpoint: &str, backend: bool) -> Arc<Installation> {
    installation_with_catalog(endpoint, backend, None)
}

fn installation_with_catalog(
    endpoint: &str,
    backend: bool,
    registry: Option<Arc<dyn crate::hms::discovery::Directory>>,
) -> Arc<Installation> {
    let local = Handle::current();
    let spawner = Arc::new(TokioFileIoSpawner::new(local.clone()));
    let resources = FsAccessResources::new(
        Arc::new(ObjectStoreProviderPool::new(Default::default()).unwrap()),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(local.clone())),
        Arc::new(TokioRefreshExecutor::new(local)),
        spawner.clone(),
    );
    let one = std::num::NonZeroUsize::MIN;
    let ranges = backend.then(|| FileRangeService::new(one, one, one, spawner));
    let storage = Storage::new(
        "s3://lake/prod/",
        endpoint,
        "us-east-1",
        true,
        SecretValue::new("test_key"),
        SecretValue::new("test_secret"),
        false,
    )
    .unwrap();
    let storage = match registry {
        Some(service) => storage.with_directory(service),
        None => storage,
    };
    let handle = CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([1; 32]),
    );
    Arc::new(Installation::new(&handle, Arc::new(storage), resources, ranges).unwrap())
}

fn request(bytes: &ConnectorIoBytes) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_physical_read_bytes(bytes.clone())
}

#[tokio::test]
async fn sdk_rejects_outside_paths_and_mutations_without_a_storage_request() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", socket.local_addr().unwrap());
    let bytes = ConnectorIoBytes::default();
    let fe = installation(&endpoint, false);
    let io = fe.open(request(&bytes), None).unwrap();
    let other = fe.open(request(&bytes), None).unwrap();
    let location = "s3://lake/prod/file";
    let target = "s3://lake/prod/other";
    let call = async {
        assert!(
            io.read_range("s3://lake/prod_backup/file", 0..1)
                .await
                .is_err()
        );
        assert!(io.sdk().delete_file(location).await.is_err());
        assert!(
            io.sdk()
                .new_output(target)
                .unwrap()
                .write(bytes::Bytes::new())
                .await
                .is_err()
        );
        assert!(io.sdk().mkdirs(target).await.is_err());
        assert!(io.sdk().rename(location, target).await.is_err());
        let be = installation(&endpoint, true);
        assert!(be.open(request(&bytes), None).is_err());
        io.cancel();
        assert!(io.read_range(location, 0..1).await.is_err());
        other.stop.check().unwrap();
    };
    tokio::select! {
        _ = call => {}
        _ = socket.accept() => panic!("unauthorized access reached storage"),
    }
    assert_eq!(bytes.snapshot().unwrap_or_default(), 0);
}

#[tokio::test]
async fn sdk_be_pins_one_condition_and_accounts_only_requested_bytes() {
    use paimon::io::FileRead;
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let be = installation(&format!("http://{}", socket.local_addr().unwrap()), true);
    let bytes = ConnectorIoBytes::default();
    let scope = ConnectorRangeScope::admitted(1, 2, 1, 3, 4, 0).unwrap();
    let service = be.range_service().unwrap();
    let ranges = service.bind(
        FileRangeScope::from_connector(&scope),
        Default::default(),
        Default::default(),
    );
    let io = be.open(request(&bytes), Some(ranges)).unwrap();
    let exercise = async {
        let input = io.sdk().new_input("s3://lake/prod/data").unwrap();
        let reader = input.reader().await.unwrap();
        assert_eq!(reader.read(4..8).await.unwrap().as_ref(), b"efgh");
        assert_eq!(bytes.snapshot(), Some(4));
        assert_eq!(reader.read(2..4).await.unwrap().as_ref(), b"cd");
        assert_eq!(bytes.snapshot(), Some(6));
        io.cancel();
        assert!(reader.read(0..1).await.is_err());
        assert_eq!(bytes.snapshot(), Some(6));
    };
    let mut requests = Vec::new();
    let respond = async {
        loop {
            let (mut tcp, _) = socket.accept().await.unwrap();
            let mut raw = Vec::new();
            while !raw.ends_with(b"\r\n\r\n") {
                raw.push(tcp.read_u8().await.unwrap());
            }
            let request = String::from_utf8(raw).unwrap().to_ascii_lowercase();
            assert!(request.contains(" /lake/prod/data "));
            assert!(request.contains("credential=test_key/"));
            let response = if request.starts_with("head ") {
                "200 OK\r\nContent-Length: 8\r\nETag: \"generation\"\r\nConnection: close\r\n\r\n"
                    .to_owned()
            } else {
                assert!(request.starts_with("get "));
                assert!(request.contains("if-match: \"generation\""));
                let (range, content) = if request.contains("range: bytes=4-7") {
                    ("4-7", "efgh")
                } else {
                    assert!(request.contains("range: bytes=2-3"));
                    ("2-3", "cd")
                };
                format!(
                    "206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {range}/8\r\nETag: \"generation\"\r\nConnection: close\r\n\r\n{content}",
                    content.len()
                )
            };
            requests.push(request.starts_with("get "));
            tcp.write_all(format!("HTTP/1.1 {response}").as_bytes())
                .await
                .unwrap();
        }
    };
    tokio::select! {
        _ = exercise => {}
        _ = respond => unreachable!(),
    }
    assert_eq!(requests, [false, false, true, true]);
    service.close_admission();
    service.drain().await.unwrap();
}
mod catalog;
mod hms;
