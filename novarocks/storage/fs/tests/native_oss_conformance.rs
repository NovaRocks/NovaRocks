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

use bytes::Bytes;
use novarocks_connector_types::{StaticCredentialReference, StorageAccessDomainId};
use novarocks_fs::{
    FsAccessResolver, ObjectStoreAccessContext, ObjectStoreEndpointConfig, ObjectStoreProtocol,
    ObjectStoreProviderPool, ObjectStoreProviderPoolOptions, ObjectStoreSecretMaterial,
    SecretValue,
};
use opendal::ErrorKind;

#[test]
fn native_oss_signs_lists_and_ordinary_writes_and_preserves_upstream_error_kinds() {
    use futures::StreamExt;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = listener.local_addr().unwrap();
    let endpoint = format!("http://{host}");
    let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default()).unwrap();
    let fs = FsAccessResolver::new();
    let access = {
        let store = ObjectStoreAccessContext::for_static(
            ObjectStoreEndpointConfig {
                endpoint: endpoint.clone(),
                protocol: ObjectStoreProtocol::Oss,
                enable_path_style_access: Some(true),
                region: Some("cn-beijing".into()),
                retry_max_times: Some(0),
                retry_min_delay_ms: None,
                retry_max_delay_ms: None,
                timeout_ms: Some(5_000),
                io_timeout_ms: Some(5_000),
            },
            StaticCredentialReference::try_new("fixture", "v1").unwrap(),
            ObjectStoreSecretMaterial {
                access_key_id: SecretValue::new("fixture-key"),
                access_key_secret: SecretValue::new("fixture-secret"),
                session_token: Some(SecretValue::new("fixture-token")),
            },
            &pool,
        );
        fs.resolve_location(
            StorageAccessDomainId::from_bytes([1; 32]),
            "oss://warehouse/data/file.parquet",
            Some(store),
        )
        .unwrap()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let op = access.operator();
    let capability = op.info().capability();
    assert!(capability.write);
    assert!(!capability.write_with_if_not_exists);
    assert!(!capability.presign);

    let cases = [
        ("200 OK", "", None),
        ("409 Conflict", "FileImmutable", Some(ErrorKind::Conflict)),
        (
            "409 Conflict",
            "UnclassifiedConflict",
            Some(ErrorKind::Unexpected),
        ),
        (
            "429 Too Many Requests",
            "TooManyRequests",
            Some(ErrorKind::RateLimited),
        ),
    ];
    #[expect(
        clippy::disallowed_methods,
        reason = "The conformance test owns and joins its loopback HTTP service; see ADR-0218."
    )]
    let server = std::thread::spawn(move || {
        let listing = ("200 OK", "", None);
        for (index, (status, code, _)) in std::iter::once(listing).chain(cases).enumerate() {
            let deadline = Instant::now() + Duration::from_secs(5);
            let (mut socket, _) = loop {
                match listener.accept() {
                    Ok(client) => break client,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "expected a signed OSS request");
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("accept OSS request: {error}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut buffer = [0; 2048];
                let size = socket.read(&mut buffer).unwrap();
                assert!(size > 0 && request.len() + size <= 8192);
                request.extend_from_slice(&buffer[..size]);
            }
            let headers = String::from_utf8(request).unwrap().to_ascii_lowercase();
            if index == 0 {
                let request_line = headers.lines().next().unwrap();
                assert!(request_line.starts_with("get /warehouse?"));
                assert!(request_line.contains("list-type=2"));
                assert!(request_line.contains("max-keys=1"));
            } else {
                assert!(headers.starts_with("put /warehouse/data/file.parquet http/1.1\r\n"));
            }
            assert!(headers.contains(&format!("\r\nhost: {host}\r\n")));
            assert!(!headers.contains("\r\nx-oss-forbid-overwrite:"));
            let authorization = headers
                .lines()
                .find_map(|line| line.strip_prefix("authorization: "))
                .unwrap();
            assert!(authorization.starts_with("oss4-hmac-sha256 credential=fixture-key/"));
            let additional_headers = authorization
                .split(',')
                .find_map(|field| field.trim().strip_prefix("additionalheaders="));
            assert!(
                additional_headers.is_some_and(|headers| headers.split(';').any(|h| h == "host"))
            );
            assert!(authorization.contains("/cn-beijing/oss/aliyun_v4_request"));
            assert!(headers.contains("\r\nx-oss-security-token: fixture-token\r\n"));
            let body = if index == 0 {
                "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>".into()
            } else if code.is_empty() {
                String::new()
            } else {
                format!("<Error><Code>{code}</Code><Message>fixture</Message></Error>")
            };
            write!(socket, "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"fixture\"\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    for error in runtime.block_on(async {
        let expiry = Duration::from_secs(30);
        [
            op.presign_stat("data/file.parquet", expiry)
                .await
                .unwrap_err(),
            op.presign_read("data/file.parquet", expiry)
                .await
                .unwrap_err(),
            op.presign_write("data/file.parquet", expiry)
                .await
                .unwrap_err(),
        ]
    }) {
        assert_eq!(error.kind(), opendal::ErrorKind::Unsupported);
    }
    runtime.block_on(async {
        let mut entries = op
            .lister_with("data/")
            .recursive(true)
            .limit(1)
            .await
            .unwrap();
        assert!(entries.next().await.is_none());
    });
    for (_, code, expected) in cases {
        let result = runtime.block_on(op.write("data/file.parquet", Bytes::from_static(b"data")));
        match expected {
            Some(kind) => {
                let error = result.unwrap_err();
                assert_eq!(error.kind(), kind);
                assert!(error.to_string().contains(code), "{error}");
            }
            None => {
                result.unwrap();
            }
        }
    }
    server.join().unwrap();
}
