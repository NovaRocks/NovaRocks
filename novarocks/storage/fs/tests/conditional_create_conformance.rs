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
use novarocks_fs::{
    ConditionalCreateOutcome, FileCancellation, FileErrorKind, FsAccessHandle, FsAccessResolver,
    FsLocation, FsScheme, ObjectStoreAccessContext, ObjectStoreEndpointConfig, ObjectStoreProtocol,
    ObjectStoreProviderPool, ObjectStoreProviderPoolOptions, ObjectStoreSecretMaterial,
    ResolvedFsPath, SecretValue,
};
use novarocks_spi::connector::{StaticCredentialReference, StorageAccessDomainId};
use opendal::Operator;

fn domain() -> StorageAccessDomainId {
    StorageAccessDomainId::from_bytes([1; 32])
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

#[test]
fn local_create_is_atomic_and_preserves_original_payload() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("v1.metadata.json");
    let access = FsAccessResolver::new()
        .resolve_location(domain(), path.to_string_lossy(), None)
        .expect("resolve local file");
    let cancellation = FileCancellation::new();
    let runtime = runtime();

    assert_eq!(
        runtime
            .block_on(access.create_if_absent(
                0,
                Bytes::from_static(b"first-payload"),
                &cancellation,
            ))
            .expect("first conditional create"),
        ConditionalCreateOutcome::Created
    );
    assert_eq!(
        runtime
            .block_on(access.create_if_absent(
                0,
                Bytes::from_static(b"replacement-payload"),
                &cancellation,
            ))
            .expect("second conditional create"),
        ConditionalCreateOutcome::AlreadyExists
    );
    assert_eq!(
        std::fs::read(path).expect("read created file"),
        b"first-payload"
    );
}

#[test]
fn cancelled_create_has_no_side_effect() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cancelled.metadata.json");
    let access = FsAccessResolver::new()
        .resolve_location(domain(), path.to_string_lossy(), None)
        .expect("resolve local file");
    let cancellation = FileCancellation::new();
    cancellation.cancel();

    let error = runtime()
        .block_on(access.create_if_absent(
            0,
            Bytes::from_static(b"must-not-be-written"),
            &cancellation,
        ))
        .expect_err("cancelled create must fail");
    assert_eq!(error.kind(), FileErrorKind::Cancelled);
    assert!(!path.exists());
}

#[test]
fn unsupported_backend_fails_before_write() {
    // Memory now supports atomic create; explicitly model an endpoint that
    // does not advertise it while retaining real storage for the no-write check.
    let operator = Operator::new(opendal::services::Memory::default())
        .expect("memory operator")
        .layer(opendal::layers::CapabilityOverrideLayer::new(
            |mut capability| {
                capability.write_with_if_not_exists = false;
                capability
            },
        ));
    let location = FsLocation::parse("unsupported.metadata.json").expect("memory path");
    let path = ResolvedFsPath::new(location, "unsupported.metadata.json").expect("resolved path");
    let access = FsAccessHandle::new(
        domain(),
        FsScheme::Local,
        operator.clone(),
        None,
        Some(".".to_string()),
        vec![path],
    );

    let runtime = runtime();
    let error = runtime
        .block_on(access.create_if_absent(
            0,
            Bytes::from_static(b"must-not-be-written"),
            &FileCancellation::new(),
        ))
        .expect_err("unsupported conditional create must fail");
    assert_eq!(error.kind(), FileErrorKind::Unsupported);
    assert!(
        !runtime
            .block_on(operator.exists("unsupported.metadata.json"))
            .expect("check memory path")
    );
}

#[test]
fn native_oss_conditional_create_uses_declared_capability_and_upstream_error_kinds() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default()).unwrap();
    let fs = FsAccessResolver::new();
    let access = |conditional_create| {
        let store = ObjectStoreAccessContext::for_static(
            ObjectStoreEndpointConfig {
                endpoint: endpoint.clone(),
                protocol: ObjectStoreProtocol::Oss { conditional_create },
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
        fs.resolve_location(domain(), "oss://warehouse/meta/v1.json", Some(store))
            .unwrap()
    };
    let runtime = runtime();
    let write = |access: &FsAccessHandle| {
        runtime.block_on(access.create_if_absent(
            0,
            Bytes::from_static(b"metadata"),
            &FileCancellation::new(),
        ))
    };
    assert_eq!(
        write(&access(false)).unwrap_err().kind(),
        FileErrorKind::Unsupported
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let cases = [
        ("200 OK", "", Ok(ConditionalCreateOutcome::Created)),
        (
            "409 Conflict",
            "FileAlreadyExists",
            Ok(ConditionalCreateOutcome::AlreadyExists),
        ),
        (
            "409 Conflict",
            "FileImmutable",
            Err(FileErrorKind::Conflict),
        ),
        (
            "409 Conflict",
            "UnclassifiedConflict",
            Err(FileErrorKind::Transient),
        ),
        (
            "429 Too Many Requests",
            "TooManyRequests",
            Err(FileErrorKind::Transient),
        ),
    ];
    let server = std::thread::spawn(move || {
        for (status, code, _) in cases {
            let deadline = Instant::now() + Duration::from_secs(5);
            let (mut socket, _) = loop {
                match listener.accept() {
                    Ok(client) => break client,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "expected the signed OSS PUT");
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
            assert!(headers.starts_with("put /warehouse/meta/v1.json http/1.1\r\n"));
            assert!(headers.contains("\r\nx-oss-forbid-overwrite: true\r\n"));
            assert!(
                headers.contains("\r\nauthorization: oss4-hmac-sha256 credential=fixture-key/")
            );
            assert!(headers.contains("/cn-beijing/oss/aliyun_v4_request"));
            assert!(headers.contains("\r\nx-oss-security-token: fixture-token\r\n"));
            let body = if code.is_empty() {
                String::new()
            } else {
                format!("<Error><Code>{code}</Code><Message>fixture</Message></Error>")
            };
            write!(socket, "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"fixture\"\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let access = access(true);
    let op = access.operator();
    assert!(!op.info().capability().presign);
    for error in runtime.block_on(async {
        let expiry = Duration::from_secs(30);
        [
            op.presign_stat("meta/v1.json", expiry).await.unwrap_err(),
            op.presign_read("meta/v1.json", expiry).await.unwrap_err(),
            op.presign_write("meta/v1.json", expiry).await.unwrap_err(),
        ]
    }) {
        assert_eq!(error.kind(), opendal::ErrorKind::Unsupported);
    }
    for (_, _, expected) in cases {
        assert_eq!(write(&access).map_err(|error| error.kind()), expected);
    }
    server.join().unwrap();
}
