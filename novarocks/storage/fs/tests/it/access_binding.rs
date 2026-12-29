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

use novarocks_connector_types::{StaticCredentialReference, StorageAccessDomainId};
use novarocks_fs::{
    FileCancellation, FileErrorKind, FileIdentity, FileReadRange, FsAccessResolver, FsLocation,
    ObjectStoreAccessContext, ObjectStoreConfig, ObjectStoreProviderPool,
    ObjectStoreProviderPoolOptions, SecretValue,
};

fn domain(value: u8) -> StorageAccessDomainId {
    StorageAccessDomainId::from_bytes([value; 32])
}

#[test]
fn resolves_and_binds_local_file() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("a.parquet");
    std::fs::write(&path, b"physical-bytes").expect("write fixture");
    let access = FsAccessResolver::new()
        .resolve_location(domain(1), path.to_string_lossy(), None)
        .expect("resolve local file");
    let file = access
        .bind(0, FileIdentity::new(path.to_string_lossy(), 14, Some(123)))
        .expect("bind file");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let bytes = runtime
        .block_on(file.read(FileReadRange::WholeFile, &FileCancellation::new()))
        .expect("read bound file");
    assert_eq!(bytes.as_ref(), b"physical-bytes");
}

#[test]
fn binds_relative_local_side_file_within_authorized_root() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let anchor = directory.path().join("anchor.parquet");
    let side_file = directory.path().join("delete.parquet");
    std::fs::write(&anchor, b"anchor").expect("write anchor");
    std::fs::write(&side_file, b"side-file").expect("write side file");
    let access = FsAccessResolver::new()
        .resolve_location(domain(1), anchor.to_string_lossy(), None)
        .expect("resolve local root");
    let side_file = access
        .bind_location(
            "delete.parquet",
            FileIdentity::new("delete.parquet", 9, None),
        )
        .expect("bind relative side file");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let bytes = runtime
        .block_on(side_file.read(FileReadRange::WholeFile, &FileCancellation::new()))
        .expect("read bound side file");
    assert_eq!(bytes.as_ref(), b"side-file");
    assert_eq!(
        access
            .bind_location("../outside.parquet", FileIdentity::new("outside", 0, None))
            .expect_err("parent traversal must be rejected")
            .kind(),
        FileErrorKind::Permission
    );
}

#[test]
fn rejects_unsupported_scheme_with_structured_error() {
    let error = FsLocation::parse("ftp://host/a.parquet").expect_err("unsupported");
    assert_eq!(error.kind(), FileErrorKind::Unsupported);
    let mixed = FsAccessResolver::new()
        .resolve_locations(domain(1), ["/tmp/a.parquet", "s3://bucket/a.parquet"], None)
        .expect_err("mixed schemes");
    assert_eq!(mixed.kind(), FileErrorKind::Invalid);
}

#[test]
fn object_store_debug_redacts_secrets() {
    let config = ObjectStoreConfig {
        endpoint: "http://localhost:9000".to_string(),
        access_key_id: SecretValue::new("nwt-1-access-canary"),
        access_key_secret: SecretValue::new("nwt-1-secret-canary"),
        session_token: Some(SecretValue::new("nwt-1-token-canary")),
        enable_path_style_access: Some(true),
        region: Some("us-east-1".to_string()),
        retry_max_times: None,
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    };
    let debug = format!("{config:?}");
    assert!(!debug.contains("nwt-1-access-canary"));
    assert!(!debug.contains("nwt-1-secret-canary"));
    assert!(!debug.contains("nwt-1-token-canary"));
    assert!(debug.contains("<redacted>"));
}

#[test]
fn object_store_configuration_error_redacts_secrets() {
    let config = ObjectStoreConfig {
        endpoint: String::new(),
        access_key_id: SecretValue::new("nwt-1-access-canary"),
        access_key_secret: SecretValue::new("nwt-1-secret-canary"),
        session_token: Some(SecretValue::new("nwt-1-token-canary")),
        enable_path_style_access: Some(true),
        region: Some("us-east-1".to_string()),
        retry_max_times: None,
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    };

    let credential_reference =
        StaticCredentialReference::try_new("warehouse-data", "blue").unwrap();
    let provider_pool =
        ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default()).unwrap();
    let error = FsAccessResolver::new()
        .resolve_location(
            domain(1),
            "s3://bucket/data.parquet",
            Some(ObjectStoreAccessContext::for_static(
                config.endpoint_config(),
                credential_reference,
                config.secret_material(),
                &provider_pool,
            )),
        )
        .expect_err("empty endpoint must fail");
    let diagnostic = format!("{error:?}: {error}");
    assert!(!diagnostic.contains("nwt-1-access-canary"));
    assert!(!diagnostic.contains("nwt-1-secret-canary"));
    assert!(!diagnostic.contains("nwt-1-token-canary"));
}

#[test]
fn file_identity_cache_tail_is_stable() {
    let identity = FileIdentity::new("a.parquet", 42, None);
    assert_eq!(identity.starrocks_cache_tail(), 42);
    assert_eq!(
        identity
            .with_modification_time_override(Some(512 << 9))
            .starrocks_cache_tail(),
        512
    );
}

#[tokio::test]
async fn short_stream_is_only_observed_by_the_original_role() {
    use novarocks_connector_api::connector::ConnectorIoBytes;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("short");
    std::fs::write(&path, b"abcd").unwrap();
    let resolver = FsAccessResolver::new();
    let external = ConnectorIoBytes::default();
    let scan =
        ConnectorIoBytes::default().child_with_read_sources(Default::default(), external.clone());
    let file = resolver
        .clone()
        .resolve_location(domain(1), path.to_string_lossy(), None)
        .unwrap()
        .with_physical_read_bytes(Some(&scan))
        .bind(0, FileIdentity::new(path.to_string_lossy(), 8, None))
        .unwrap();
    let cancellation = FileCancellation::new();
    let mut target = [0; 8];
    let error = file
        .read_into(FileReadRange::WholeFile, &mut target, &cancellation)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("read file range"));
    assert_eq!(&target[..4], b"abcd");
    assert_eq!(resolver.failed_read_bytes(), Some(4));
    assert_eq!(FsAccessResolver::new().failed_read_bytes(), Some(0));
    assert_eq!(scan.snapshot(), Some(0));
    assert_eq!(external.snapshot(), Some(0));
    let unknown = file
        .access()
        .bind(0, FileIdentity::new(path.to_string_lossy(), 0, None))
        .unwrap();
    assert_eq!(
        unknown
            .read(FileReadRange::WholeFile, &cancellation)
            .await
            .unwrap(),
        &b"abcd"[..]
    );
    assert_eq!(scan.snapshot(), Some(4));
    assert_eq!(external.snapshot(), Some(4));
    assert_eq!(resolver.failed_read_bytes(), Some(4));
}

#[tokio::test]
async fn bound_object_conditions_survive_stat_stream_retry_and_reopen() {
    use novarocks_connector_api::connector::ConnectorIoBytes;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    for versioned in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ObjectStoreConfig {
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            access_key_id: SecretValue::new("fixture-key"),
            access_key_secret: SecretValue::new("fixture-secret"),
            session_token: None,
            enable_path_style_access: Some(true),
            region: Some("us-east-1".into()),
            retry_max_times: Some(1),
            retry_min_delay_ms: Some(1),
            retry_max_delay_ms: Some(2),
            timeout_ms: Some(5000),
            io_timeout_ms: Some(5000),
        };
        let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default()).unwrap();
        let context = ObjectStoreAccessContext::for_static(
            config.endpoint_config(),
            StaticCredentialReference::try_new("fixture", "v1").unwrap(),
            config.secret_material(),
            &pool,
        );
        let path = "s3://warehouse/data/file";
        let external = ConnectorIoBytes::default();
        let scan = ConnectorIoBytes::default()
            .child_with_read_sources(Default::default(), external.clone());
        let access = FsAccessResolver::new()
            .resolve_location(domain(1), path, Some(context))
            .unwrap()
            .with_physical_read_bytes(Some(&scan));
        let read = async {
            let cancellation = FileCancellation::new();
            let file = access
                .bind(0, FileIdentity::new(path, 8, None))
                .unwrap()
                .pin_generation([3; 16], 17, &cancellation)
                .await
                .unwrap();
            assert!(file.identity().generation().is_some());
            assert_eq!(file.stat(&cancellation).await.unwrap(), 8);
            let first = FileReadRange::bounded(0, 4).unwrap();
            assert_eq!(file.read(first, &cancellation).await.unwrap(), &b"abcd"[..]);
            let reopened = access.bind(0, file.identity().clone()).unwrap();
            let mut target = [0; 4];
            reopened
                .read_into(first, &mut target, &cancellation)
                .await
                .unwrap();
            assert_eq!(&target, b"abcd");
            // The next source segment must fail if the original condition no longer holds.
            let second = FileReadRange::bounded(4, 4).unwrap();
            assert!(
                reopened
                    .read_into(second, &mut target, &cancellation)
                    .await
                    .is_err()
            );
            assert_eq!(scan.snapshot(), Some(8));
            assert_eq!(external.snapshot(), Some(8));
        };
        let serve = async {
            for step in 0..6 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut lines = BufReader::new(&mut socket).lines();
                let request = lines.next_line().await.unwrap().unwrap();
                assert!(request.starts_with(if step < 2 { "HEAD " } else { "GET " }));
                let mut matched = false;
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("if-match")
                    {
                        assert_eq!(value.trim(), "\"first\"");
                        matched = true;
                    }
                }
                assert_eq!(matched, !versioned && step != 0);
                assert_eq!(
                    request.contains("versionId=original"),
                    versioned && step != 0
                );
                let version = if versioned {
                    "x-amz-version-id: original\r\n"
                } else {
                    ""
                };
                let response = match step {
                    0 | 1 => format!(
                        "200 OK\r\nConnection: close\r\nContent-Length: 8\r\n{version}ETag: \"first\"\r\n\r\n"
                    ),
                    2 => {
                        "503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                            .to_string()
                    }
                    3 | 4 => format!(
                        "206 Partial Content\r\nConnection: close\r\nContent-Range: bytes 0-3/8\r\nContent-Length: 4\r\n{version}ETag: \"first\"\r\n\r\nabcd"
                    ),
                    _ => {
                        "412 Precondition Failed\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                            .to_string()
                    }
                };
                socket
                    .write_all(format!("HTTP/1.1 {response}").as_bytes())
                    .await
                    .unwrap();
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tokio::join!(read, serve);
        })
        .await
        .unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_generation_rejects_equal_length_replacement_and_in_place_changes() {
    use novarocks_connector_api::connector::ConnectorIoBytes;
    use std::fs::{File, FileTimes};
    use std::time::{Duration, UNIX_EPOCH};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data");
    let next = directory.path().join("replacement");
    let cancellation = FileCancellation::new();
    let cache = crate::common::file_cache(4096);
    let resolver = FsAccessResolver::new().with_file_cache(cache.clone());
    let external = ConnectorIoBytes::default();
    let physical =
        ConnectorIoBytes::default().child_with_read_sources(Default::default(), external.clone());
    let access = resolver
        .resolve_location(domain(1), path.to_string_lossy(), None)
        .unwrap()
        .with_physical_read_bytes(Some(&physical));
    let bind = || {
        access
            .bind(0, FileIdentity::new(path.to_string_lossy(), 8, None))
            .unwrap()
    };
    for (index, replace) in [true, false].into_iter().enumerate() {
        let added = 42 + index as i64;
        std::fs::write(&path, b"abcdefgh").unwrap();
        let fixed_time = FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(42));
        File::open(&path).unwrap().set_times(fixed_time).unwrap();
        let file = bind()
            .pin_generation([1; 16], added, &cancellation)
            .await
            .unwrap();
        assert!(file.identity().generation().is_some());
        assert_eq!(file.stat(&cancellation).await.unwrap(), 8);
        let first = FileReadRange::bounded(0, 4).unwrap();
        let second = FileReadRange::bounded(4, 4).unwrap();
        let bytes = file.read(first, &cancellation).await.unwrap();
        assert_eq!(bytes.as_ref(), b"abcd");
        cache.populate(&file, 0, &bytes, &cancellation).unwrap();
        let same = bind()
            .pin_generation([1; 16], added, &cancellation)
            .await
            .unwrap();
        assert_eq!(cache.lookup(&same, 0, 4).unwrap(), bytes);
        let mut target = [0; 4];
        same.read_into(second, &mut target, &cancellation)
            .await
            .unwrap();
        assert_eq!(&target, b"efgh");
        if replace {
            std::fs::write(&next, b"ABCDEFGH").unwrap();
            File::open(&next).unwrap().set_times(fixed_time).unwrap();
            std::fs::rename(&next, &path).unwrap();
        } else {
            std::fs::write(&path, b"ABCDEFGH").unwrap();
        }

        let before = external.snapshot();
        let reopened = access.bind(0, file.identity().clone()).unwrap();
        assert_eq!(
            reopened.stat(&cancellation).await.unwrap_err().kind(),
            FileErrorKind::Conflict
        );
        assert_eq!(
            file.read(FileReadRange::WholeFile, &cancellation)
                .await
                .unwrap_err()
                .kind(),
            FileErrorKind::Conflict
        );
        assert_eq!(
            reopened
                .read_into(second, &mut target, &cancellation)
                .await
                .unwrap_err()
                .kind(),
            FileErrorKind::Conflict
        );
        assert_eq!(external.snapshot(), before);
        assert_eq!(physical.snapshot(), before);

        let new = bind()
            .pin_generation([1; 16], added, &cancellation)
            .await
            .unwrap();
        assert!(cache.lookup(&new, 0, 4).is_none());
        assert_eq!(
            new.read(FileReadRange::WholeFile, &cancellation)
                .await
                .unwrap()
                .as_ref(),
            b"ABCDEFGH"
        );
    }
}
