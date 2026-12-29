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

use super::Fixture;
use novarocks_fs::{
    FileFormat, FileProjection, FileReadRequest, FileResult, OrcFooterRead, read_orc_footer_async,
};

pub fn bytes(name: &str) -> Vec<u8> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    std::fs::read(
        root.join("tests/data/writer-corpus/orc")
            .join(format!("{name}.orc")),
    )
    .unwrap()
}

pub fn fixture(name: &str) -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(format!("{name}.orc"));
    std::fs::write(&path, bytes(name)).unwrap();
    Fixture::from_path(directory, path)
}

pub fn request(fixture: &Fixture) -> FileReadRequest {
    fixture.request(FileFormat::Orc, FileProjection::All, 2, 1024 * 1024)
}

pub fn inspect(name: &str) -> FileResult<OrcFooterRead> {
    let file = fixture(name);
    file.io
        .handle()
        .block_on(read_orc_footer_async(request(&file)))
}

/// A loopback OSS object. Observe actual incoming requests independently
/// of the range service's scheduling and coalescing decisions.
pub struct Object {
    pub file: novarocks_fs::BoundFile,
    pub requests: std::sync::Arc<std::sync::Mutex<Vec<std::ops::Range<usize>>>>,
    shutdown: std::sync::mpsc::Sender<()>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Object {
    fn drop(&mut self) {
        let _ = self.shutdown.send(());
        if let Some(worker) = self.worker.take() {
            worker.join().expect("join loopback object");
        }
    }
}

impl Object {
    #[expect(
        clippy::disallowed_methods,
        reason = "The fixture stops and joins its loopback listener on drop."
    )]
    pub fn new(name: &str, deny: bool) -> Self {
        use novarocks_connector_types::{StaticCredentialReference, StorageAccessDomainId};
        use novarocks_fs::{
            FileIdentity, FsAccessResolver, ObjectStoreAccessContext, ObjectStoreEndpointConfig,
            ObjectStoreProtocol, ObjectStoreProviderPool, ObjectStoreProviderPoolOptions,
            ObjectStoreSecretMaterial, SecretValue,
        };
        use std::sync::{Arc, Mutex, mpsc};
        use std::time::Duration;
        let data = bytes(name);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let pool = ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default()).unwrap();
        let store = ObjectStoreAccessContext::for_static(
            ObjectStoreEndpointConfig {
                endpoint: format!("http://{}", listener.local_addr().unwrap()),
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
                session_token: None,
            },
            &pool,
        );
        let path = "oss://warehouse/data/file.orc";
        let file = FsAccessResolver::new()
            .resolve_location(
                StorageAccessDomainId::from_bytes([1; 32]),
                path,
                Some(store),
            )
            .unwrap()
            .bind(0, FileIdentity::new(path, data.len() as u64, Some(7)))
            .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&requests);
        let (shutdown, stop) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            loop {
                match listener.accept() {
                    Ok((socket, _)) => {
                        let range = serve(socket, &data, deny);
                        log.lock().unwrap().push(range);
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        if stop.recv_timeout(Duration::from_millis(1)).is_ok() {
                            break;
                        }
                    }
                    Err(err) => panic!("accept object read: {err}"),
                }
            }
        });
        Self {
            file,
            requests,
            shutdown,
            worker: Some(worker),
        }
    }
}

fn serve(mut socket: std::net::TcpStream, data: &[u8], deny: bool) -> std::ops::Range<usize> {
    use std::io::{BufRead, BufReader, Write};
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let mut lines = BufReader::new(&socket).lines().map(Result::unwrap);
    assert!(
        lines
            .next()
            .unwrap()
            .starts_with("GET /warehouse/data/file.orc ")
    );
    let mut range = None;
    for line in lines.take_while(|line| !line.is_empty()) {
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
            let (start, end) = value.split_once('-').unwrap();
            let end = if end.is_empty() {
                data.len()
            } else {
                end.parse::<usize>().unwrap() + 1
            };
            range = Some(start.parse().unwrap()..end);
        }
    }
    if deny {
        write!(
            socket,
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        return 0..0;
    }
    let status = match &range {
        Some(r) => format!(
            "206 Partial Content\r\nContent-Range: bytes {}-{}/{}",
            r.start,
            r.end - 1,
            data.len()
        ),
        None => "200 OK".to_string(),
    };
    let range = range.unwrap_or(0..data.len());
    write!(
        socket,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        range.len()
    )
    .unwrap();
    socket.write_all(&data[range.clone()]).unwrap();
    range
}
