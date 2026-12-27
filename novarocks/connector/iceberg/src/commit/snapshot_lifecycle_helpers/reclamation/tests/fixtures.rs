// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Storage observations for reclamation. The SDK reads actual Avro objects;
//! only an explicitly named request may be stalled, cancelled or refused.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::BoxStream;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_resource_api::stop::StopSource;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, Semaphore};

use crate::iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use crate::iceberg::{Error, ErrorKind, Result as IcebergResult};

#[derive(Default)]
pub(super) struct Events {
    log: Mutex<Vec<(&'static str, String)>>,
    failures: Mutex<HashMap<String, ConnectorErrorKind>>,
    holds: Mutex<HashMap<String, Arc<Semaphore>>>,
    cancellations: Mutex<HashMap<String, StopSource>>,
    active: AtomicUsize,
    pub(super) peak: AtomicUsize,
    changed: Notify,
}

impl std::fmt::Debug for Events {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Events")
            .field("log", &self.log)
            .finish_non_exhaustive()
    }
}

struct ActiveRead<'a>(&'a Events);
impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Events {
    pub(super) fn file_io(self: &Arc<Self>, original: FileIO) -> FileIO {
        FileIOBuilder::new(Arc::new(ReadStorage {
            state: Some((original, Arc::clone(self))),
        }))
        .build()
    }

    fn record(&self, operation: &'static str, path: &str) {
        self.log.lock().unwrap().push((operation, path.to_owned()));
        self.changed.notify_one();
    }

    pub(super) fn count(&self, operation: &str, path: &str) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, uri)| *op == operation && uri == path)
            .count()
    }

    pub(super) fn assert_only_reads(&self, expected: usize) {
        let log = self.log.lock().unwrap();
        assert_eq!(log.len(), expected, "{log:?}");
        assert!(log.iter().all(|(kind, _)| *kind == "GET"), "{log:?}");
    }

    pub(super) fn hold(&self, path: &str) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        self.holds
            .lock()
            .unwrap()
            .insert(path.into(), Arc::clone(&gate));
        gate
    }

    pub(super) fn fail(&self, path: &str, kind: ConnectorErrorKind) {
        self.failures.lock().unwrap().insert(path.into(), kind);
    }

    pub(super) fn cancel_on_read(&self, path: &str, stop: StopSource) {
        self.cancellations.lock().unwrap().insert(path.into(), stop);
    }

    pub(super) async fn wait_for_reads(&self, count: usize) {
        while self.log.lock().unwrap().len() < count {
            self.changed.notified().await;
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ReadStorage {
    #[serde(skip)]
    state: Option<(FileIO, Arc<Events>)>,
}

impl ReadStorage {
    fn state(&self) -> &(FileIO, Arc<Events>) {
        self.state.as_ref().expect("in-process read storage")
    }
}

#[typetag::serde(name = "ReclamationStorageFactory")]
impl StorageFactory for ReadStorage {
    fn build(&self, _: &StorageConfig) -> IcebergResult<Arc<dyn Storage>> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait::async_trait]
#[typetag::serde(name = "ReclamationReadStorage")]
impl Storage for ReadStorage {
    async fn exists(&self, path: &str) -> IcebergResult<bool> {
        self.state().1.record("EXISTS", path);
        self.state().0.new_input(path)?.exists().await
    }
    async fn metadata(&self, path: &str) -> IcebergResult<FileMetadata> {
        self.state().1.record("HEAD", path);
        self.state().0.new_input(path)?.metadata().await
    }
    async fn read(&self, path: &str) -> IcebergResult<Bytes> {
        let (original, events) = self.state();
        let active = events.active.fetch_add(1, Ordering::SeqCst) + 1;
        let _read = ActiveRead(events);
        events.peak.fetch_max(active, Ordering::SeqCst);
        events.record("GET", path);
        let gate = events.holds.lock().unwrap().get(path).cloned();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if let Some(stop) = events.cancellations.lock().unwrap().remove(path) {
            stop.request_stop();
        }
        if let Some(kind) = events.failures.lock().unwrap().get(path).copied() {
            return Err(Error::new(ErrorKind::DataInvalid, "Manifest read failed")
                .with_source(ConnectorError::new(kind, "Refused test read")));
        }
        original.new_input(path)?.read().await
    }
    async fn reader(&self, path: &str) -> IcebergResult<Box<dyn FileRead>> {
        self.state().1.record("RANGE_OPEN", path);
        self.state().0.new_input(path)?.reader().await
    }
    async fn write(&self, path: &str, bytes: Bytes) -> IcebergResult<()> {
        self.state().0.new_output(path)?.write(bytes).await
    }
    async fn writer(&self, path: &str) -> IcebergResult<Box<dyn FileWrite>> {
        self.state().0.new_output(path)?.writer().await
    }
    async fn delete(&self, path: &str) -> IcebergResult<()> {
        self.state().0.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> IcebergResult<()> {
        self.state().0.delete_prefix(path).await
    }
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> IcebergResult<()> {
        self.state().0.delete_stream(paths).await
    }
    fn new_input(&self, path: &str) -> IcebergResult<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
    fn new_output(&self, path: &str) -> IcebergResult<OutputFile> {
        self.state().0.new_output(path)
    }
}
