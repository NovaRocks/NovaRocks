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

//! Test-only RPC connector-write fixtures for compiled binding tests.
//!
//! These helpers are compiled only through `test-support`. They construct
//! generated RPC carriers and pair them with SPI-owned connector values, so
//! role tests exercise the same decode edge as production without making the
//! Backend package a generated-wire fixture owner.

use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use bytes::Bytes;
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::write_stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorWriteExecution, ConnectorWriterHandle, TypedConnectorWriteRuntime,
    WriteRuntimeAdapter,
};
use novarocks_connector_api::connector::{
    ConnectorExecutionWriteBinding, ConnectorWriteFragmentWireEncoder,
    ConnectorWriteHandleWireDecoder,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
    ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorError, ConnectorErrorKind,
    ConnectorFieldPath, ConnectorName,
};
use novarocks_execution_types::QueryExecutionId;
use novarocks_proto::catalog as catalog_dto;
use novarocks_proto::connector_write as write_dto;
use novarocks_rpc_codec::connector_common::encode_connector_payload_message;

pub const TEST_WRITE_CATALOG: &str = "write_catalog";
const TEST_WRITE_CONNECTOR: &str = "test";

#[derive(Debug)]
pub struct StubConnectorRuntime {
    descriptor: CatalogConnectorBinding,
    catalog_handle: CatalogHandle,
}

impl TypedConnectorWriteRuntime for StubConnectorRuntime {
    type CommitSession = ();
    type WriterHandle = String;
    type CommitFragment = String;

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }
}

pub fn test_write_catalog_handle() -> CatalogHandle {
    CatalogHandle::new(
        CatalogName::try_from_canonical(TEST_WRITE_CATALOG).expect("canonical catalog name"),
        CatalogVersion::from_bytes([9; 32]),
    )
}

pub fn test_write_adapter() -> WriteRuntimeAdapter<StubConnectorRuntime> {
    let handle = test_write_catalog_handle();
    WriteRuntimeAdapter::new(Arc::new(StubConnectorRuntime {
        descriptor: CatalogConnectorBinding {
            connector_name: ConnectorName::parse(TEST_WRITE_CONNECTOR).expect("connector name"),
            catalog_name: handle.catalog_name().clone(),
        },
        catalog_handle: handle,
    }))
}

struct StubHandleDecoder {
    adapter: WriteRuntimeAdapter<StubConnectorRuntime>,
}

impl ConnectorWriteHandleWireDecoder for StubHandleDecoder {
    fn owner(&self) -> &str {
        TEST_WRITE_CATALOG
    }

    fn decode_writer_handle_payload(
        &self,
        payload: &ConnectorEncodedPayload,
    ) -> Result<ConnectorWriterHandle, novarocks_connector_types::ConnectorCodecError> {
        let expected = synthetic_header(ConnectorCodecCategory::WriteHandle);
        payload
            .header()
            .validate_expected::<novarocks_connector_types::ConnectorCodecError>(
                expected.connector_name(),
                expected.catalog(),
                expected.category(),
            )?;
        let value = std::str::from_utf8(payload.payload())
            .map_err(|error| {
                novarocks_connector_types::ConnectorCodecError::new(
                    ConnectorFieldPath::root("writer_handle").field("connector_payload"),
                    novarocks_connector_types::ConnectorCodecErrorKind::InvalidValue,
                    format!("synthetic writer handle is not UTF-8: {error}"),
                )
            })?
            .to_owned();
        if value.is_empty() {
            return Err(novarocks_connector_types::ConnectorCodecError::new(
                ConnectorFieldPath::root("writer_handle").field("connector_payload"),
                novarocks_connector_types::ConnectorCodecErrorKind::InvalidValue,
                "synthetic writer handle must not be empty",
            ));
        }
        Ok(self.adapter.wrap_writer_handle(value))
    }
}

struct StubFragmentEncoder {
    adapter: WriteRuntimeAdapter<StubConnectorRuntime>,
}

impl ConnectorWriteFragmentWireEncoder for StubFragmentEncoder {
    fn owner(&self) -> &str {
        TEST_WRITE_CATALOG
    }

    fn encode_commit_fragment_payload(
        &self,
        fragment: &ConnectorCommitFragment,
    ) -> Result<ConnectorEncodedPayload, novarocks_connector_types::ConnectorCodecError> {
        let value = self
            .adapter
            .commit_fragment(fragment)
            .cloned()
            .map_err(|error| {
                novarocks_connector_types::ConnectorCodecError::new(
                    ConnectorFieldPath::root("commit_fragment"),
                    novarocks_connector_types::ConnectorCodecErrorKind::InvalidValue,
                    error.to_string(),
                )
            })?;
        Ok(ConnectorEncodedPayload::new(
            synthetic_header(ConnectorCodecCategory::CommitFragment),
            Bytes::from(value),
        ))
    }
}

fn synthetic_header(category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
    ConnectorEnvelopeHeader::new(
        ConnectorName::parse(TEST_WRITE_CONNECTOR).expect("connector name"),
        test_write_catalog_handle(),
        category,
    )
}

/// Records every writer it opened, so a test can prove each driver received
/// its own writer and physical context.
pub struct RecordingWriteExecution {
    catalog_handle: CatalogHandle,
    opened: Mutex<Vec<(u32, u32, u32)>>,
    terminals: Arc<Mutex<WriterTerminals>>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriterTerminals {
    pub finished: usize,
    pub aborted: usize,
    pub appended_rows: usize,
}

impl Default for RecordingWriteExecution {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordingWriteExecution {
    pub fn new() -> Self {
        Self {
            catalog_handle: test_write_catalog_handle(),
            opened: Mutex::new(Vec::new()),
            terminals: Arc::new(Mutex::new(WriterTerminals::default())),
        }
    }

    pub fn opened(&self) -> Vec<(u32, u32, u32)> {
        self.opened.lock().expect("opened writers").clone()
    }
}

struct RecordingWriter {
    terminals: Arc<Mutex<WriterTerminals>>,
}

#[async_trait::async_trait]
impl ConnectorBatchWriter for RecordingWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        self.terminals
            .lock()
            .expect("writer terminals")
            .appended_rows += batch.num_rows();
        Ok(())
    }

    async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
        self.terminals.lock().expect("writer terminals").finished += 1;
        Ok(Vec::new())
    }

    async fn abort(&mut self) -> Result<(), ConnectorError> {
        self.terminals.lock().expect("writer terminals").aborted += 1;
        Ok(())
    }
}

#[async_trait::async_trait]
impl ConnectorWriteExecution for RecordingWriteExecution {
    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }

    async fn open_writer(
        &self,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
        self.opened.lock().expect("opened writers").push((
            request.physical.driver_id(),
            request.physical.writer_ordinal(),
            request.target.get(),
        ));
        Ok(Box::new(RecordingWriter {
            terminals: Arc::clone(&self.terminals),
        }))
    }
}

pub fn test_write_binding(
    execution: Arc<RecordingWriteExecution>,
) -> ConnectorExecutionWriteBinding {
    ConnectorExecutionWriteBinding::new(
        execution,
        Arc::new(StubHandleDecoder {
            adapter: test_write_adapter(),
        }),
        Arc::new(StubFragmentEncoder {
            adapter: test_write_adapter(),
        }),
    )
}

struct NoVendedStorage;

impl novarocks_connector_api::connector::ConnectorStorageResolver for NoVendedStorage {
    fn resolve_vended_s3(
        &self,
        _: &novarocks_connector_api::connector::StorageAccessRequest,
    ) -> Result<novarocks_connector_api::connector::ResolvedVendedS3Access, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "test fixture has no vended storage lease",
        ))
    }
}

pub fn never_cancelled() -> novarocks_connector_api::connector::ConnectorStopView {
    novarocks_connector_api::connector::ConnectorStopOwner::new().view()
}

pub fn test_request_context() -> novarocks_connector_api::connector::ConnectorRequestContext {
    novarocks_connector_api::connector::ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        never_cancelled(),
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        crate::connector_scan_test_support::test_support::operation_identity(),
    )
    .expect("request context")
}

pub fn test_write_scan_runtime(
    execution_id: QueryExecutionId,
    task_key: UniqueId,
    execution: Arc<RecordingWriteExecution>,
) -> novarocks_worker::ConnectorScanRuntime {
    let binding = test_write_binding(execution);
    let expected = test_write_catalog_handle();
    let queues = novarocks_execution::connector::SplitQueueRegistry::new().open_attempt(
        novarocks_execution::connector::SplitQueueKey::new(execution_id, task_key),
        novarocks_execution::connector::SplitQueueConfig::default(),
    );
    let session = novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
        "write-test",
        "novarocks",
        "UTC",
        "en_US",
        std::time::SystemTime::UNIX_EPOCH,
    )
    .expect("session");
    novarocks_worker::ConnectorScanRuntime::new(
        execution_id,
        Arc::new(|handle| {
            Err(
                novarocks_worker::CatalogExecutionAccessError::ReadUnavailable {
                    catalog: handle.clone(),
                },
            )
        }),
        Arc::new(move |handle| {
            if handle == &expected {
                Ok(binding.clone())
            } else {
                Err(
                    novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                        catalog: handle.clone(),
                    },
                )
            }
        }),
        queues,
        session,
        Arc::new(|| Ok(None)),
        Arc::new(novarocks_worker::read_attempt::TaskReadBindingRegistry::new()),
        Arc::new(NoVendedStorage),
        crate::worker_test_support::test_scan_stream_host(),
    )
}

pub fn wire_catalog_handle(name: &str) -> catalog_dto::CatalogHandle {
    catalog_dto::CatalogHandle {
        catalog_name: name.to_string(),
        version: vec![9; 32],
    }
}

pub fn iceberg_writer_handle(value: String) -> write_dto::ConnectorWriterHandle {
    let payload = ConnectorEncodedPayload::new(
        synthetic_header(ConnectorCodecCategory::WriteHandle),
        Bytes::from(value),
    );
    write_dto::ConnectorWriterHandle {
        connector_payload: Some(encode_connector_payload_message(&payload)),
    }
}
