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

//! The connector-private seam between Iceberg's write domain and the neutral
//! write values the rest of the process moves.
//!
//! Both the adapter and the runtime it wraps are `pub(crate)`. No installed
//! role service returns one, and nothing outside this crate can obtain a
//! downcast, so a role host can move Iceberg write values without ever being
//! able to read or forge one.

use std::sync::Arc;

use novarocks_connector_api::connector::write_stack::{
    TypedConnectorWriteRuntime, WriteRuntimeAdapter,
};

use crate::commit::write_stack::domain::{
    IcebergCommitFragment, IcebergWriteCommitSession, IcebergWriterHandle,
};

/// One exact Iceberg catalog generation's write domain.
pub(crate) struct IcebergWriteRuntime {
    binding: novarocks_connector_types::ConnectorWriteBinding,
}

impl IcebergWriteRuntime {
    pub(crate) const fn new(binding: novarocks_connector_types::ConnectorWriteBinding) -> Self {
        Self { binding }
    }
}

impl TypedConnectorWriteRuntime for IcebergWriteRuntime {
    type CommitSession = IcebergWriteCommitSession;
    type WriterHandle = IcebergWriterHandle;
    type CommitFragment = IcebergCommitFragment;

    fn binding(&self) -> &novarocks_connector_types::ConnectorWriteBinding {
        &self.binding
    }
}

pub(crate) type IcebergWriteAdapter = WriteRuntimeAdapter<IcebergWriteRuntime>;

/// Build the connector-private adapter for one exact catalog generation.
pub(crate) fn build_write_adapter(
    binding: novarocks_connector_types::ConnectorWriteBinding,
) -> IcebergWriteAdapter {
    WriteRuntimeAdapter::new(Arc::new(IcebergWriteRuntime::new(binding)))
}
