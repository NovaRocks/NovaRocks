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

//! Iceberg's adapter between public read carriers and its private wire codec.

use std::sync::Arc;

use bytes::Bytes;
use novarocks_connector_api::connector::read_stack::adapter::{
    ReadRuntimeAdapter, TypedConnectorReadRuntime,
};
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadColumnHandle, ConnectorReadRelation, ConnectorReadSplit, ConnectorReadSplitFacts,
    ConnectorReadTransactionHandle,
};
use novarocks_connector_api::connector::{
    ConnectorDecodeContext, ConnectorReadWireDecoder, ConnectorReadWireEncoder,
};
use novarocks_connector_types::{
    ConnectorCodecCategory, ConnectorCodecError, ConnectorCodecErrorKind, ConnectorDecodeLedger,
    ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorFieldPath,
    ConnectorReadRelationPayload, ConnectorReadSplitCategory, ConnectorReadSplitPayload,
};

use crate::connector_types::{IcebergReadTypes, IcebergReadView};
use crate::typed_read::runtime::IcebergReadExecution;

use super::{HiveTransactionHandle, IcebergColumnHandle, IcebergReadSplit, IcebergRuntimeRelation};

mod program_fields;
mod program_recipe;
pub(crate) use program_fields::public_read_schema;
#[cfg(test)]
pub(crate) use program_fields::system_public_read_schema;
pub use program_recipe::IcebergReadRecipeCompiler;

#[derive(Clone)]
pub struct IcebergConnectorReadWireAdapter<P>
where
    P: TypedConnectorReadRuntime<
            Table = IcebergRuntimeRelation,
            Execution = IcebergReadExecution,
            Column = IcebergColumnHandle,
            Transaction = HiveTransactionHandle,
            Split = IcebergReadSplit,
        >,
{
    adapter: ReadRuntimeAdapter<P>,
    owner: Arc<str>,
}

impl<P> IcebergConnectorReadWireAdapter<P>
where
    P: TypedConnectorReadRuntime<
            Table = IcebergRuntimeRelation,
            Execution = IcebergReadExecution,
            Column = IcebergColumnHandle,
            Transaction = HiveTransactionHandle,
            Split = IcebergReadSplit,
        >,
{
    pub fn new(adapter: ReadRuntimeAdapter<P>) -> Self {
        Self {
            owner: Arc::from(adapter.binding().descriptor().catalog_name.as_str()),
            adapter,
        }
    }

    fn invalid(&self, path: ConnectorFieldPath, detail: impl AsRef<str>) -> ConnectorCodecError {
        ConnectorCodecError::new(path, ConnectorCodecErrorKind::InvalidValue, detail)
    }

    fn inconsistent(
        &self,
        path: ConnectorFieldPath,
        detail: impl AsRef<str>,
    ) -> ConnectorCodecError {
        ConnectorCodecError::new(path, ConnectorCodecErrorKind::InconsistentFields, detail)
    }

    fn private_rejection(&self, error: ConnectorCodecError) -> ConnectorCodecError {
        if error.compile_control_error().is_some()
            || matches!(
                error.kind(),
                ConnectorCodecErrorKind::Domain(_) | ConnectorCodecErrorKind::Capacity
            )
        {
            return error.with_path(ConnectorFieldPath::root("connector_payload"));
        }
        ConnectorCodecError::new(
            ConnectorFieldPath::root("connector_payload"),
            error.kind().clone(),
            format!("{}: {}", error.path(), error.detail()),
        )
    }

    fn header(&self, category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
        let binding = self.adapter.binding();
        ConnectorEnvelopeHeader::new(
            binding.descriptor().connector_name.clone(),
            binding.catalog_handle().clone(),
            category,
        )
    }

    fn envelope(
        &self,
        category: ConnectorCodecCategory,
        payload: Bytes,
    ) -> ConnectorEncodedPayload {
        ConnectorEncodedPayload::new(self.header(category), payload)
    }

    fn decode_private<T>(
        &self,
        payload: &ConnectorEncodedPayload,
        category: ConnectorCodecCategory,
        control: &dyn novarocks_scalar_types::PureCompileControl,
        decode: impl FnOnce(&[u8], &mut ConnectorDecodeContext<'_>) -> Result<T, ConnectorCodecError>,
    ) -> Result<T, ConnectorCodecError> {
        let header = self.header(category);
        payload
            .header()
            .validate_expected(header.connector_name(), header.catalog(), header.category())
            .map_err(|error| self.private_rejection(error))?;
        let limits = crate::wire::read::decode_limits(payload.payload().len())?;
        let mut ledger = ConnectorDecodeLedger::new(limits);
        let mut context = ConnectorDecodeContext::try_new_for_read(&header, &mut ledger, control)?;
        decode(payload.payload().as_ref(), &mut context)
            .map_err(|error| self.private_rejection(error))
    }
}

impl<P> ConnectorReadWireDecoder for IcebergConnectorReadWireAdapter<P>
where
    P: TypedConnectorReadRuntime<
            Table = IcebergRuntimeRelation,
            Execution = IcebergReadExecution,
            Column = IcebergColumnHandle,
            Transaction = HiveTransactionHandle,
            Split = IcebergReadSplit,
        >,
{
    fn owner(&self) -> &str {
        &self.owner
    }

    fn decode_relation_payload(
        &self,
        relation: &ConnectorReadRelationPayload,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadRelation, ConnectorCodecError> {
        let view = self.decode_private(
            relation.view(),
            ConnectorCodecCategory::ReadView,
            control,
            |payload, context| IcebergReadTypes::wire_codecs().decode_read_view(payload, context),
        )?;
        let (table, execution) = self.decode_private(
            relation.table(),
            ConnectorCodecCategory::ReadTable,
            control,
            |payload, context| IcebergReadTypes::wire_codecs().decode_table(payload, context),
        )?;
        let public_kind = relation.kind();
        if table.kind() != public_kind {
            return Err(self.inconsistent(
                ConnectorFieldPath::root("catalog_table_handle").field("relation"),
                "public relation category does not match the Iceberg private table payload",
            ));
        }
        let decoded = ConnectorReadRelation::new(
            public_kind,
            self.adapter.wrap_table(table),
            self.adapter.wrap_transaction(*view.transaction()),
        );
        self.adapter
            .bind_read_execution(decoded, execution)
            .map_err(|error| {
                self.invalid(
                    ConnectorFieldPath::root("relation").field("execution"),
                    error.to_string(),
                )
            })
    }

    fn decode_column_payload(
        &self,
        column: &ConnectorEncodedPayload,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadColumnHandle, ConnectorCodecError> {
        let column = self.decode_private(
            column,
            ConnectorCodecCategory::ReadColumn,
            control,
            |payload, context| IcebergReadTypes::wire_codecs().decode_column(payload, context),
        )?;
        Ok(self.adapter.wrap_column(column))
    }

    fn decode_transaction_payload(
        &self,
        transaction: &ConnectorEncodedPayload,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadTransactionHandle, ConnectorCodecError> {
        let view = self.decode_private(
            transaction,
            ConnectorCodecCategory::ReadView,
            control,
            |payload, context| IcebergReadTypes::wire_codecs().decode_read_view(payload, context),
        )?;
        Ok(self.adapter.wrap_transaction(*view.transaction()))
    }

    fn decode_split_payload(
        &self,
        split: &ConnectorReadSplitPayload,
        facts: &ConnectorReadSplitFacts,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadSplit, ConnectorCodecError> {
        let decoded = self.decode_private(
            split.connector_payload(),
            ConnectorCodecCategory::ReadSplit,
            control,
            |payload, context| {
                IcebergReadTypes::wire_codecs().decode_split(payload, facts, context)
            },
        )?;
        if split_category(&decoded) != split.category() {
            return Err(self.inconsistent(
                ConnectorFieldPath::root("connector_split").field("category"),
                "public split category does not match the Iceberg private split payload",
            ));
        }
        Ok(self.adapter.wrap_split(decoded))
    }
}

impl<P> ConnectorReadWireEncoder for IcebergConnectorReadWireAdapter<P>
where
    P: TypedConnectorReadRuntime<
            Table = IcebergRuntimeRelation,
            Execution = IcebergReadExecution,
            Column = IcebergColumnHandle,
            Transaction = HiveTransactionHandle,
            Split = IcebergReadSplit,
        >,
{
    fn owner(&self) -> &str {
        &self.owner
    }

    fn encode_relation_payload(
        &self,
        relation: &ConnectorReadRelation,
    ) -> Result<ConnectorReadRelationPayload, ConnectorCodecError> {
        let table = self.adapter.table(relation.table()).map_err(|error| {
            self.invalid(
                ConnectorFieldPath::root("relation").field("table"),
                error.to_string(),
            )
        })?;
        let transaction = self
            .adapter
            .transaction(relation.transaction())
            .map_err(|error| {
                self.invalid(
                    ConnectorFieldPath::root("relation").field("transaction"),
                    error.to_string(),
                )
            })?;
        if table.kind() != relation.kind() {
            return Err(self.inconsistent(
                ConnectorFieldPath::root("relation").field("kind"),
                "relation category does not match the Iceberg table handle",
            ));
        }

        let execution_path = ConnectorFieldPath::root("relation").field("execution");
        let execution = self
            .adapter
            .read_execution(relation)
            .map_err(|error| self.invalid(execution_path.clone(), error.to_string()))?
            .ok_or_else(|| self.invalid(execution_path, "Iceberg read execution was not frozen"))?;
        let table_bytes = IcebergReadTypes::wire_codecs()
            .encode_table(table, *execution)
            .map_err(|error| self.private_rejection(error))?;
        let table_payload = self.envelope(ConnectorCodecCategory::ReadTable, table_bytes);
        let view_bytes = IcebergReadTypes::wire_codecs()
            .encode_read_view(&IcebergReadView::new(*transaction))
            .map_err(|error| self.private_rejection(error))?;
        Ok(ConnectorReadRelationPayload::new(
            relation.kind(),
            table_payload,
            self.envelope(ConnectorCodecCategory::ReadView, view_bytes),
        ))
    }

    fn encode_column_payload(
        &self,
        column: &ConnectorReadColumnHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError> {
        let column = self.adapter.column(column).map_err(|error| {
            self.invalid(ConnectorFieldPath::root("column_handle"), error.to_string())
        })?;
        let bytes = IcebergReadTypes::wire_codecs()
            .encode_column(column)
            .map_err(|error| self.private_rejection(error))?;
        Ok(self.envelope(ConnectorCodecCategory::ReadColumn, bytes))
    }

    fn encode_transaction_payload(
        &self,
        transaction: &ConnectorReadTransactionHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError> {
        let transaction = self.adapter.transaction(transaction).map_err(|error| {
            self.invalid(
                ConnectorFieldPath::root("transaction_handle"),
                error.to_string(),
            )
        })?;
        let bytes = IcebergReadTypes::wire_codecs()
            .encode_read_view(&IcebergReadView::new(*transaction))
            .map_err(|error| self.private_rejection(error))?;
        Ok(self.envelope(ConnectorCodecCategory::ReadView, bytes))
    }

    fn encode_split_payload(
        &self,
        split: &ConnectorReadSplit,
    ) -> Result<ConnectorReadSplitPayload, ConnectorCodecError> {
        let value = self.adapter.split(split).map_err(|error| {
            self.invalid(
                ConnectorFieldPath::root("connector_split"),
                error.to_string(),
            )
        })?;
        let bytes = IcebergReadTypes::wire_codecs()
            .encode_split(value)
            .map_err(|error| self.private_rejection(error))?;
        Ok(ConnectorReadSplitPayload::new(
            split_category(value),
            self.envelope(ConnectorCodecCategory::ReadSplit, bytes),
        ))
    }
}

const fn split_category(split: &IcebergReadSplit) -> ConnectorReadSplitCategory {
    match split {
        IcebergReadSplit::Data(_) => ConnectorReadSplitCategory::Data,
        IcebergReadSplit::TableChanges(_) => ConnectorReadSplitCategory::TableChanges,
        IcebergReadSplit::ChangeWindow(_) => ConnectorReadSplitCategory::ChangeWindow,
        IcebergReadSplit::SystemManifest(_) => ConnectorReadSplitCategory::SystemManifest,
        IcebergReadSplit::SystemRelation(_) => ConnectorReadSplitCategory::SystemRelation,
    }
}
