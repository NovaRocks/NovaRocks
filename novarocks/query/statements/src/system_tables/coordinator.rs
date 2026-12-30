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

use super::ListingAccess;
use super::construction::RowStage;

#[path = "metadata_provider.rs"]
mod metadata_provider;
use super::source::{StatementSystemTableSource, SystemValueRef};
use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorOperationControl;

use crate::system_tables::{
    SystemTableError, SystemTableProvider, SystemTableRegistry, SystemTableRequest,
    SystemTableSnapshot,
};
use novarocks_sql::system_table::SystemTableBinding;
use std::sync::Arc;

// Design: ADR-0428 (docs/adr/ADR-0428-resolve-upstream-materialized-views-from-state-bindings.md)
pub fn materialized_view_states_registration() -> crate::system_tables::SystemTableRegistration {
    use crate::system_tables::{SystemTableRegistration, SystemTableScope};
    use arrow::datatypes::{DataType, Field, TimeUnit};
    use novarocks_scalar_types::FunctionValueType;
    use novarocks_sql::system_table::SystemTableColumn;
    let text_list = DataType::List(Arc::new(Field::new("item", DataType::Utf8View, false)));
    let columns = [
        ("catalog_name", DataType::Utf8View, false),
        ("schema_name", DataType::Utf8View, false),
        ("name", DataType::Utf8View, false),
        (
            "last_refresh_time",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        ),
        ("last_refresh_rows", DataType::Int64, true),
        ("manageability", DataType::Utf8View, false),
        ("manageability_reason", DataType::Utf8View, true),
        ("base_tables", text_list.clone(), false),
        ("upstream_materialized_views", text_list, true),
        ("target_uuid", DataType::Utf8View, true),
        ("data_eligibility", DataType::Utf8View, true),
    ]
    .into_iter()
    .map(|(name, ty, nullable)| SystemTableColumn {
        name: name.into(),
        hidden: false,
        value_type: FunctionValueType::new(ty, nullable),
    })
    .collect::<Vec<_>>();
    SystemTableRegistration {
        scope: SystemTableScope::System,
        schema: "runtime".into(),
        table: "materialized_view_states".into(),
        columns: columns.into(),
        key_columns: Arc::from([0, 1, 2]),
    }
}
pub struct CoordinatorSystemTableProvider {
    registry: Arc<SystemTableRegistry>,
    source: Arc<dyn StatementSystemTableSource>,
}
impl CoordinatorSystemTableProvider {
    pub fn new(
        registry: Arc<SystemTableRegistry>,
        source: Arc<dyn StatementSystemTableSource>,
    ) -> Self {
        Self { registry, source }
    }
}
pub struct Batches<'a> {
    provider: &'a CoordinatorSystemTableProvider,
    request: &'a SystemTableRequest<'a>,
    rows: usize,
    access: novarocks_access_control::StatementAccess,
}
impl<'a> Batches<'a> {
    fn new(
        provider: &'a CoordinatorSystemTableProvider,
        request: &'a SystemTableRequest<'a>,
    ) -> Result<Self, SystemTableError> {
        Ok(Self {
            access: provider.source.access()?,
            provider,
            request,
            rows: 0,
        })
    }
    fn listing(&self) -> ListingAccess<'_> {
        ListingAccess::new(&self.access, self.request.context)
    }
    pub async fn push<const N: usize>(
        &mut self,
        values: &[Option<&str>; N],
    ) -> Result<(), SystemTableError> {
        self.push_values(&values.map(SystemValueRef::from)).await
    }
    pub async fn push_values(
        &mut self,
        values: &[SystemValueRef<'_>],
    ) -> Result<(), SystemTableError> {
        self.request
            .context
            .original_operation_control()
            .check_active()?;
        if self.provider.source.stage_row(values)? == RowStage::FlushRequired {
            self.flush().await?;
            if self.provider.source.stage_row(values)? != RowStage::Staged {
                return Err(SystemTableError::Internal(
                    "empty system-table batch cannot accept one row".into(),
                ));
            }
        }
        self.rows = self
            .rows
            .checked_add(1)
            .ok_or_else(|| SystemTableError::Internal("system-table row count overflow".into()))?;
        if self.rows == self.request.batch_target_rows {
            self.flush().await?;
        }
        Ok(())
    }
    async fn flush(&mut self) -> Result<(), SystemTableError> {
        if self.rows == 0 {
            return Ok(());
        }
        self.provider.source.materialize_batch().await?;
        self.rows = 0;
        Ok(())
    }
    async fn finish(mut self) -> Result<SystemTableSnapshot, SystemTableError> {
        self.flush().await?;
        self.provider.source.finish_snapshot().await
    }
}
#[async_trait]
impl SystemTableProvider for CoordinatorSystemTableProvider {
    async fn snapshot(
        &self,
        request: &SystemTableRequest<'_>,
    ) -> Result<SystemTableSnapshot, SystemTableError> {
        request
            .context
            .original_operation_control()
            .check_active()?;
        self.source
            .begin_snapshot(Arc::clone(&request.declaration), &request.required_columns)?;
        let mut batches = Batches::new(self, request)?;
        if request.key_constraint.is_none() {
            return batches.finish().await;
        }
        match (
            &request.declaration.binding,
            request.declaration.schema.as_str(),
            request.declaration.table.as_str(),
        ) {
            (
                SystemTableBinding::System,
                "runtime",
                "nodes" | "queries" | "optimizer_rule_stats",
            ) => {
                let observation = self.source.runtime_metadata().ok_or_else(|| {
                    SystemTableError::Internal("runtime observation owner is not installed".into())
                })?;
                let metadata = observation.metadata;
                match &*request.declaration.table {
                    "nodes" => {
                        metadata
                            .nodes(&mut batches, request, observation.capacity)
                            .await?
                    }
                    "queries" => {
                        let access = batches.access.clone();
                        metadata.queries(&mut batches, request, &access).await?
                    }
                    _ => metadata.optimizer_rules(&mut batches, request).await?,
                }
            }
            (SystemTableBinding::Catalog(_), "system", "iceberg_tables")
            | (_, "information_schema", _)
            | (SystemTableBinding::System, "jdbc", _) => {
                self.discovery_snapshot(&mut batches, request).await?;
            }
            _ => {
                self.source
                    .project_product_rows(request, &mut batches)
                    .await?
            }
        }
        batches.finish().await
    }
}
