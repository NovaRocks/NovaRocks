// SPDX-License-Identifier: Apache-2.0

//! The same caller and operation control follow all pages of a discovery request.
use novarocks_access_control::{AccessResult, Columns, Names, StatementAccess, TableName, Tables};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_query::system_tables::SystemTableError;

pub(crate) struct ListingAccess<'a> {
    access: &'a StatementAccess,
    context: &'a ConnectorRequestContext,
}

impl<'a> ListingAccess<'a> {
    pub(crate) fn new(access: &'a StatementAccess, context: &'a ConnectorRequestContext) -> Self {
        Self { access, context }
    }

    pub(super) async fn wait<T>(
        &self,
        operation: impl Future<Output = AccessResult<T>>,
    ) -> Result<T, SystemTableError> {
        let control = self.context.original_operation_control();
        control.check_active()?;
        tokio::select! {
            biased;
            () = self.context.stop().stopped() => Err(super::control_error(
                novarocks_scalar_types::CompileControlError::Cancelled,
            )),
            result = operation => {
                let visible = result?;
                control.check_active()?;
                Ok(visible)
            }
        }
    }

    pub(crate) async fn catalogs(&self, names: Names) -> Result<Names, SystemTableError> {
        self.wait(self.access.filter_catalogs(names)).await
    }

    pub(crate) async fn schemas(
        &self,
        catalog: &str,
        names: Names,
    ) -> Result<Names, SystemTableError> {
        self.wait(self.access.filter_schemas(catalog, names)).await
    }

    pub(crate) async fn tables(
        &self,
        catalog: &str,
        schema: &str,
        names: Names,
    ) -> Result<Names, SystemTableError> {
        if names.is_empty() {
            return Ok(names);
        }
        let tables: Tables = names
            .into_iter()
            .map(|name| TableName::new(schema, name))
            .collect();
        let visible = self
            .wait(self.access.filter_tables(catalog, tables))
            .await?;
        Ok(visible
            .into_iter()
            .filter(|table| table.schema == schema)
            .map(|table| table.table)
            .collect())
    }

    pub(super) async fn columns(
        &self,
        catalog: &str,
        columns: Columns,
    ) -> Result<Columns, SystemTableError> {
        if columns.is_empty() {
            return Ok(columns);
        }
        self.wait(self.access.filter_columns(catalog, columns))
            .await
    }
}
