// SPDX-License-Identifier: Apache-2.0

use super::{
    GlueCatalog,
    handoff::{Action, ordinary},
    projection, read,
};
use crate::access_binding::IcebergReadBinding;
use crate::catalog::CatalogTableName;
use crate::catalog_control::registration;
use novarocks_connector_api::connector::ConnectorCatalogMutationOperation as Operation;
use novarocks_connector_types::{ConnectorError, OperationIdentity};

impl GlueCatalog {
    pub(crate) async fn prepare_registration(
        &self,
        operation: &Operation,
        binding: &IcebergReadBinding,
    ) -> Result<Action, ConnectorError> {
        let ctx = read::context(binding)?;
        let table = match operation {
            Operation::RegisterTable { table, .. } | Operation::UnregisterTable { table } => {
                CatalogTableName::new(table.namespace.clone(), table.table.clone())
            }
            _ => unreachable!("registration requires a table procedure"),
        };
        self.listing
            .run(
                ctx,
                self.selected(ctx, self.client.get_database(&table.namespace)),
            )
            .await
            .map_err(|e| super::handoff::missing(e, &table, true))?;

        if let Operation::RegisterTable {
            table_location,
            metadata_file_name,
            metadata_location,
            ..
        } = operation
        {
            let existing = registration::load(
                table_location,
                metadata_file_name.as_deref(),
                metadata_location.as_deref(),
                binding,
                ctx,
                &self.listing,
            )
            .await?;
            let owner = match ctx.identity() {
                OperationIdentity::Statement(identity) => Some(identity.user().as_ref()),
                OperationIdentity::Background => None,
            };
            let input = projection::table_input(
                &table.name,
                owner,
                &existing.metadata,
                &existing.pointer,
                Default::default(),
                self.client.settings.cache_metadata,
            )?;
            return Ok(Action::create(table, input));
        }

        // Unregistration only needs the catalog record. Do not open or delete
        // even a damaged table's metadata, manifests or data files.
        let record = self
            .listing
            .run(
                ctx,
                self.selected(ctx, self.client.get_table(&table.namespace, &table.name)),
            )
            .await
            .map_err(|e| super::handoff::missing(e, &table, false))?;
        ordinary(&record)?;
        Ok(Action::remove(
            table,
            read::metadata_location(&record).map(str::to_owned),
        ))
    }
}

#[cfg(test)]
mod tests;
