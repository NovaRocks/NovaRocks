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

//! Read-only Iceberg catalog backed by a role-local Hive Metastore client.
// Design: ADR-0487 (docs/adr/ADR-0487-read-iceberg-hms-pointers-under-the-original-request.md)
use super::admission::{CatalogAdmissionTarget, CatalogOperation};
use super::error::{CatalogOutcome, CatalogUnsupported};
use super::{CatalogNamespaceName, CatalogTableName, NovaRocksCatalog, TableLoadError};
use crate::{access_binding::IcebergReadBinding, loaded_table::IcebergLoadedTable};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorListingCollector, ConnectorListingPageSize, ConnectorRequestContext,
    ListedRelationKind, RelationListing,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_hive_metastore::{Client, Table};
use std::sync::Arc;

pub(super) struct HiveCatalog {
    client: Arc<Client>,
    runtime: crate::iceberg::Runtime,
    publication_generation: super::publication::PublicationGeneration,
    evidence_policy: super::publication::CatalogEvidencePolicy,
    listing: Arc<super::listing_admission::ListingAdmission>,
}

impl std::fmt::Debug for HiveCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveCatalog").finish_non_exhaustive()
    }
}

fn unbound() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "Hive Metastore reads require the original request",
    )
}

fn context(binding: &IcebergReadBinding) -> Result<&ConnectorRequestContext, ConnectorError> {
    binding.request_context().ok_or_else(unbound)
}

pub(crate) fn relation(table: &Table) -> ListedRelationKind {
    match table.table_type.as_deref() {
        Some("VIRTUAL_VIEW") => ListedRelationKind::View,
        Some("MATERIALIZED_VIEW") => ListedRelationKind::MaterializedView,
        _ if table
            .parameters
            .as_ref()
            .and_then(|p| p.get("table_type"))
            .is_some_and(|value| value.eq_ignore_ascii_case("ICEBERG")) =>
        {
            ListedRelationKind::Table
        }
        _ => ListedRelationKind::ForeignTable,
    }
}

fn location(table: &Table) -> Result<&str, ConnectorError> {
    if relation(table) != ListedRelationKind::Table {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Hive Metastore object is not an Iceberg base table",
        )
        .with_public_failure_detail());
    }
    table
        .parameters
        .as_ref()
        .and_then(|p| p.get("metadata_location"))
        .map(String::as_str)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg table is missing metadata_location",
            )
            .with_public_failure_detail()
        })
}

fn collect(
    names: impl IntoIterator<Item = String>,
    bound: ConnectorListingPageSize,
) -> Result<Vec<String>, ConnectorError> {
    let mut collector = ConnectorListingCollector::new(bound)?;
    for name in names {
        collector.push(name)?;
    }
    Ok(super::names::sorted_unique(collector.finish()?))
}

impl HiveCatalog {
    pub(super) fn new(
        client: Arc<Client>,
        runtime: crate::iceberg::Runtime,
        evidence_policy: super::publication::CatalogEvidencePolicy,
    ) -> Self {
        Self {
            client,
            runtime,
            evidence_policy,
            publication_generation: Default::default(),
            listing: Default::default(),
        }
    }

    fn read_only(operation: CatalogOperation) -> CatalogUnsupported {
        CatalogUnsupported::new(format!(
            "Hive Metastore catalog is a read-only compatibility entry: {} is not supported; use an Iceberg REST catalog to write",
            operation.name()
        ))
    }

    fn refuse_operation(
        &self,
        operation: CatalogOperation,
        target: impl Into<CatalogAdmissionTarget>,
    ) -> CatalogUnsupported {
        self.admit_operation(&operation, &target.into())
            .expect_err("HMS mutation must be refused before side effects")
    }
}

#[async_trait]
impl NovaRocksCatalog for HiveCatalog {
    fn freeze_create_publication(
        &self,
        _request: super::catalog_request::CatalogCreatePublicationRequest,
    ) -> super::publication_send::PreparationResult<super::catalog_request::FrozenCatalogPublication>
    {
        Err(super::publication_send::PreparationFailure(
            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Hive Iceberg catalog is a read-only compatibility entry",
            ),
        ))
    }

    fn bind_publication_generation(
        &self,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
    ) -> Result<(), ConnectorError> {
        self.publication_generation.bind(generation)
    }

    async fn prepare_frozen_publication(
        &self,
        _request: crate::commit::model::FrozenRequest,
        _operation: super::admission::CatalogOperation,
        _staged_expectation: Option<super::StagedPublicationExpectation>,
        _descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        _generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        _preparation: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> super::publication_send::PreparationResult<super::publication_send::PreparedPublication>
    {
        Err(super::publication_send::PreparationFailure(
            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Hive Metastore catalog is a read-only compatibility entry",
            ),
        ))
    }

    fn positive_attribution_finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        novarocks_connector_api::connector::ExternalMutationFinalization::Complete
    }

    fn evidence_policy(&self) -> super::publication::CatalogEvidencePolicy {
        self.evidence_policy
    }

    fn listing_admission(&self) -> Arc<super::listing_admission::ListingAdmission> {
        Arc::clone(&self.listing)
    }

    fn implementation_name(&self) -> &'static str {
        "hive"
    }

    fn admit_operation(
        &self,
        operation: &CatalogOperation,
        target: &CatalogAdmissionTarget,
    ) -> Result<(), CatalogUnsupported> {
        operation.validate_target(target)?;
        Err(Self::read_only(*operation))
    }

    async fn list_namespaces(
        &self,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        Err(unbound())
    }
    async fn list_tables(
        &self,
        _namespace: CatalogNamespaceName,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        Err(unbound())
    }
    async fn namespace_exists(
        &self,
        _namespace: CatalogNamespaceName,
    ) -> Result<bool, ConnectorError> {
        Err(unbound())
    }
    async fn table_exists(&self, _table: CatalogTableName) -> Result<bool, ConnectorError> {
        Err(unbound())
    }
    async fn load_table(
        &self,
        _table: CatalogTableName,
    ) -> Result<IcebergLoadedTable, ConnectorError> {
        Err(unbound())
    }

    async fn list_namespaces_for_read(
        &self,
        binding: IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let ctx = context(&binding)?;
        self.listing
            .run(ctx, async {
                collect(self.client.databases(ctx).await?, bound)
            })
            .await
    }

    async fn list_tables_for_read(
        &self,
        namespace: CatalogNamespaceName,
        binding: IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let ctx = context(&binding)?;
        self.listing
            .run(ctx, async {
                let names = self.client.tables(ctx, &namespace.namespace).await?;
                collect(names.into_iter().map(|record| record.name), bound)
            })
            .await
    }

    async fn list_relations_for_read(
        &self,
        schemas: Vec<Arc<str>>,
        purpose: RelationListing,
        ctx: ConnectorRequestContext,
    ) -> Result<Option<Vec<super::CatalogListedRelation>>, ConnectorError> {
        // GetTableMeta does not include parameters. Column discovery must go
        // through the individually authorized table observation.
        if purpose == RelationListing::Columns {
            return Ok(None);
        }
        self.listing
            .run(&ctx, async {
                let mut entries = Vec::new();
                for schema in schemas {
                    if purpose == RelationListing::NativeTables {
                        // TrinoHiveCatalog asks the metastore for both writer spellings.
                        // Do not materialize every table in a mixed namespace.
                        const FILTER: &str = concat!(
                            r#"hive_filter_field_params__table_type = "iceberg" or "#,
                            r#"hive_filter_field_params__table_type = "ICEBERG""#,
                        );
                        let names = self
                            .client
                            .table_names_by_filter(&ctx, &schema, FILTER)
                            .await?;
                        entries.extend(names.into_iter().map(|name| {
                            super::CatalogListedRelation {
                                table: CatalogTableName::discovery(schema.clone(), name),
                                kind: ListedRelationKind::Table,
                                columns: None,
                            }
                        }));
                        continue;
                    }
                    for summary in self.client.tables(&ctx, &schema).await? {
                        let kind = match summary.table_type.as_str() {
                            "VIRTUAL_VIEW" => ListedRelationKind::View,
                            "MATERIALIZED_VIEW" => ListedRelationKind::MaterializedView,
                            _ => ListedRelationKind::Table,
                        };
                        entries.push(super::CatalogListedRelation {
                            table: CatalogTableName::discovery(schema.clone(), summary.name),
                            kind,
                            columns: None,
                        });
                    }
                }
                Ok(Some(entries))
            })
            .await
    }

    async fn schema_definition(
        &self,
        request: &novarocks_connector_api::connector::ConnectorNamespaceRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorSchemaDefinition, ConnectorError> {
        use novarocks_connector_api::connector::{ConnectorSchemaDefinition, ConnectorSchemaOwner};
        use novarocks_connector_types::ConnectorErrorKind;
        let ctx = &request.context;
        let db = self
            .client
            .database(ctx, &request.namespace.namespace)
            .await?
            .ok_or_else(|| {
                ConnectorError::new(ConnectorErrorKind::NotFound, "Iceberg schema not found")
            })?;
        let owner = match (db.owner, db.owner_type) {
            // ThriftMetastoreUtil.fromMetastoreApiDatabase in Trino 484.
            (None, _) => ConnectorSchemaOwner::Role("PUBLIC".into()),
            // HMS PrincipalType USER and ROLE, respectively.
            (Some(name), Some(1)) => ConnectorSchemaOwner::User(name),
            (Some(name), Some(2)) => ConnectorSchemaOwner::Role(name),
            (Some(_), _) => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "Invalid HMS schema owner type",
                ));
            }
        };
        Ok(ConnectorSchemaDefinition {
            location: db.location,
            owner: Some(owner),
        })
    }

    async fn namespace_exists_for_read(
        &self,
        namespace: CatalogNamespaceName,
        binding: IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        Ok(self
            .client
            .database(context(&binding)?, &namespace.namespace)
            .await?
            .is_some())
    }

    async fn table_exists_for_read(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        Ok(self
            .client
            .table(context(&binding)?, &table.namespace, &table.name)
            .await?
            .is_some())
    }

    async fn load_table_for_read(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
    ) -> Result<IcebergLoadedTable, ConnectorError> {
        self.observe_table_for_read(table, binding, super::SnapshotLoading::All)
            .await
            .map_err(Into::into)
    }

    async fn observe_table_for_read(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
        _snapshots: super::SnapshotLoading,
    ) -> Result<IcebergLoadedTable, TableLoadError> {
        let record = self
            .client
            .table(context(&binding)?, &table.namespace, &table.name)
            .await
            .map_err(ConnectorError::from)?
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    format!("Iceberg table {table} does not exist"),
                )
            })?;
        let pointer = location(&record).map_err(TableLoadError::Target)?;
        super::pointer::load(&table, pointer, binding, self.runtime.clone()).await
    }

    async fn list_views_for_request(
        &self,
        _namespace: CatalogNamespaceName,
        _context: novarocks_connector_api::connector::ConnectorRequestContext,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        // Not admitted as a listing: there is nothing to list.
        Err(super::views_unsupported("list_views"))
    }

    async fn view_exists_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        self.view_exists(view).await
    }

    async fn load_view_document_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        self.load_view_document(view).await
    }

    async fn view_exists(&self, _view: CatalogTableName) -> Result<bool, ConnectorError> {
        Err(super::views_unsupported("view_exists"))
    }

    async fn list_views(
        &self,
        _namespace: CatalogNamespaceName,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        Err(super::views_unsupported("list_views"))
    }

    async fn load_view_document(
        &self,
        _view: CatalogTableName,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        Err(super::views_unsupported("load_view"))
    }

    async fn anchor_written_metadata(
        &self,
        _table: CatalogTableName,
        _metadata_location: Arc<str>,
    ) -> CatalogOutcome<CatalogTableName> {
        CatalogOutcome::Unsupported(
            self.refuse_operation(CatalogOperation::AnchorWrittenMetadata, _table),
        )
    }
}
