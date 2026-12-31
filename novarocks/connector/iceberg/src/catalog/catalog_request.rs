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

//! Exact artifactless requests. Freezing is pure; session and authentication
//! preparation run only after the publication journal has claimed the entry.

use super::admission::{CatalogAdmissionTarget, CatalogOperation};
use super::{CatalogCreateIntent, CatalogNamespaceName, CatalogTableName};
use crate::commit::publication_descriptor::{AttributionPlan, PublicationDescriptor};
use crate::iceberg::{Error, ErrorKind, Result, TableCreation};
use crate::rest_protocol::evidence::AttributionExpectation;
use crate::rest_protocol::mutation::prepared::MutationRoute;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Local definition facts; freezing this request cannot acquire live I/O.
pub(crate) struct CatalogCreatePublicationRequest {
    pub(crate) operation_id: [u8; 16],
    pub(crate) namespace: CatalogNamespaceName,
    pub(crate) creation: TableCreation,
    pub(crate) no_op_if_exists: bool,
}

pub(crate) enum CatalogPublicationRequest {
    Handoff(super::glue::handoff::Action),
    RenameTable {
        source: CatalogTableName,
        destination: CatalogTableName,
    },
    RegisterTable {
        table: CatalogTableName,
        pointer: String,
        uuid: uuid::Uuid,
    },
    CreateNamespace {
        namespace: CatalogNamespaceName,
        properties: HashMap<String, String>,
        no_op_if_exists: bool,
    },
    DropNamespace {
        namespace: CatalogNamespaceName,
        no_op_if_missing: bool,
    },
    CreateTable {
        namespace: CatalogNamespaceName,
        creation: TableCreation,
        no_op_if_exists: bool,
    },
    StageCreate {
        namespace: CatalogNamespaceName,
        creation: TableCreation,
    },
    DropTable {
        table: CatalogTableName,
        no_op_if_missing: bool,
        purge: bool,
        capture: Option<super::CatalogDropTableReceipt>,
    },
    PurgeTable {
        table: CatalogTableName,
        uuid: uuid::Uuid,
    },
    CreateView {
        namespace: CatalogNamespaceName,
        creation: super::view_request::ViewCreate,
    },
    ReplaceView(super::view_request::ValidatedViewReplace),
    SetViewOwner(crate::rest_protocol::mutation::CommitViewRequest),
    CommitMaterializedView(crate::rest_protocol::mutation::CommitViewRequest),
    DropView(CatalogTableName),
    RenameView {
        source: CatalogTableName,
        destination: CatalogTableName,
    },
}

/// Response data only. The journal remains the sole owner of the conclusion.
#[derive(Clone, Default)]
pub(crate) struct CatalogResponseDocument(Arc<Mutex<Option<Vec<u8>>>>);
impl CatalogResponseDocument {
    pub(crate) fn retain(&self, document: Option<Vec<u8>>) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = document;
    }
    pub(crate) fn take(&self) -> Option<Vec<u8>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

/// Constructible only by an actual frozen table drop with explicit policy.
#[derive(Clone)]
pub(crate) struct DropPublicationScope {
    targets: Vec<String>,
    target: Arc<str>,
    capture: super::CatalogDropTableReceipt,
}
impl DropPublicationScope {
    pub(crate) fn proves_capture(
        &self,
        target: &str,
        capture: &super::CatalogDropTableReceipt,
    ) -> bool {
        self.target.as_ref() == target && self.capture == *capture
    }
    pub(crate) fn matches_targets(&self, targets: &[String]) -> bool {
        self.targets == targets
    }
}

enum Protocol {
    Rest(MutationRoute, Box<AttributionExpectation>),
    Glue(
        Box<CatalogPublicationRequest>,
        Option<Box<super::DropSource>>,
    ),
}

pub(crate) struct FrozenCatalogPublication {
    operation_id: [u8; 16],
    pub(super) operation: CatalogOperation,
    pub(super) target: CatalogAdmissionTarget,
    protocol: Protocol,
    request: Vec<u8>,
    pub(super) stage_create: bool,
    pub(super) keep_document: bool,
    namespace_no_op: Option<bool>,
    table_create_no_op: Option<bool>,
    table_drop_policy: Option<(bool, bool)>,
    table_drop_capture: Option<super::CatalogDropTableReceipt>,
    purge_table_uuid: Option<uuid::Uuid>,
    attribution: AttributionPlan,
}
impl FrozenCatalogPublication {
    /// The first load must use the actual table returned by the CREATE.
    pub(crate) fn returning_created_table(mut self) -> Self {
        self.keep_document = true;
        self
    }

    pub(crate) fn drop_scope(&self) -> Option<DropPublicationScope> {
        if matches!(self.protocol, Protocol::Glue(..))
            || self.operation != CatalogOperation::DropTable
            || !self.table_drop_policy?.1
        {
            return None;
        }
        let capture = self.table_drop_capture.as_ref()?;
        if capture.table_uuid.is_none()
            || capture.table_location.is_none()
            || capture.last_updated_ms <= 0
        {
            return None;
        }
        let CatalogAdmissionTarget::Table(target) = &self.target else {
            return None;
        };
        Some(DropPublicationScope {
            targets: self.targets(),
            target: target.canonical(),
            capture: capture.clone(),
        })
    }
    pub(crate) fn targets(&self) -> Vec<String> {
        // Bind the actual operation, structured name and local policy even
        // when two endpoints use identical empty HTTP bodies. Display names
        // are ambiguous (namespace "db.t" versus table {db, t}).
        let target = match &self.target {
            CatalogAdmissionTarget::Namespace(namespace) => serde_json::json!({
                "kind": "namespace", "namespace": namespace.namespace.as_ref(),
            }),
            CatalogAdmissionTarget::Table(table) => serde_json::json!({
                "kind": "table", "namespace": table.namespace.as_ref(), "name": table.name.as_ref(),
            }),
        };
        let mut scope = serde_json::json!({
            "catalog-request-scope-version": 1,
            "operation": self.operation.name(), "target": target,
            "namespace-no-op": self.namespace_no_op,
        });
        if let Protocol::Rest(MutationRoute::RenameTable(destination), _) = &self.protocol {
            scope["destination"] = serde_json::json!(destination);
        }
        if let Some(no_op) = self.table_create_no_op {
            scope["table-create-no-op"] = no_op.into();
        }
        if let Some((no_op, purge)) = self.table_drop_policy {
            scope["table-drop-no-op"] = no_op.into();
            scope["table-drop-purge"] = purge.into();
            scope["table-drop-capture"] = self.table_drop_capture.as_ref().map(|capture| serde_json::json!({
                "uuid": capture.table_uuid.as_deref(), "location": capture.table_location.as_deref(),
                "metadata-location": capture.metadata_location.as_deref(), "last-updated-ms": capture.last_updated_ms,
            })).unwrap_or(serde_json::Value::Null);
        }
        if let Some(uuid) = self.purge_table_uuid {
            scope["purge-table-uuid"] = uuid.to_string().into();
        }
        vec![scope.to_string()]
    }
    pub(crate) fn request_bytes(&self) -> &[u8] {
        &self.request
    }
    pub(super) fn rest_protocol(&self) -> Result<(MutationRoute, AttributionExpectation)> {
        match &self.protocol {
            Protocol::Rest(route, expectation) => Ok((route.clone(), expectation.as_ref().clone())),
            _ => Err(Error::new(
                ErrorKind::DataInvalid,
                "Expected a REST catalog request",
            )),
        }
    }

    pub(crate) fn attach_drop(&mut self, source: Option<Box<super::DropSource>>) {
        if let Protocol::Glue(_, slot) = &mut self.protocol {
            *slot = source
        }
    }
    pub(super) fn into_glue(
        self,
    ) -> Result<(CatalogPublicationRequest, Option<Box<super::DropSource>>)> {
        match self.protocol {
            Protocol::Glue(request, source) => Ok((*request, source)),
            _ => Err(Error::new(
                ErrorKind::DataInvalid,
                "Expected a Glue catalog request",
            )),
        }
    }
    pub(crate) fn attribution(&self) -> &AttributionPlan {
        &self.attribution
    }
    pub(super) fn namespace_no_op(
        &self,
        exists: bool,
    ) -> super::publication_send::PreparationResult<bool> {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind,
        };
        let satisfied = match self.operation {
            CatalogOperation::CreateNamespace => exists,
            CatalogOperation::DropNamespace => !exists,
            _ => {
                return Err(super::publication_send::PreparationFailure(
                    ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::InvalidRequest,
                        "Namespace precondition requires an actual namespace operation",
                    ),
                ));
            }
        };
        if !satisfied {
            return Ok(false);
        }
        if self.namespace_no_op == Some(true) {
            return Ok(true);
        }
        Err(super::publication_send::PreparationFailure(
            ConnectorMutationFailure::new(
                if exists {
                    ConnectorMutationFailureKind::AlreadyExists
                } else {
                    ConnectorMutationFailureKind::NotFound
                },
                if exists {
                    "Iceberg namespace already exists"
                } else {
                    "Iceberg namespace does not exist"
                },
            ),
        ))
    }
    pub(crate) fn validate_descriptor(&self, descriptor: &PublicationDescriptor) -> Result<()> {
        descriptor.validate_catalog(
            self.operation_id,
            self.targets(),
            self.request_bytes().to_vec(),
            self.attribution.clone(),
        )
    }
}

impl CatalogPublicationRequest {
    pub(super) fn freeze_glue(
        self,
        operation_id: [u8; 16],
        catalog_id: Option<&str>,
    ) -> Result<FrozenCatalogPublication> {
        let mut namespace_no_op = None;
        let mut table_create_no_op = None;
        let mut table_drop_policy = None;
        let mut table_drop_capture = None;
        let (operation, target, body) = match &self {
            Self::Handoff(action) => (
                if action.input.is_some() {
                    CatalogOperation::RegisterTable
                } else {
                    CatalogOperation::UnregisterTable
                },
                action.table.clone().into(),
                serde_json::json!({"pointer":action.pointer, "projection":action.input.as_ref().map(|input| serde_json::json!({
                    "parameters":input.parameters(), "owner":input.owner(), "location":input.storage_descriptor().and_then(|sd| sd.location())
                }))}),
            ),
            Self::CreateNamespace {
                namespace,
                properties,
                no_op_if_exists,
            } => {
                namespace_no_op = Some(*no_op_if_exists);
                (
                    CatalogOperation::CreateNamespace,
                    namespace.clone().into(),
                    serde_json::json!(properties),
                )
            }
            Self::DropNamespace {
                namespace,
                no_op_if_missing,
            } => {
                namespace_no_op = Some(*no_op_if_missing);
                (
                    CatalogOperation::DropNamespace,
                    namespace.clone().into(),
                    serde_json::Value::Null,
                )
            }
            Self::CreateTable {
                namespace,
                creation,
                no_op_if_exists,
            } => {
                table_create_no_op = Some(*no_op_if_exists);
                (
                    CatalogOperation::CreateTable(CatalogCreateIntent::EmptyTable),
                    CatalogTableName::new(Arc::clone(&namespace.namespace), creation.name.clone())
                        .into(),
                    serde_json::json!({
                       "location":creation.location,"schema":creation.schema,"partition-spec":creation.partition_spec,
                       "sort-order":creation.sort_order,"properties":creation.properties,"format-version":creation.format_version as u8
                    }),
                )
            }
            Self::DropTable {
                table,
                no_op_if_missing,
                purge,
                capture,
            } => {
                table_drop_policy = Some((*no_op_if_missing, *purge));
                table_drop_capture = capture.clone();
                (
                    CatalogOperation::DropTable,
                    table.clone().into(),
                    serde_json::json!({"purge":purge,"if-missing":no_op_if_missing,"pointer":capture.as_ref().and_then(|v|v.metadata_location.as_deref())}),
                )
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    "Unsupported Glue catalog operation",
                ));
            }
        };
        operation
            .validate_target(&target)
            .map_err(|e| Error::new(ErrorKind::DataInvalid, e.message()))?;
        let request =
            encode(&serde_json::json!({"catalog":"glue","account":catalog_id,"body":body}))?;
        Ok(FrozenCatalogPublication {
            operation_id,
            operation,
            target,
            protocol: Protocol::Glue(Box::new(self), None),
            request,
            stage_create: false,
            keep_document: false,
            namespace_no_op,
            table_create_no_op,
            table_drop_policy,
            table_drop_capture,
            purge_table_uuid: None,
            attribution: AttributionPlan::ObserveOnly,
        })
    }

    pub(crate) fn freeze(self, operation_id: [u8; 16]) -> Result<FrozenCatalogPublication> {
        use crate::rest_protocol::mutation::{
            CommitViewRequest, CreateViewRequest, RenameViewRequest,
        };
        use crate::rest_protocol::wire::{CreateNamespaceRequest, CreateTableRequest};
        let mut attribution = AttributionPlan::ObserveOnly;
        let mut stage_create = false;
        let mut keep_document = matches!(&self, Self::CommitMaterializedView(_));
        let mut table_create_no_op = None;
        let mut table_drop_policy = None;
        let mut table_drop_capture = None;
        let mut purge_table_uuid = None;
        let mut namespace_no_op = None;
        let (operation, target, route, expectation, request) = match self {
            Self::RenameTable {
                source,
                destination,
            } => {
                let source_ident = super::rest::names::table(&source).map_err(invalid_target)?;
                let destination =
                    super::rest::names::table(&destination).map_err(invalid_target)?;
                let body =
                    encode(&serde_json::json!({"source":source_ident,"destination":destination}))?;
                (
                    CatalogOperation::RenameTable,
                    source.into(),
                    MutationRoute::RenameTable(destination),
                    AttributionExpectation::rename_table(),
                    body,
                )
            }
            Self::RegisterTable {
                table,
                pointer,
                uuid,
            } => {
                let ident = super::rest::names::table(&table).map_err(invalid_target)?;
                let body =
                    encode(&serde_json::json!({"name":ident.name(),"metadata-location":pointer}))?;
                (
                    CatalogOperation::RegisterTable,
                    table.into(),
                    MutationRoute::RegisterTable(ident.namespace().clone()),
                    AttributionExpectation::register_table(uuid, &pointer),
                    body,
                )
            }
            Self::Handoff(_) => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    "Native catalog handoff requires Glue",
                ));
            }
            Self::CreateNamespace {
                namespace,
                properties,
                no_op_if_exists,
            } => {
                namespace_no_op = Some(no_op_if_exists);
                let ident =
                    super::rest::names::namespace(&namespace.namespace).map_err(invalid_target)?;
                let body = CreateNamespaceRequest {
                    namespace: ident.clone(),
                    properties,
                };
                (
                    CatalogOperation::CreateNamespace,
                    namespace.into(),
                    MutationRoute::CreateNamespace,
                    AttributionExpectation::create_namespace(ident.as_ref().clone()),
                    encode(&body)?,
                )
            }
            Self::DropNamespace {
                namespace,
                no_op_if_missing,
            } => {
                namespace_no_op = Some(no_op_if_missing);
                let ident =
                    super::rest::names::namespace(&namespace.namespace).map_err(invalid_target)?;
                (
                    CatalogOperation::DropNamespace,
                    namespace.into(),
                    MutationRoute::DropNamespace(ident),
                    AttributionExpectation::drop_namespace(),
                    Vec::new(),
                )
            }
            request @ (Self::CreateTable { .. } | Self::StageCreate { .. }) => {
                let (namespace, creation) = match request {
                    Self::CreateTable {
                        namespace,
                        creation,
                        no_op_if_exists,
                    } => {
                        table_create_no_op = Some(no_op_if_exists);
                        (namespace, creation)
                    }
                    Self::StageCreate {
                        namespace,
                        creation,
                    } => {
                        stage_create = true;
                        (namespace, creation)
                    }
                    _ => unreachable!(),
                };
                let ident =
                    super::rest::names::namespace(&namespace.namespace).map_err(invalid_target)?;
                let mut creation = creation;
                creation
                    .properties
                    .entry("format-version".into())
                    .or_insert_with(|| (creation.format_version as u8).to_string());
                let target = CatalogTableName::new(namespace.namespace, creation.name.clone());
                let expectation = if stage_create {
                    AttributionExpectation::stage_create(target.clone())
                } else {
                    AttributionExpectation::create_table()
                };
                let body = CreateTableRequest {
                    name: creation.name,
                    location: creation.location,
                    schema: creation.schema,
                    partition_spec: creation.partition_spec,
                    write_order: creation.sort_order,
                    stage_create: stage_create.then_some(true),
                    properties: creation.properties,
                };
                (
                    CatalogOperation::CreateTable(if stage_create {
                        CatalogCreateIntent::CreateTableAsSelect
                    } else {
                        CatalogCreateIntent::EmptyTable
                    }),
                    target.into(),
                    MutationRoute::CreateTable(ident),
                    expectation,
                    encode(&body)?,
                )
            }
            Self::DropTable {
                table,
                no_op_if_missing,
                purge,
                capture,
            } => {
                table_drop_policy = Some((no_op_if_missing, purge));
                table_drop_capture = capture;
                let ident = super::rest::names::table(&table).map_err(invalid_target)?;
                (
                    CatalogOperation::DropTable,
                    table.into(),
                    if purge {
                        MutationRoute::PurgeTable(ident)
                    } else {
                        MutationRoute::DropTable(ident)
                    },
                    AttributionExpectation::drop_table(),
                    Vec::new(),
                )
            }
            Self::PurgeTable { table, uuid } => {
                purge_table_uuid = Some(uuid);
                let ident = super::rest::names::table(&table).map_err(invalid_target)?;
                (
                    CatalogOperation::PurgeTable,
                    table.into(),
                    MutationRoute::PurgeTable(ident),
                    AttributionExpectation::drop_table(),
                    Vec::new(),
                )
            }
            Self::CreateView {
                namespace,
                creation,
            } => {
                let ident =
                    super::rest::names::namespace(&namespace.namespace).map_err(invalid_target)?;
                let target = CatalogTableName::new(namespace.namespace, creation.name());
                keep_document = creation.is_materialized();
                (
                    CatalogOperation::CreateView,
                    target.into(),
                    MutationRoute::CreateView(ident),
                    AttributionExpectation::create_view(),
                    encode(&CreateViewRequest::encode(creation))?,
                )
            }
            Self::ReplaceView(replace) => {
                let target = CatalogTableName::from_identifier(replace.ident());
                let marker = replace
                    .version()
                    .summary
                    .get(super::view_request::OPERATION_ID_SUMMARY_KEY)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::DataInvalid,
                            "View replacement has no frozen operation marker",
                        )
                    })?;
                attribution = AttributionPlan::ViewOperation {
                    view_uuid: Some(replace.uuid()),
                    operation_id: marker.clone(),
                };
                (
                    CatalogOperation::ReplaceView,
                    target.into(),
                    MutationRoute::ReplaceView(replace.ident().clone()),
                    AttributionExpectation::replace_view(replace.uuid()),
                    encode(&CommitViewRequest::encode(&replace))?,
                )
            }
            Self::SetViewOwner(commit) | Self::CommitMaterializedView(commit) => {
                let target = CatalogTableName::from_identifier(commit.ident());
                (
                    CatalogOperation::ReplaceView,
                    target.into(),
                    MutationRoute::ReplaceView(commit.ident().clone()),
                    AttributionExpectation::replace_view(commit.uuid()),
                    encode(&commit)?,
                )
            }
            Self::DropView(view) => {
                let ident = super::delegate::table_ident(&view).map_err(invalid_target)?;
                (
                    CatalogOperation::DropView,
                    view.into(),
                    MutationRoute::DropView(ident),
                    AttributionExpectation::drop_view(),
                    Vec::new(),
                )
            }
            Self::RenameView {
                source,
                destination,
            } => {
                let body = RenameViewRequest {
                    source: super::delegate::table_ident(&source).map_err(invalid_target)?,
                    destination: super::delegate::table_ident(&destination)
                        .map_err(invalid_target)?,
                };
                (
                    CatalogOperation::RenameView,
                    source.into(),
                    MutationRoute::RenameView,
                    AttributionExpectation::rename_view(),
                    encode(&body)?,
                )
            }
        };
        operation
            .validate_target(&target)
            .map_err(|error| Error::new(ErrorKind::DataInvalid, error.message()))?;
        Ok(FrozenCatalogPublication {
            operation_id,
            operation,
            target,
            protocol: Protocol::Rest(route, Box::new(expectation)),
            request,
            stage_create,
            keep_document: stage_create || keep_document,
            namespace_no_op,
            table_create_no_op,
            table_drop_policy,
            table_drop_capture,
            purge_table_uuid,
            attribution,
        })
    }
}

fn encode<T: serde::Serialize>(body: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(body).map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            "Cannot freeze catalog publication request",
        )
        .with_source(error)
    })
}

fn invalid_target(error: novarocks_connector_types::ConnectorError) -> Error {
    Error::new(ErrorKind::DataInvalid, "Invalid catalog publication target").with_source(error)
}

#[cfg(test)]
mod tests;
