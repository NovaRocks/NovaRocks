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

//! Project MV inventory through the requesting statement's original batches.
use crate::management::MvListedManageability;
use crate::persistence::codec::BindingDocument;
use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_query::system_tables::{
    Batches, SystemTableError, SystemTableRequest, SystemValueRef,
};
use novarocks_sql::system_table::{SystemTableBinding, SystemTableKeyConstraint};
use std::sync::Arc;
#[derive(Clone)]
pub struct MaterializedViewFacts {
    pub catalog: String,
    pub schema: String,
    pub name: String,
    pub definition: Option<String>,
    pub target_uuid: Option<String>,
    pub storage_catalog: Option<String>,
    pub storage_schema: Option<String>,
    pub storage_table: Option<String>,
    pub comment: Option<String>,
    pub unavailable: bool,
    pub manageability: Option<MvListedManageability>,
    pub qualified_freshness: Option<&'static str>,
    pub last_fresh_ms: Option<u64>,
    pub state: Option<MaterializedViewStateFacts>,
}
#[derive(Clone)]
pub struct MaterializedViewStateFacts {
    pub projection: crate::persistence::keyed_documents::MvKeyedDocumentProjection,
    pub manageability: MvListedManageability,
}
#[async_trait]
pub trait MaterializedViewInventory: Send {
    async fn next(&mut self) -> Result<Option<MaterializedViewFacts>, SystemTableError>;
}

pub struct MvStorageOrphanFacts {
    pub catalog: Arc<str>,
    pub schema: Arc<str>,
    pub table: Arc<str>,
    pub storage_kind: &'static str,
    pub object_uuid: String,
    pub owner_storage_uuid: Option<String>,
    pub owner_storage_table: Option<Arc<str>>,
    pub reason: &'static str,
}

#[async_trait]
pub trait MvStorageOrphanInventory: Send {
    async fn next(&mut self) -> Result<Option<MvStorageOrphanFacts>, SystemTableError>;
}

#[async_trait]
pub trait MaterializedViewSource: Send + Sync {
    async fn materialized_views(
        &self,
        include_freshness: bool,
        include_definition: bool,
        keys: &SystemTableKeyConstraint,
        context: &ConnectorRequestContext,
    ) -> Result<Box<dyn MaterializedViewInventory>, SystemTableError>;
    async fn materialized_view_states(
        &self,
        keys: &SystemTableKeyConstraint,
        context: &ConnectorRequestContext,
    ) -> Result<Box<dyn MaterializedViewInventory>, SystemTableError>;
    async fn mv_storage_orphans(
        &self,
        _keys: &SystemTableKeyConstraint,
        _context: &ConnectorRequestContext,
    ) -> Result<Box<dyn MvStorageOrphanInventory>, SystemTableError> {
        Err(SystemTableError::InvalidRequest(
            "catalog storage inventory is unavailable".into(),
        ))
    }
    async fn upstream_materialized_views(
        &self,
        binding: &BindingDocument,
        context: &ConnectorRequestContext,
    ) -> Result<Vec<String>, SystemTableError>;
}
fn manageability_parts(
    manageability: &crate::management::MvListedManageability,
) -> (&'static str, Option<&str>) {
    use crate::management::MvListedManageability as R;
    match manageability {
        R::ReadOnly(reason) => ("READ_ONLY", Some(reason)),
        R::Unavailable(reason) => ("UNAVAILABLE", Some(reason)),
        R::Manageable => ("MANAGEABLE", None),
    }
}
fn signed_fact(value: u64, fact: &str) -> Result<i64, SystemTableError> {
    i64::try_from(value).map_err(|_| {
        novarocks_connector_types::ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            format!("materialized-view {fact} exceeds signed SQL width"),
        )
        .into()
    })
}

// Design: ADR-0428 (docs/adr/ADR-0428-resolve-upstream-materialized-views-from-state-bindings.md)
pub async fn project_rows(
    source: &dyn MaterializedViewSource,
    request: &SystemTableRequest<'_>,
    batches: &mut Batches<'_>,
) -> Result<(), SystemTableError> {
    match (
        &request.declaration.binding,
        request.declaration.schema.as_str(),
        request.declaration.table.as_str(),
    ) {
        (SystemTableBinding::System, "metadata", "materialized_views") => {
            let mut inventory = source
                .materialized_views(
                    request.requires(6) || request.requires(7),
                    request.requires(9),
                    &request.key_constraint,
                    request.context,
                )
                .await?;
            while let Some(facts) = inventory.next().await? {
                if !request.key_constraint.allows(0, &facts.catalog)
                    || !request.key_constraint.allows(1, &facts.schema)
                    || !request.key_constraint.allows(2, &facts.name)
                {
                    continue;
                }
                let freshness = if request.requires(6) {
                    if facts.unavailable {
                        Some("UNKNOWN")
                    } else {
                        Some(facts.qualified_freshness.ok_or_else(|| {
                            SystemTableError::Internal(
                                "MV inventory omitted requested freshness".into(),
                            )
                        })?)
                    }
                } else {
                    None
                };
                let time = match facts
                    .last_fresh_ms
                    .filter(|_| request.requires(7) && !facts.unavailable)
                {
                    None => SystemValueRef::Null,
                    Some(ms) => SystemValueRef::TimestampNanos(
                        signed_fact(ms, "last fresh time")?
                            .checked_mul(1_000_000)
                            .ok_or_else(|| {
                                SystemTableError::Internal(
                                    "MV last fresh time exceeds timestamp(9) range".into(),
                                )
                            })?,
                    ),
                };
                batches
                    .push_values(&[
                        SystemValueRef::Utf8(&facts.catalog),
                        SystemValueRef::Utf8(&facts.schema),
                        SystemValueRef::Utf8(&facts.name),
                        facts.storage_catalog.as_deref().into(),
                        facts.storage_schema.as_deref().into(),
                        facts.storage_table.as_deref().into(),
                        freshness.into(),
                        time,
                        facts.comment.as_deref().into(),
                        facts.definition.as_deref().into(),
                    ])
                    .await?;
            }
        }
        (SystemTableBinding::System, "runtime", "materialized_view_storage_orphans") => {
            let mut inventory = source
                .mv_storage_orphans(&request.key_constraint, request.context)
                .await?;
            while let Some(facts) = inventory.next().await? {
                if request.key_constraint.allows(0, &facts.catalog)
                    && request.key_constraint.allows(1, &facts.schema)
                    && request.key_constraint.allows(2, &facts.table)
                {
                    batches
                        .push(&[
                            Some(&facts.catalog),
                            Some(&facts.schema),
                            Some(&facts.table),
                            Some(facts.storage_kind),
                            Some(&facts.object_uuid),
                            facts.owner_storage_uuid.as_deref(),
                            facts.owner_storage_table.as_deref(),
                            Some(facts.reason),
                        ])
                        .await?;
                }
            }
        }
        (SystemTableBinding::System, "runtime", "materialized_view_states") => {
            let mut inventory = if (3..11).any(|column| request.requires(column)) {
                source
                    .materialized_view_states(&request.key_constraint, request.context)
                    .await?
            } else {
                source
                    .materialized_views(false, false, &request.key_constraint, request.context)
                    .await?
            };
            while let Some(facts) = inventory.next().await? {
                if !request.key_constraint.allows(0, &facts.catalog)
                    || !request.key_constraint.allows(1, &facts.schema)
                    || !request.key_constraint.allows(2, &facts.name)
                {
                    continue;
                }
                let Some(state) = facts.state.as_ref() else {
                    let (manageability, reason) = facts
                        .manageability
                        .as_ref()
                        .map(manageability_parts)
                        .unwrap_or(("UNAVAILABLE", None));
                    batches
                        .push_values(&[
                            SystemValueRef::Utf8(&facts.catalog),
                            SystemValueRef::Utf8(&facts.schema),
                            SystemValueRef::Utf8(&facts.name),
                            SystemValueRef::Null,
                            SystemValueRef::Null,
                            SystemValueRef::Utf8(manageability),
                            reason.into(),
                            SystemValueRef::Utf8List(&[]),
                            SystemValueRef::Null,
                            facts.target_uuid.as_deref().into(),
                            SystemValueRef::Null,
                        ])
                        .await?;
                    continue;
                };
                let projection = &state.projection;
                let published = projection.publication();
                let last_time = published
                    .filter(|_| request.requires(3))
                    .and_then(|p| p.refresh_state.as_ref())
                    .map(|state| {
                        signed_fact(state.refresh_start_timestamp_ms, "refresh start time")
                    })
                    .transpose()?;
                let last_rows = published
                    .filter(|_| request.requires(4))
                    .and_then(|p| p.logical_result_rows)
                    .map(|v| signed_fact(v, "publication row count"))
                    .transpose()?;
                let (manageability, reason) = manageability_parts(&state.manageability);
                let reason = reason.or_else(|| {
                    use crate::persistence::keyed_documents::MvCurrentDataEligibility as E;
                    match projection.data_eligibility() {
                        E::Servable | E::NeverPublished => None,
                        state => Some(state.as_str()),
                    }
                });
                let mut bases = Vec::new();
                if request.requires(7) {
                    let mut seen = std::collections::BTreeSet::new();
                    for occurrence in &projection.binding().occurrences {
                        let name = format!(
                            "{}.{}.{}",
                            occurrence.catalog_at_binding,
                            occurrence.namespace_at_binding,
                            occurrence.relation_at_binding
                        );
                        if seen.insert((
                            &occurrence.catalog_at_binding,
                            &occurrence.namespace_at_binding,
                            &occurrence.relation_at_binding,
                        )) {
                            bases.push(name);
                        }
                    }
                }
                bases.sort_unstable();
                let upstream = if request.requires(8) {
                    Some(
                        source
                            .upstream_materialized_views(projection.binding(), request.context)
                            .await?,
                    )
                } else {
                    None
                };
                batches
                    .push_values(&[
                        SystemValueRef::Utf8(&facts.catalog),
                        SystemValueRef::Utf8(&facts.schema),
                        SystemValueRef::Utf8(&facts.name),
                        last_time.map_or(SystemValueRef::Null, SystemValueRef::TimestampMillis),
                        last_rows.map_or(SystemValueRef::Null, SystemValueRef::Int64),
                        SystemValueRef::Utf8(manageability),
                        reason.into(),
                        SystemValueRef::Utf8List(&bases),
                        upstream
                            .as_deref()
                            .map_or(SystemValueRef::Null, SystemValueRef::Utf8List),
                        facts.target_uuid.as_deref().into(),
                        Some(projection.data_eligibility().as_str()).into(),
                    ])
                    .await?;
            }
        }
        _ => {
            return Err(SystemTableError::InvalidRequest(
                "no coordinator provider for declared system table".into(),
            ));
        }
    }
    Ok(())
}
