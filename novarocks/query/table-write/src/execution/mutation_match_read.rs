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

use novarocks_sql::column_value_type::ColumnValueType;
use novarocks_sql_parser::{ast, build};
use std::collections::HashMap;

use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRowMutationPreparation, ConnectorTableMetadata,
};
use novarocks_connector_types::{
    CONNECTOR_FIELD_HIDDEN_FROM_SQL, ConnectorError, ConnectorReadSelector,
    ConnectorTableColumnRole, ConnectorTablePlanningFacts,
};
use novarocks_sql::planning::catalog::{ConnectorReadTableFacts, materialize_connector_read_table};

use novarocks_catalog::query_materializer::QueryLocalTableOverlay;
use novarocks_catalog::resolver::ResolvedTableTarget;
use novarocks_query::preparation::bindings::{
    QueryScanMaterialization, QueryTableBinding, QueryTableBindingAdmission, QueryTableBindingKey,
};

/// Admit the ordinary row-level target through the statement's existing planning pin.
pub(super) async fn load_row_mutation_target(
    target: &ResolvedTableTarget,
    planning_pin: ConnectorControlPlanningPin,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<crate::write_target::ConnectorWriteTargetBinding, crate::dml::error::DmlExecutionError>
{
    let project = |error| {
        novarocks_query::session_error::QueryServiceError::from_failure_cause(
            novarocks_failure_types::SharedFailureCause::new(error),
        )
    };
    let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
        &planning_pin,
        connector_context.clone(),
    )
    .map_err(project)?;
    let identity = novarocks_connector_types::ConnectorTableIdentity {
        catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
        namespace: target.namespace.as_str().into(),
        table: target.table.as_str().into(),
    };
    let metadata =
        novarocks_catalog::connector::schema_creation::load_coordinator_source_table_async(
            planning_pin.binding().metadata().as_ref(),
            novarocks_connector_api::connector::ConnectorTableRequest {
                table: identity.clone(),
                resolution:
                    novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                context,
            },
        )
        .await
        .map_err(project)?;
    if metadata.identity != identity || metadata.table.owner() != &identity.catalog_name {
        return Err(project(ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
            "row mutation target differs from its original table observation",
        ))
        .into());
    }
    Ok(crate::write_target::ConnectorWriteTargetBinding::new(
        metadata,
        planning_pin,
    ))
}

/// Keep the signed target read under the same generation and original table
/// observation. Only the generated target occurrence is assigned this overlay.
pub(super) fn bind_mutation_match_read(
    target: &ResolvedTableTarget,
    target_factor: &mut ast::Relation,
    isolate_lookup: bool,
    preparation: &ConnectorRowMutationPreparation,
    original: &ConnectorTableMetadata,
    planning_pin: &ConnectorControlPlanningPin,
) -> Result<QueryLocalTableOverlay, String> {
    let lookup = if isolate_lookup {
        MutationMatchLookup::Isolated
    } else {
        MutationMatchLookup::Original
    };
    mutation_match_overlay(
        target,
        target_factor,
        lookup,
        preparation,
        original,
        planning_pin,
    )
}

pub(super) fn describe_mutation_match_read(
    target: &ResolvedTableTarget,
    target_factor: &mut ast::Relation,
    isolate_lookup: bool,
    preparation: &ConnectorRowMutationPreparation,
    original: &ConnectorTableMetadata,
    planning_pin: &ConnectorControlPlanningPin,
) -> Result<QueryLocalTableOverlay, String> {
    mutation_match_overlay(
        target,
        target_factor,
        MutationMatchLookup::Description { isolate_lookup },
        preparation,
        original,
        planning_pin,
    )
}

#[derive(Clone, Copy)]
enum MutationMatchLookup {
    Original,
    Isolated,
    Description { isolate_lookup: bool },
}

fn mutation_match_overlay(
    target: &ResolvedTableTarget,
    target_factor: &mut ast::Relation,
    lookup: MutationMatchLookup,
    preparation: &ConnectorRowMutationPreparation,
    original: &ConnectorTableMetadata,
    planning_pin: &ConnectorControlPlanningPin,
) -> Result<QueryLocalTableOverlay, String> {
    let isolate_lookup = match lookup {
        MutationMatchLookup::Original => false,
        MutationMatchLookup::Isolated => true,
        MutationMatchLookup::Description { isolate_lookup } => isolate_lookup,
    };
    let instance = &planning_pin.binding().descriptor().catalog_name;
    let source = original.source_read_facts().ok_or_else(|| {
        "mutation match target lost its original connector access provenance".to_string()
    })?;
    if preparation.table() != &original.table
        || &preparation.owner().catalog_name != instance
        || preparation.owner().incarnation != planning_pin.binding().incarnation()
        || preparation.match_source().owner() != instance
        || original.identity.catalog_name != *instance
        || original.identity.namespace.as_ref() != target.namespace
        || original.identity.table.as_ref() != target.table
    {
        return Err("mutation match target differs from its admitted connector observation".into());
    }
    source
        .validate_owner(preparation.owner())
        .map_err(|error| error.to_string())?;
    let (relation, has_alias) = match target_factor {
        ast::Relation::Aliased(alias) => (alias.relation.as_mut(), true),
        other => (other, false),
    };
    let ast::Relation::Table(target_table) = relation else {
        return Err("generated mutation match target is not a table".into());
    };
    let ast::Table { name, branch, .. } = target_table.as_mut();
    if branch.is_some()
        || name.parts.iter().map(|part| part.value.as_str()).ne([
            target.catalog.as_str(),
            target.namespace.as_str(),
            target.table.as_str(),
        ])
        || (isolate_lookup && !has_alias)
    {
        return Err("generated mutation match target differs from its admitted table".into());
    }
    let table = if isolate_lookup {
        format!(
            "__nr_mutation_target_{}",
            hex::encode(preparation.operation_id().to_bytes())
        )
    } else {
        target.table.clone()
    };
    if isolate_lookup {
        *name = build::object_name(
            [&target.catalog, &target.namespace, &table]
                .into_iter()
                .map(|name| build::ident(name, true))
                .collect(),
        )
        .map_err(|error| error.to_string())?;
    }
    // The Connector's Current selector is relative to its signed match source.
    // A named SQL ref would ask the catalog to resolve the ref a second time.
    target_table.query_period = None;

    let schema = preparation.match_source_schema().clone();
    let locators = if preparation.strategy()
        == novarocks_connector_api::connector::ConnectorRowMutationStrategy::PrimaryKey
    {
        preparation
            .match_contract()
            .identity_fields()
            .iter()
            .map(|key| key.field().name().clone())
            .collect()
    } else {
        Vec::new()
    };
    let source_schema_digest = preparation.match_source_schema_digest();
    let snapshot = preparation.base_version_ordinal();
    let preparation_identity = preparation.preparation_identity().clone();
    let (columns, hidden) = match_source_columns(preparation, original)?;
    let key = QueryTableBindingKey::strict_base(&target.catalog, &target.namespace, &table);
    let (catalog, namespace) = (target.catalog.clone(), target.namespace.clone());
    let original = original.clone();
    let planning_pin = planning_pin.clone();
    let match_source = match lookup {
        MutationMatchLookup::Original | MutationMatchLookup::Isolated => {
            Some(preparation.match_source().clone())
        }
        MutationMatchLookup::Description { .. } => None,
    };
    Ok(QueryLocalTableOverlay::for_catalog(
        catalog.clone(),
        namespace.clone(),
        table.clone(),
        key,
        move |binding| {
            let resolved = materialize_connector_read_table(ConnectorReadTableFacts {
                catalog: catalog.clone(),
                namespace: namespace.clone(),
                table: table.clone(),
                columns: columns.clone(),
                iceberg_row_lineage_metadata_columns: hidden.clone(),
                schema: schema.clone(),
                binding,
                selector: ConnectorReadSelector::Current,
                planning_facts: ConnectorTablePlanningFacts::empty(),
            })?
            .into_resolved_table();
            Ok(QueryTableBinding {
                resolved,
                statistics_pin: None,
                admission: QueryTableBindingAdmission::RowMutationMatch(
                    planning_pin.clone(),
                    snapshot,
                    preparation_identity.clone(),
                    source_schema_digest,
                ),
                source_metadata: Some(original.clone()),
                scan_materialization: match_source.as_ref().map(|table| QueryScanMaterialization {
                    table: table.clone(),
                    selector: ConnectorReadSelector::Current,
                    mv_partition_selection: None,
                    planning_pin: planning_pin.clone(),
                }),
                mv_target_read: None,
                write_target_admission: None,
                frozen_cohort_read: None,
                frozen_snapshot_materializations: Default::default(),
                prepared_source_reads: Default::default(),
            })
        },
    )
    .with_mutation_locators(locators))
}

fn match_source_columns(
    preparation: &ConnectorRowMutationPreparation,
    original: &ConnectorTableMetadata,
) -> Result<(Vec<ColumnDef>, Vec<ColumnDef>), String> {
    let contract = preparation.match_contract();
    let mut original_by_name = HashMap::new();
    for (ordinal, field) in original.schema().fields().iter().enumerate() {
        if original_by_name
            .insert(field.name().as_str(), (ordinal, field))
            .is_some()
        {
            return Err("original mutation source repeats a field name".to_string());
        }
    }
    let identity_by_name: HashMap<_, _> = contract
        .identity_fields()
        .iter()
        .map(|field| (field.field().name().as_str(), field))
        .collect();
    let before_by_name: HashMap<_, _> = contract
        .before_fields()
        .iter()
        .map(|field| (field.field().name().as_str(), field))
        .collect();
    let mut columns = Vec::new();
    let mut hidden = Vec::new();
    for field in preparation.match_source_schema().fields() {
        let original_ordinal = original_by_name
            .get(field.name().as_str())
            .filter(|(_, candidate)| {
                candidate.as_ref() == field.as_ref() && candidate.metadata() == field.metadata()
            })
            .map(|(ordinal, _)| *ordinal);
        let identity = identity_by_name.get(field.name().as_str());
        let original_role = original_ordinal
            .and_then(|ordinal| original.planning_facts.column_facts().get(ordinal))
            .map(|fact| fact.role());
        let system =
            identity.is_some() || original_role == Some(ConnectorTableColumnRole::RowLineageSystem);
        let is_hidden = field
            .metadata()
            .get(CONNECTOR_FIELD_HIDDEN_FROM_SQL)
            .is_some_and(|value| value == "true");
        if is_hidden && !system {
            continue;
        }
        let column = if let Some(ordinal) = original_ordinal {
            novarocks_catalog::connector::sql_column_from_connector_binding(
                field.name(),
                original
                    .execution_schema()
                    .binding(ordinal)
                    .ok_or("original match schema has no value binding")?,
                &original.planning_facts,
                ordinal,
            )?
        } else {
            let signed = identity
                .and_then(|value| value.execution_type())
                .or_else(|| {
                    before_by_name
                        .get(field.name().as_str())
                        .and_then(|value| value.execution_type())
                })
                .ok_or_else(|| {
                    format!(
                        "signed match field `{}` has no execution declaration",
                        field.name()
                    )
                })?;
            let ty = signed
                .with_nullable(field.is_nullable())
                .map_err(|error| error.to_string())?;
            ColumnDef::from_value_type(field.name().clone(), ty, None)
                .map_err(|error| error.to_string())?
        };
        if system {
            hidden.push(column);
        } else {
            columns.push(column);
        }
    }
    Ok((columns, hidden))
}

pub(super) fn mutation_match_select(query: &mut ast::Query) -> Result<&mut ast::Relation, String> {
    if let ast::SetExpr::Select(select) = query.body.as_mut()
        && let Some(from) = select.from.as_mut()
    {
        Ok(from)
    } else {
        Err("generated mutation match query lost its target relation".into())
    }
}
