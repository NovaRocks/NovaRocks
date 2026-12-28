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

pub mod mutation;
pub mod schema_creation;
use novarocks_query::preparation::request::{
    context_for_planning_pin, context_for_planning_pin_typed, validate_request_context_typed,
};
use schema_creation::CoordinatorSchemaLoad;

use novarocks_sql::column_value_type::ColumnValueType;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorReadReferenceFactsRequest, ConnectorRequestContext, ConnectorTableRequest,
    ConnectorTableResolution,
};
use novarocks_connector_types::ConnectorReadReferenceFacts;
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableIdentity,
};
fn metadata_binding(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog: &str,
) -> Result<novarocks_connector_api::connector::ConnectorControlPlanningPin, String> {
    metadata_binding_typed(controls, catalog).map_err(|error| error.to_string())
}

/// Acquires one exact planning pin without erasing the connector's failure
/// category. Refresh scheduling uses this to distinguish a temporary catalog
/// outage from a definition that cannot be refreshed.
pub fn metadata_binding_typed(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog: &str,
) -> Result<novarocks_connector_api::connector::ConnectorControlPlanningPin, ConnectorError> {
    let catalog_name = CatalogName::parse(catalog).map_err(|error| {
        ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
    })?;
    controls.acquire_current(&catalog_name)
}

/// Await namespace existence using the same exact planning generation.
pub async fn metadata_namespace_exists_async(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: ConnectorRequestContext,
    catalog: &str,
    namespace: &str,
) -> Result<bool, ConnectorError> {
    validate_request_context_typed(&context)?;
    let binding = metadata_binding_typed(controls, catalog)?;
    let catalog_name = binding.binding().descriptor().catalog_name.clone();
    let exists = binding
        .binding()
        .metadata()
        .namespace_exists_async(
            novarocks_connector_api::connector::ConnectorNamespaceRequest {
                namespace: novarocks_connector_types::ConnectorNamespaceIdentity {
                    catalog_name,
                    namespace: Arc::from(namespace),
                },
                context: context.clone(),
            },
        )
        .await?;
    validate_request_context_typed(&context)?;
    Ok(exists)
}

/// Read immutable branch/tag/snapshot facts using the original planning pin.
pub async fn metadata_read_reference_facts_with_planning_pin_async(
    binding: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    namespace: &str,
    table: &str,
) -> Result<ConnectorReadReferenceFacts, String> {
    let catalog_name = binding.binding().descriptor().catalog_name.clone();
    let context = context_for_planning_pin(&binding, context)?;
    binding
        .binding()
        .metadata()
        .read_reference_facts_async(ConnectorReadReferenceFactsRequest {
            table: ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            context,
        })
        .await
        .map_err(|error| error.to_string())
}

/// Load the exact connector metadata admitted by a retained planning pin.
///
/// Consumers that need connector-owned interpretation must pass this value to
/// a composition-injected application port.  They must not decode the opaque
/// table handle or reopen the current connector generation themselves.
pub fn metadata_load_connector_table_with_planning_pin_typed(
    binding: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    namespace: &str,
    table: &str,
    resolution: ConnectorTableResolution,
) -> Result<novarocks_connector_api::connector::ConnectorTableMetadata, ConnectorError> {
    let catalog_name = binding.binding().descriptor().catalog_name.clone();
    let context = context_for_planning_pin_typed(binding, context)?;
    binding
        .binding()
        .metadata()
        .load_coordinator_table(ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            resolution,
            context,
        })
}

pub fn sql_columns_from_connector_metadata(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<Vec<novarocks_catalog_types::schema::ColumnDef>, String> {
    use novarocks_connector_types::ConnectorTableColumnVisibility;
    metadata
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(ordinal, _)| {
            !matches!(
                metadata
                    .planning_facts
                    .column_facts()
                    .get(*ordinal)
                    .map(|fact| fact.visibility()),
                Some(ConnectorTableColumnVisibility::Hidden)
            )
        })
        .map(|(ordinal, field)| {
            let binding = metadata
                .execution_schema()
                .binding(ordinal)
                .ok_or_else(|| {
                    "catalog execution schema is missing an authored column".to_owned()
                })?;
            sql_column_from_connector_binding(
                field.name(),
                binding,
                &metadata.planning_facts,
                ordinal,
            )
        })
        .collect()
}

/// Require the connector's Current metadata before consuming any write facts.
/// The same marker distinguishes an unpartitioned Current table (`Some([])`)
/// from a Historical read projection (`None`).
pub fn require_current_write_authority(
    planning_facts: &novarocks_connector_types::ConnectorTablePlanningFacts,
) -> Result<(), String> {
    if planning_facts.partition_source_column_ordinals().is_none() {
        return Err("historical snapshot metadata has no current write authority".to_string());
    }
    Ok(())
}

/// Borrow the complete current Connector declaration. The original Field
/// attributes stay with W; absence explicitly uses the complete read binding.
pub fn connector_write_input(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    ordinal: usize,
) -> Result<novarocks_connector_types::ConnectorWriteFieldRequest, String> {
    require_current_write_authority(&metadata.planning_facts)?;
    if let Some(input) = metadata
        .planning_facts
        .column_facts()
        .get(ordinal)
        .and_then(|fact| fact.write_input())
    {
        return Ok(input.clone());
    }
    let field = metadata
        .schema()
        .fields()
        .get(ordinal)
        .ok_or_else(|| "connector write input is outside its source schema".to_owned())?;
    let value = metadata
        .execution_schema()
        .binding(ordinal)
        .ok_or_else(|| "connector write input has no complete source declaration".to_owned())?;
    novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
        field.as_ref().clone(),
        value.clone(),
    )
    .map_err(|error| error.to_string())
}

/// Project the connector's complete value contract to its declared write layout.
/// A physical target override changes representation and preserves every
/// semantic child; it cannot infer or erase a domain from format annotations.
pub fn connector_write_column(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    ordinal: usize,
    write_default: Option<novarocks_catalog_types::schema::ColumnDefault>,
) -> Result<novarocks_catalog_types::schema::ColumnDef, String> {
    require_current_write_authority(&metadata.planning_facts)?;
    let field = metadata
        .schema()
        .fields()
        .get(ordinal)
        .ok_or_else(|| "connector write column is outside its source schema".to_string())?;
    let binding = metadata
        .execution_schema()
        .binding(ordinal)
        .ok_or_else(|| "connector write column has no complete execution binding".to_string())?;
    let value_type = match metadata
        .planning_facts
        .column_facts()
        .get(ordinal)
        .and_then(|facts| facts.write_input())
    {
        Some(input) => input
            .execution_type()
            .ok_or_else(|| {
                "connector write input lacks its complete value declaration".to_string()
            })?
            .clone(),
        None => binding.clone(),
    };
    novarocks_catalog_types::schema::ColumnDef::from_value_type(
        field.name().clone(),
        value_type,
        write_default,
    )
    .map_err(|error| format!("invalid connector write column `{}`: {error}", field.name()))
}

/// Materialize SQL facts from the connector's complete value declaration. The
/// source Arrow schema is never a logical-domain author at this boundary.
pub fn sql_column_from_connector_binding(
    name: &str,
    binding: &novarocks_scalar_types::FunctionValueType,
    planning_facts: &novarocks_connector_types::ConnectorTablePlanningFacts,
    ordinal: usize,
) -> Result<novarocks_catalog_types::schema::ColumnDef, String> {
    novarocks_catalog_types::schema::ColumnDef::from_value_type(
        name.to_owned(),
        binding.clone(),
        connector_write_default_at(planning_facts, ordinal),
    )
    .map_err(|error| error.to_string())
}

/// Read the write default a connector published for one frozen schema ordinal.
///
/// Facts are optional by contract: a connector with no column defaults returns
/// empty facts, and the column then behaves exactly as it did before defaults
/// were expressible.
pub fn connector_write_default_at(
    planning_facts: &novarocks_connector_types::ConnectorTablePlanningFacts,
    ordinal: usize,
) -> Option<novarocks_catalog_types::schema::ColumnDefault> {
    planning_facts
        .column_facts()
        .get(ordinal)
        .and_then(|fact| fact.write_default())
        .map(connector_default_to_column_default)
}

/// Project the sealed SPI default value onto the neutral catalog value.
///
/// The two vocabularies are variant-for-variant identical; they are separate
/// types only because the SPI dependency ceiling admits no application value
/// crate.
pub fn connector_default_to_column_default(
    value: &novarocks_connector_types::ConnectorColumnDefault,
) -> novarocks_catalog_types::schema::ColumnDefault {
    use novarocks_catalog_types::schema::ColumnDefault;
    use novarocks_connector_types::ConnectorColumnDefault as Spi;

    match value {
        Spi::Null => ColumnDefault::Null,
        Spi::Boolean(value) => ColumnDefault::Boolean(*value),
        Spi::Int32(value) => ColumnDefault::Int32(*value),
        Spi::Int64(value) => ColumnDefault::Int64(*value),
        Spi::Float32 { bits } => ColumnDefault::Float32 { bits: *bits },
        Spi::Float64 { bits } => ColumnDefault::Float64 { bits: *bits },
        Spi::Decimal {
            unscaled,
            precision,
            scale,
        } => ColumnDefault::Decimal {
            unscaled: *unscaled,
            precision: *precision,
            scale: *scale,
        },
        Spi::String(text) => ColumnDefault::String(text.to_string()),
        Spi::Binary(bytes) => ColumnDefault::Binary(bytes.to_vec()),
        Spi::Date { days_since_epoch } => ColumnDefault::Date {
            days_since_epoch: *days_since_epoch,
        },
        Spi::TimeMicros {
            micros_since_midnight,
        } => ColumnDefault::TimeMicros {
            micros_since_midnight: *micros_since_midnight,
        },
        Spi::TimestampMicros { micros_since_epoch } => ColumnDefault::TimestampMicros {
            micros_since_epoch: *micros_since_epoch,
        },
        Spi::TimestamptzMicros { micros_since_epoch } => ColumnDefault::TimestamptzMicros {
            micros_since_epoch: *micros_since_epoch,
        },
        Spi::TimestampNanos { nanos_since_epoch } => ColumnDefault::TimestampNanos {
            nanos_since_epoch: *nanos_since_epoch,
        },
        Spi::TimestamptzNanos { nanos_since_epoch } => ColumnDefault::TimestamptzNanos {
            nanos_since_epoch: *nanos_since_epoch,
        },
        Spi::Uuid(bytes) => ColumnDefault::Uuid(*bytes),
        Spi::Fixed { size, bytes } => ColumnDefault::Fixed {
            size: *size,
            bytes: bytes.to_vec(),
        },
        Spi::Struct(fields) => ColumnDefault::Struct(
            fields
                .iter()
                .map(|(name, field_value)| {
                    (
                        name.to_string(),
                        connector_default_to_column_default(field_value),
                    )
                })
                .collect(),
        ),
        Spi::Array(elements) => ColumnDefault::Array(
            elements
                .iter()
                .map(connector_default_to_column_default)
                .collect(),
        ),
        Spi::Map(entries) => ColumnDefault::Map(
            entries
                .iter()
                .map(|(key, entry_value)| {
                    (
                        connector_default_to_column_default(key),
                        connector_default_to_column_default(entry_value),
                    )
                })
                .collect(),
        ),
    }
}

pub fn acquire_metadata_planning_pin(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog: &str,
) -> Result<novarocks_connector_api::connector::ConnectorControlPlanningPin, String> {
    metadata_binding(controls, catalog)
}
