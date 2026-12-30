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

//! Application projection for SQL terminal write contracts.
//!
//! The compiler receives the resulting [`DmlWritePlanInput`] only. Connector
//! metadata never crosses this boundary: the request-local binding retains a
//! sealed write preparation and SQL sees only its Arrow layout and field
//! tokens.

use arrow::datatypes::{Schema, SchemaRef};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_sql::column_value_type::ColumnValueType;
use std::sync::Arc;

use super::bindings::{BindingScope, CatalogBindings};
use crate::preparation::bindings::{
    QueryTableBinding, QueryTableBindingAdmission, QueryTableBindingKey, QueryWriteTargetAdmission,
};
use novarocks_connector_api::connector::ConnectorControlPlanningPin;
use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteLayoutPreference, ConnectorWriteTargetPlan,
};
use novarocks_connector_types::ConnectorWriteInputShape;
use novarocks_sql::binding::SqlTableBindingId;
use novarocks_sql::planning::dml::{
    DmlWritePlanInput, DmlWriteSinkMode, DmlWriteTarget, DmlWriteTargetField,
};
use novarocks_sql::planning::query_execution::{
    FrozenConnectorScanIdentity, frozen_connector_write_target_resolved_analyzer_table,
};

/// Project an admitted write target into the opaque DML planning boundary.
///
/// This is intentionally separate from the legacy internal compiler helper:
/// new application entry points must not receive the private planner write
/// contract.  The request-local binding keeps the same exact planning pin
/// and connector preparation through terminal planning and fragment setup.
pub fn dml_write_plan_input_for_admitted_target(
    bindings: &BindingScope<impl CatalogBindings, impl Default>,
    binding: SqlTableBindingId,
    mode: DmlWriteSinkMode,
    input: novarocks_sql::planning::dml::ConnectorWriteInputBinding,
) -> Result<DmlWritePlanInput, String> {
    let captured = bindings.binding(binding)?;
    captured.admission.exact_planning_pin().map_err(|_| {
        "SQL write target binding is missing its admission planning pin".to_string()
    })?;
    let admission = admitted_write_target(&captured)?;
    let write_input = &admission.input;
    validate_mode(mode, write_input)?;
    let identity =
        novarocks_sql::planning::catalog::materialization_identity_facts(&captured.resolved);
    DmlWritePlanInput::try_new(
        mode,
        DmlWriteTarget {
            binding,
            catalog: identity.catalog().to_string(),
            namespace: identity.namespace().to_string(),
            table: identity.table().to_string(),
            fields: write_input
                .fields()
                .into_iter()
                .map(|field| {
                    Ok(DmlWriteTargetField {
                        storage_type: field.storage_type().cloned(),
                        token: field.token(),
                        column: admitted_write_column(field)?,
                        is_hidden: false,
                    })
                })
                .collect::<Result<_, String>>()?,
        },
        admitted_write_input_columns(write_input)?,
        input,
    )
    .map(|sink| sink.with_write_layout(admission.layout.clone()))
}

/// Reserve a SQL write token for one logical target of the query's write
/// session.
///
/// The session already admitted this target when it began: the connector signed
/// the whole target set at once and handed back an opaque writer recipe plus the
/// input shape SQL is allowed to project. So there is no per-target preparation
/// to sign here, and none is invented -- the binding carries the sealed input
/// shape and nothing else the connector owns. The exact planning pin is the
/// same one the session was begun on, which is what keeps the generation that
/// signed the recipe alive through planning.
pub fn admit_session_connector_write_target(
    bindings: &BindingScope<impl CatalogBindings, impl Default>,
    identity: FrozenConnectorScanIdentity,
    target: &ConnectorWriteTargetPlan,
    planning_pin: ConnectorControlPlanningPin,
) -> Result<SqlTableBindingId, String> {
    let key = QueryTableBindingKey::session_write_target(
        identity.catalog(),
        identity.namespace(),
        identity.table(),
        target.ordinal(),
    );
    let input = target.input().clone();
    bindings.resolve_or_insert_with_id(key, |binding| {
        Ok(QueryTableBinding {
            resolved: frozen_connector_write_target_resolved_analyzer_table(
                &identity,
                write_input_schema(&input),
                binding,
            ),
            statistics_pin: None,
            admission: QueryTableBindingAdmission::Exact(planning_pin),
            source_metadata: None,
            // A terminal write target, not a read source: see the note on the
            // prepared path below.
            scan_materialization: None,
            mv_target_read: None,
            write_target_admission: Some(QueryWriteTargetAdmission {
                input: input.clone(),
                layout: target.route().map_or_else(
                    || {
                        target.max_parallelism().map_or(
                            ConnectorWriteLayoutPreference::None,
                            ConnectorWriteLayoutPreference::Spread,
                        )
                    },
                    |route| route.requirements().layout.clone(),
                ),
            }),
            frozen_cohort_read: None,
            frozen_snapshot_materializations: std::collections::BTreeMap::new(),
            prepared_source_reads: std::collections::BTreeMap::new(),
        })
    })
}

fn admitted_write_target(
    binding: &QueryTableBinding,
) -> Result<&crate::preparation::bindings::QueryWriteTargetAdmission, String> {
    binding
        .write_target_admission
        .as_ref()
        .ok_or_else(|| "SQL write target binding is missing admitted write facts".to_string())
}

fn admitted_write_input_columns(
    input: &ConnectorWriteInputShape,
) -> Result<Vec<ColumnDef>, String> {
    input
        .fields()
        .into_iter()
        .map(admitted_write_column)
        .collect()
}

/// Project the connector's complete declaration beside its original source field.
/// Source annotations, field IDs and defaults do not author execution identity.
fn admitted_write_column(
    binding: &novarocks_connector_types::ConnectorWriteFieldBinding,
) -> Result<ColumnDef, String> {
    let field = binding.field();
    let value_type = binding.execution_type().ok_or_else(|| {
        format!(
            "admitted write field `{}` has no complete execution declaration",
            field.name()
        )
    })?;
    ColumnDef::from_value_type(field.name().to_string(), value_type.clone(), None)
        .map_err(|error| format!("admitted write field `{}`: {error}", field.name()))
}

fn write_input_schema(input: &ConnectorWriteInputShape) -> SchemaRef {
    Arc::new(Schema::new(
        input
            .fields()
            .into_iter()
            .map(|field| field.field().clone())
            .collect::<Vec<_>>(),
    ))
}

fn validate_mode(mode: DmlWriteSinkMode, input: &ConnectorWriteInputShape) -> Result<(), String> {
    let matches = matches!(
        (mode, input),
        (
            DmlWriteSinkMode::Data,
            ConnectorWriteInputShape::Data { .. }
        ) | (
            DmlWriteSinkMode::RowLineageData,
            ConnectorWriteInputShape::RowLineage { .. }
        ) | (
            DmlWriteSinkMode::PositionDeletes,
            ConnectorWriteInputShape::PositionDelete { .. }
        ) | (
            DmlWriteSinkMode::DeletionVectors,
            ConnectorWriteInputShape::DeletionVector { .. }
        ) | (
            DmlWriteSinkMode::EqualityDeletes,
            ConnectorWriteInputShape::EqualityDelete { .. }
        )
    );
    matches.then_some(()).ok_or_else(|| {
        "SQL write sink mode does not match its Connector-signed input shape".to_string()
    })
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field};
    use novarocks_catalog_types::schema::{ColumnDef, SqlType};
    use novarocks_connector_types::{
        ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    };
    use novarocks_scalar_types::{NR_LOGICAL_TYPE_KEY, ValueLogicalType};
    use novarocks_sql::column_value_type::ColumnValueType;

    use super::admitted_write_input_columns;

    fn signed(
        ordinal: u8,
        field: Field,
        value: novarocks_scalar_types::FunctionValueType,
    ) -> ConnectorWriteFieldBinding {
        let field_id = (u32::from(ordinal) + 1).to_string();
        let mut metadata = field.metadata().clone();
        metadata.insert("PARQUET:field_id".to_string(), field_id);
        ConnectorWriteFieldBinding::try_new_typed(
            ConnectorWriteFieldToken::from_bytes([ordinal + 1; 32]),
            field.with_metadata(metadata),
            value,
        )
        .expect("independently authored writer field")
    }

    fn annotated(name: &str, data_type: DataType, logical: &str) -> Field {
        Field::new(name, data_type, true).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                NR_LOGICAL_TYPE_KEY.into(),
                logical.into(),
            )]),
        )
    }

    /// The planner's writer input columns carry each signed field's root
    /// logical identity, while a plain carrier field projects to exactly the
    /// undeclared column it always did.
    #[test]
    fn admitted_write_columns_declare_signed_root_logical_identities() {
        let input = ConnectorWriteInputShape::Data {
            fields: vec![
                signed(
                    0,
                    Field::new("id", DataType::Int64, false),
                    novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                ),
                signed(
                    1,
                    annotated("big", DataType::FixedSizeBinary(16), "largeint"),
                    novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                        DataType::FixedSizeBinary(16),
                        true,
                        ValueLogicalType::LargeInt,
                    )
                    .unwrap(),
                ),
                signed(
                    2,
                    annotated("h", DataType::Binary, "object"),
                    novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                        DataType::Binary,
                        true,
                        ValueLogicalType::Object,
                    )
                    .unwrap(),
                ),
                signed(
                    3,
                    Field::new("name", DataType::Utf8, true),
                    novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),
                ),
            ],
        };
        let columns = admitted_write_input_columns(&input).expect("admitted columns");
        assert_eq!(
            columns[0],
            ColumnDef {
                name: "id".into(),
                data_type: DataType::Int64,
                nullable: false,
                write_default: None,
                logical_type: Some(SqlType::BigInt),
            }
        );
        assert_eq!(
            columns[3],
            ColumnDef {
                name: "name".into(),
                data_type: DataType::Utf8,
                nullable: true,
                write_default: None,
                logical_type: Some(SqlType::String),
            }
        );
        for (ordinal, declaration, logical) in [
            (1, SqlType::LargeInt, ValueLogicalType::LargeInt),
            (2, SqlType::Object, ValueLogicalType::Object),
        ] {
            let column = &columns[ordinal];
            assert_eq!(column.logical_type.as_ref(), Some(&declaration));
            assert_eq!(
                &column.data_type,
                input.fields()[ordinal].field().data_type()
            );
            let declared = column.declared_value_type().expect("declared value type");
            assert_eq!(declared.logical_type(), logical);
            assert_eq!(
                declared,
                input.fields()[ordinal].execution_type().unwrap().clone()
            );
        }
    }

    #[test]
    fn admitted_write_columns_require_complete_connector_declarations() {
        let input = ConnectorWriteInputShape::Data {
            fields: vec![ConnectorWriteFieldBinding::new(
                ConnectorWriteFieldToken::from_bytes([1; 32]),
                annotated("big", DataType::Int64, "largeint"),
            )],
        };
        let error = admitted_write_input_columns(&input).expect_err("no reverse declaration");
        assert_eq!(
            error,
            "admitted write field `big` has no complete execution declaration"
        );
    }

    #[test]
    fn source_attributes_cannot_replace_the_complete_writer_declaration() {
        let value = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap();
        let input = ConnectorWriteInputShape::Data {
            fields: vec![signed(
                0,
                annotated("v", DataType::LargeBinary, "unknown-source-label"),
                value.clone(),
            )],
        };
        let columns = admitted_write_input_columns(&input).unwrap();
        assert_eq!(columns[0].declared_value_type().unwrap(), value);
        assert_eq!(
            input.fields()[0].field().metadata()[NR_LOGICAL_TYPE_KEY],
            "unknown-source-label"
        );
        assert_eq!(value.data_type(), &DataType::LargeBinary);
    }
}
