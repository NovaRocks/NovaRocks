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

//! Connector-owned projection from an Iceberg schema into bounded connector
//! table-definition facts. Core renders SQL from these facts and never reads
//! an Iceberg table or type.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, DiscoveryTableColumnsStage, DiscoveryTableColumnsUnavailable,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorTableColumnVisibility, ConnectorTableDefinitionColumn,
    ConnectorTableDefinitionFacts, ConnectorTableDefinitionStructField,
    ConnectorTableDefinitionType, ConnectorTablePlanningFacts,
};

use crate::iceberg::spec::{PrimitiveType, Schema, Type};

pub fn table_definition_facts(
    iceberg_schema: &Schema,
    arrow_schema: &SchemaRef,
    planning_facts: &ConnectorTablePlanningFacts,
    table_comment: Option<&str>,
    context: &ConnectorRequestContext,
) -> Result<ConnectorTableDefinitionFacts, ConnectorError> {
    let sql_ordinals = (!planning_facts.column_facts().is_empty()).then(|| {
        planning_facts
            .column_facts()
            .iter()
            .filter(|fact| fact.visibility() == ConnectorTableColumnVisibility::Sql)
            .map(|fact| fact.field_ordinal())
            .collect::<BTreeSet<_>>()
    });
    let columns = iceberg_schema
        .as_struct()
        .fields()
        .iter()
        .enumerate()
        .filter(|(ordinal, _)| {
            sql_ordinals.as_ref().is_none_or(|ordinals| {
                u32::try_from(*ordinal).is_ok_and(|ordinal| ordinals.contains(&ordinal))
            })
        })
        .map(|(ordinal, field)| {
            let ordinal = u32::try_from(ordinal).map_err(|_| {
                ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::CorruptData,
                    "Iceberg table definition ordinal does not fit u32",
                )
            })?;
            Ok(ConnectorTableDefinitionColumn::new(
                ordinal,
                definition_type(&field.field_type),
                !field.required,
                field.doc.as_deref().map(Arc::from),
            ))
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;

    ConnectorTableDefinitionFacts::try_new(
        arrow_schema,
        planning_facts,
        columns,
        table_comment.map(Arc::from),
        context.max_total_payload_bytes(),
    )
}

pub(crate) fn column_definition_error(original: ConnectorError) -> ConnectorError {
    DiscoveryTableColumnsUnavailable::report(DiscoveryTableColumnsStage::Columns, original)
}

pub(crate) fn discover_columns(
    metadata: &crate::iceberg::spec::TableMetadata,
    projection: novarocks_connector_api::connector::DiscoveryColumnProjection,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<
    Vec<novarocks_connector_api::connector::DiscoveredColumn>,
    novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
> {
    use crate::schema_mapping::{nominal_declaration::TableNominalDocument, typed_value};
    use novarocks_connector_api::connector::DiscoveredColumn;
    use novarocks_connector_types::PureConnectorCompileError;

    let schema = metadata.current_schema();
    let fields = schema.as_struct().fields();
    let mut columns = creation.reserve(fields.len())?;
    let document = {
        // Only the declaration validator authors connector errors here. Keep
        // caller interruptions distinct even inside the Serde visitor.
        let work = std::cell::RefCell::new(creation.observers().1);
        TableNominalDocument::from_metadata_checked(metadata, &|_| {
            work.borrow_mut()(1).map_err(PureConnectorCompileError::<ConnectorError>::Control)
        })
        .map_err(|error| match error {
            PureConnectorCompileError::Connector(error) => column_definition_error(error).into(),
            control => control,
        })?
    };
    for field in fields {
        creation.work(1)?;
        let data_type = typed_value::from_storage_field(
            field,
            &document.nominals,
            document.integers.get(&field.id).copied(),
            typed_value::StoragePurpose::Discovery,
            creation,
        )?
        .binding;
        let comment = if projection.comment {
            field
                .doc
                .as_deref()
                .map(|comment| DiscoveredColumn::copy_text(comment, creation))
                .transpose()?
        } else {
            None
        };
        let default_expression = crate::default_value::discover_column_default(
            field,
            projection.default_expression,
            creation,
        )?;
        columns.push(DiscoveredColumn {
            name: DiscoveredColumn::copy_text(&field.name, creation)?,
            data_type: projection.data_type.then_some(data_type),
            nullable: !field.required,
            comment,
            default_expression,
        });
    }
    Ok(columns)
}

fn definition_type(data_type: &Type) -> ConnectorTableDefinitionType {
    match data_type {
        Type::Primitive(PrimitiveType::Boolean) => ConnectorTableDefinitionType::Boolean,
        Type::Primitive(PrimitiveType::Int) => ConnectorTableDefinitionType::Int,
        Type::Primitive(PrimitiveType::Long) => ConnectorTableDefinitionType::BigInt,
        Type::Primitive(PrimitiveType::Float) => ConnectorTableDefinitionType::Float,
        Type::Primitive(PrimitiveType::Double) => ConnectorTableDefinitionType::Double,
        Type::Primitive(PrimitiveType::Decimal { precision, scale }) => {
            ConnectorTableDefinitionType::Decimal {
                precision: *precision,
                scale: *scale,
            }
        }
        Type::Primitive(PrimitiveType::Date) => ConnectorTableDefinitionType::Date,
        Type::Primitive(PrimitiveType::Time) => ConnectorTableDefinitionType::Time,
        Type::Primitive(
            value @ (PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs),
        ) => ConnectorTableDefinitionType::Timestamp {
            precision: if matches!(
                value,
                PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs
            ) {
                9
            } else {
                6
            },
            with_time_zone: matches!(
                value,
                PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs
            ),
        },
        Type::Primitive(PrimitiveType::String) => ConnectorTableDefinitionType::String,
        Type::Primitive(PrimitiveType::Uuid) => ConnectorTableDefinitionType::Uuid,
        Type::Primitive(PrimitiveType::Fixed(length)) => ConnectorTableDefinitionType::Binary {
            fixed_length: Some(*length),
        },
        Type::Primitive(PrimitiveType::Binary) => {
            ConnectorTableDefinitionType::Binary { fixed_length: None }
        }
        Type::Variant(_) => ConnectorTableDefinitionType::Variant,
        Type::List(list) => ConnectorTableDefinitionType::Array(Box::new(definition_type(
            &list.element_field.field_type,
        ))),
        Type::Map(map) => ConnectorTableDefinitionType::Map(
            Box::new(definition_type(&map.key_field.field_type)),
            Box::new(definition_type(&map.value_field.field_type)),
        ),
        Type::Struct(struct_type) => ConnectorTableDefinitionType::Struct(
            struct_type
                .fields()
                .iter()
                .map(|field| {
                    ConnectorTableDefinitionStructField::new(
                        Arc::<str>::from(field.name.as_str()),
                        definition_type(&field.field_type),
                    )
                })
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests;
