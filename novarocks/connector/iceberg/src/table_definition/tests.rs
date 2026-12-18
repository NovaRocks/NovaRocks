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

use std::time::{Duration, Instant};

use arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
use novarocks_connector_types::{
    ConnectorTableColumnPlanningFact, ConnectorTableColumnRole, ConnectorTableColumnSemanticKind,
    MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES, MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
};

use crate::iceberg::spec::{NestedField, StructType};

use super::*;

fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

#[test]
fn projects_fixed_nested_uuid_and_timestamp_types() {
    let nested = Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(
            1,
            "fixed_value",
            Type::Primitive(PrimitiveType::Fixed(16)),
        )),
        Arc::new(NestedField::optional(
            2,
            "uuid_value",
            Type::Primitive(PrimitiveType::Uuid),
        )),
        Arc::new(NestedField::optional(
            3,
            "timestamp_value",
            Type::Primitive(PrimitiveType::TimestamptzNs),
        )),
        Arc::new(NestedField::optional(
            4,
            "decimal_value",
            Type::Primitive(PrimitiveType::Decimal {
                precision: 18,
                scale: 4,
            }),
        )),
    ]));

    assert_eq!(
        definition_type(&nested),
        ConnectorTableDefinitionType::Struct(vec![
            ConnectorTableDefinitionStructField::new(
                "fixed_value",
                ConnectorTableDefinitionType::Binary {
                    fixed_length: Some(16),
                },
            ),
            ConnectorTableDefinitionStructField::new(
                "uuid_value",
                ConnectorTableDefinitionType::Uuid,
            ),
            ConnectorTableDefinitionStructField::new(
                "timestamp_value",
                ConnectorTableDefinitionType::Timestamp {
                    precision: 9,
                    with_time_zone: true,
                },
            ),
            ConnectorTableDefinitionStructField::new(
                "decimal_value",
                ConnectorTableDefinitionType::Decimal {
                    precision: 18,
                    scale: 4,
                },
            ),
        ])
    );
}

#[test]
fn definition_facts_exclude_hidden_system_columns() {
    let iceberg_schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                3,
                "_row_id",
                Type::Primitive(PrimitiveType::Long),
            )),
        ])
        .build()
        .expect("schema");
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int64, false),
        ArrowField::new("name", DataType::Utf8, true),
        ArrowField::new("_row_id", DataType::Int64, false),
    ]));
    let planning_facts = ConnectorTablePlanningFacts::try_new(
        &arrow_schema,
        vec![
            ConnectorTableColumnPlanningFact::new(
                0,
                ConnectorTableColumnVisibility::Sql,
                ConnectorTableColumnSemanticKind::None,
                ConnectorTableColumnRole::Ordinary,
            ),
            ConnectorTableColumnPlanningFact::new(
                1,
                ConnectorTableColumnVisibility::Sql,
                ConnectorTableColumnSemanticKind::None,
                ConnectorTableColumnRole::Ordinary,
            ),
            ConnectorTableColumnPlanningFact::new(
                2,
                ConnectorTableColumnVisibility::Hidden,
                ConnectorTableColumnSemanticKind::None,
                ConnectorTableColumnRole::RowLineageSystem,
            ),
        ],
        Vec::new(),
        Vec::new(),
        Vec::new(),
        context().max_total_payload_bytes(),
    )
    .expect("planning facts");

    let facts = table_definition_facts(
        &iceberg_schema,
        &arrow_schema,
        &planning_facts,
        None,
        &context(),
    )
    .expect("definition facts");

    assert_eq!(facts.columns().len(), 2);
    assert_eq!(facts.columns()[0].field_ordinal(), 0);
    assert_eq!(facts.columns()[1].field_ordinal(), 1);
}

mod discovery;
