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

use novarocks_catalog::connector::*;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::preparation::request::ungoverned_connector_deadline;
use novarocks_resource_api::stop::StopSource;
pub fn connector_request_context(
    stop: novarocks_resource_api::stop::StopToken,
) -> Result<ConnectorRequestContext, String> {
    ConnectorRequestContext::try_new(
        ungoverned_connector_deadline(),
        stop,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .map_err(|error| error.to_string())
}

#[cfg(test)]
pub fn test_request_context() -> ConnectorRequestContext {
    connector_request_context(StopSource::new().view()).expect("test connector request context")
}

#[cfg(test)]
mod source_value_type_tests {
    use super::{sql_column_from_connector_binding, sql_columns_from_connector_metadata};
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_catalog_types::schema::{ColumnDefault, SqlType};
    use novarocks_connector_types::{
        CatalogName, ConnectorColumnDefault, ConnectorTableDefinitionFacts, ConnectorTableHandle,
        ConnectorTableIdentity,
    };
    use novarocks_connector_types::{
        ConnectorTableColumnPlanningFact, ConnectorTableColumnRole,
        ConnectorTableColumnVisibility as V, ConnectorTablePlanningFacts,
    };
    use novarocks_scalar_types::{
        FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType as L, ValueTypeRef,
        ValueTypeStorageLifetime as S,
    };
    use novarocks_sql::column_value_type::ColumnValueType;
    use std::sync::Arc;

    #[test]
    fn authored_uuid_and_variant_field_roots_reach_exact_catalog_value_types() {
        for (carrier, domain, declaration) in [
            (DataType::FixedSizeBinary(16), L::Uuid, SqlType::Uuid),
            (DataType::LargeBinary, L::Variant, SqlType::Variant),
            (DataType::Binary, L::Physical, SqlType::Binary),
        ] {
            let binding = FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap();
            let column = sql_column_from_connector_binding(
                "value",
                &binding,
                &ConnectorTablePlanningFacts::empty(),
                0,
            )
            .unwrap();
            assert_eq!(column.declared_value_type().unwrap(), binding);
            assert_eq!(column.logical_type, Some(declaration));
        }
    }

    #[test]
    fn complete_nested_connector_declaration_preserves_domains_and_normalized_dictionary_layout() {
        let uuid = ValueTypeRef::try_new(ValueKind::Nominal(L::Uuid), false, S::pure()).unwrap();
        let variant =
            ValueTypeRef::try_new(ValueKind::Nominal(L::Variant), true, S::pure()).unwrap();
        let list = ValueTypeRef::try_new(ValueKind::List(variant), false, S::pure()).unwrap();
        let string = ValueTypeRef::try_new(ValueKind::String, true, S::pure()).unwrap();
        let declaration = ValueTypeRef::try_new(
            ValueKind::Struct(
                vec![
                    ValueField::new("u", uuid, S::pure()),
                    ValueField::new("items", list, S::pure()),
                    ValueField::new("codes", string, S::pure()),
                ]
                .into_boxed_slice(),
            ),
            true,
            S::pure(),
        )
        .unwrap();
        let source = DataType::Struct(
            vec![
                Field::new("u", DataType::FixedSizeBinary(16), false).with_metadata(
                    std::collections::HashMap::<String, String>::from([(
                        "nr_logical_type".into(),
                        "unknown-source-attribute".into(),
                    )]),
                ),
                Field::new(
                    "items",
                    DataType::List(Arc::new(Field::new(
                        "source_item",
                        DataType::LargeBinary,
                        true,
                    ))),
                    false,
                ),
                Field::new(
                    "codes",
                    DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
                    true,
                ),
            ]
            .into(),
        );
        let ty = FunctionValueType::try_from_value(
            declaration,
            ValueLayout::try_new(&source, S::pure()).unwrap(),
        )
        .unwrap();
        let column = sql_column_from_connector_binding(
            "record",
            &ty,
            &ConnectorTablePlanningFacts::empty(),
            0,
        )
        .unwrap();
        assert_eq!(column.declared_value_type().unwrap(), ty);
        assert_eq!(ty.child_at(0).unwrap().logical_type(), L::Uuid);
        assert_eq!(
            ty.child_at(1).unwrap().child_at(0).unwrap().logical_type(),
            L::Variant
        );
        assert_eq!(ty.child_at(2).unwrap().data_type(), &DataType::Utf8);
    }

    #[test]
    fn checked_connector_declaration_refuses_wrong_carriers() {
        for (carrier, domain) in [
            (DataType::FixedSizeBinary(15), L::Uuid),
            (DataType::Utf8, L::Uuid),
            (DataType::Binary, L::Variant),
        ] {
            assert!(FunctionValueType::try_with_logical_type(carrier, true, domain).is_err());
        }
    }

    #[test]
    fn historical_read_metadata_cannot_supply_write_columns_even_without_partitions() {
        use novarocks_connector_api::connector::*;
        use novarocks_connector_types::{
            ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorWriteFieldRequest,
        };
        let source = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::LargeBinary,
            true,
        )]));
        let current = ConnectorTablePlanningFacts::try_new(
            &source,
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    V::Sql,
                    ConnectorTableColumnRole::Ordinary,
                )
                .with_write_default(Some(ConnectorColumnDefault::Binary(
                    bytes::Bytes::from_static(&[7]),
                )))
                .with_write_input(Some(
                    ConnectorWriteFieldRequest::try_new_typed(
                        source.field(0).clone(),
                        FunctionValueType::new(DataType::LargeBinary, true),
                    )
                    .unwrap(),
                )),
            ],
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
        let historical = ConnectorTablePlanningFacts::try_new_snapshot_source(
            &source,
            current.column_facts().to_vec(),
            vec![],
            vec![],
        )
        .unwrap();
        let selected_catalog_name = CatalogName::parse("test").unwrap();
        let metadata = crate::connector::schema_creation::declared_test_metadata(
            ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("source"),
                },
                planning_facts: historical,
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    selected_catalog_name,
                    bytes::Bytes::from_static(b"table"),
                )
                .unwrap(),
            },
            source,
            vec![FunctionValueType::new(DataType::LargeBinary, true)],
        );
        // The source remains a valid read declaration. A snapshot carrying
        // stale write facts still cannot become a Current write target.
        assert_eq!(
            sql_columns_from_connector_metadata(&metadata).unwrap()[0].data_type,
            DataType::LargeBinary
        );
        assert!(
            super::connector_write_column(&metadata, 0, None)
                .unwrap_err()
                .contains("no current write authority")
        );
        assert!(
            crate::query_execution::dml::insert::insert_columns_from_connector_metadata(&metadata)
                .unwrap_err()
                .contains("no current write authority")
        );
        assert!(super::require_current_write_authority(&current).is_ok());
        let mut current_metadata = metadata;
        current_metadata.planning_facts = current;
        assert_eq!(
            super::connector_write_column(&current_metadata, 0, None)
                .unwrap()
                .data_type,
            DataType::LargeBinary
        );
        assert_eq!(
            crate::query_execution::dml::insert::insert_columns_from_connector_metadata(
                &current_metadata
            )
            .unwrap()[0]
                .write_default,
            Some(ColumnDefault::Binary(vec![7]))
        );
    }

    #[test]
    fn hidden_fields_leave_default_facts_at_their_original_schema_ordinals() {
        use novarocks_connector_api::connector::*;
        let source = Arc::new(Schema::new(vec![
            Field::new("left", DataType::Int64, false),
            Field::new("hidden", DataType::Int64, false),
            Field::new("right", DataType::FixedSizeBinary(16), true),
        ]));
        let uuid = [0x5a; 16];
        let declarations = [
            (V::Sql, ConnectorColumnDefault::Int64(11)),
            (V::Hidden, ConnectorColumnDefault::Int64(99)),
            (V::Sql, ConnectorColumnDefault::Uuid(uuid)),
        ]
        .into_iter()
        .enumerate()
        .map(|(ordinal, (visibility, default))| {
            ConnectorTableColumnPlanningFact::new(
                ordinal as u32,
                visibility,
                ConnectorTableColumnRole::Ordinary,
            )
            .with_write_default(Some(default))
        })
        .collect();
        let planning =
            ConnectorTablePlanningFacts::try_new(&source, declarations, vec![], vec![], vec![])
                .unwrap();
        let selected_catalog_name = CatalogName::parse("test").unwrap();
        let metadata = crate::connector::schema_creation::declared_test_metadata(
            ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("source"),
                },
                planning_facts: planning,
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    selected_catalog_name,
                    bytes::Bytes::from_static(b"table"),
                )
                .unwrap(),
            },
            source,
            vec![
                FunctionValueType::new(DataType::Int64, false),
                FunctionValueType::new(DataType::Int64, false),
                FunctionValueType::try_with_logical_type(
                    DataType::FixedSizeBinary(16),
                    true,
                    L::Uuid,
                )
                .unwrap(),
            ],
        );
        let columns = sql_columns_from_connector_metadata(&metadata).unwrap();
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].write_default, Some(ColumnDefault::Int64(11)));
        assert_eq!(columns[1].write_default, Some(ColumnDefault::Uuid(uuid)));
        assert_eq!(
            columns[1].declared_value_type().unwrap().logical_type(),
            L::Uuid
        );
    }

    #[test]
    fn column_names_never_author_domains() {
        for (name, carrier) in [
            ("variant", DataType::LargeBinary),
            ("json", DataType::Binary),
            ("uuid", DataType::FixedSizeBinary(16)),
        ] {
            let physical = FunctionValueType::new(carrier, true);
            let column = sql_column_from_connector_binding(
                name,
                &physical,
                &ConnectorTablePlanningFacts::empty(),
                0,
            )
            .unwrap();
            let declared = column.declared_value_type().unwrap();
            assert_eq!(declared, physical);
            assert_eq!(declared.logical_type(), L::Physical);
            assert_eq!(declared.data_type(), physical.data_type());
            assert!(declared.nullable());
            assert_eq!(column.logical_type, Some(SqlType::Binary));
        }
    }
}
