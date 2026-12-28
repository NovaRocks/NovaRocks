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

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use novarocks_catalog::create_table_ddl::build_iceberg_create_table_ddl;
    use novarocks_connector_api::connector::ConnectorTableMetadata;
    use novarocks_connector_types::{
        CatalogName, ConnectorTableDefinitionColumn, ConnectorTableDefinitionFacts,
        ConnectorTableDefinitionStructField, ConnectorTableDefinitionType, ConnectorTableHandle,
        ConnectorTableIdentity, ConnectorTablePlanningFacts,
    };
    use std::sync::Arc;

    fn loaded_table(
        table_comment: Option<&str>,
        column_comment: Option<&str>,
        data_type: ConnectorTableDefinitionType,
        nullable: bool,
    ) -> ConnectorTableMetadata {
        let catalog_name = CatalogName::parse("cat").expect("catalog name");
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Int32,
            nullable,
        )]));
        let planning_facts = ConnectorTablePlanningFacts::empty();
        let definition_facts = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &planning_facts,
            vec![ConnectorTableDefinitionColumn::new(
                0,
                data_type,
                nullable,
                column_comment.map(Arc::from),
            )],
            table_comment.map(Arc::from),
        )
        .expect("definition facts");
        crate::connector::schema_creation::declared_test_metadata(
            novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    catalog_name: catalog_name.clone(),
                    namespace: Arc::from("ns"),
                    table: Arc::from("tbl"),
                },
                planning_facts,
                definition_facts,
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(catalog_name, Bytes::from_static(b"table"))
                    .expect("table handle"),
            },
            schema,
            vec![novarocks_scalar_types::FunctionValueType::new(
                DataType::Int32,
                nullable,
            )],
        )
    }

    #[test]
    fn emits_table_and_column_comments_with_escaping() {
        let loaded = loaded_table(
            Some("it's great"),
            Some("owner's id"),
            ConnectorTableDefinitionType::Int,
            false,
        );
        let ddl = build_iceberg_create_table_ddl("cat", "ns", "tbl", &loaded, Vec::new())
            .expect("build ddl");
        assert!(ddl.contains("id integer NOT NULL COMMENT 'owner''s id'"));
        assert!(ddl.contains("COMMENT 'it''s great'"));
    }

    #[test]
    fn renders_declared_properties_and_quoted_names_as_trino_ddl() {
        use novarocks_connector_types::DdlPropertyValue as Value;

        let loaded = loaded_table(None, None, ConnectorTableDefinitionType::Int, true);
        let ddl = build_iceberg_create_table_ddl(
            "cat",
            "Mixed Case",
            "select",
            &loaded,
            vec![
                ("format".into(), Value::Varchar("PARQUET".into())),
                ("format_version".into(), Value::Integer(2)),
                (
                    "partitioning".into(),
                    Value::ArrayVarchar(vec![Some("bucket(id, 4)".into())]),
                ),
            ],
        )
        .expect("build ddl");
        assert_eq!(
            ddl,
            "CREATE TABLE cat.\"Mixed Case\".\"select\" (\n   id integer\n)\nWITH (\n   format = 'PARQUET',\n   format_version = 2,\n   partitioning = ARRAY['bucket(id, 4)']\n)"
        );
        assert!(novarocks_query::sql::parse_single_statement(&ddl).is_ok());
    }

    #[test]
    fn renders_fixed_and_nested_definition_types() {
        let loaded = loaded_table(
            None,
            None,
            ConnectorTableDefinitionType::Array(Box::new(ConnectorTableDefinitionType::Struct(
                vec![ConnectorTableDefinitionStructField::new(
                    "payload",
                    ConnectorTableDefinitionType::Map(
                        Box::new(ConnectorTableDefinitionType::String),
                        Box::new(ConnectorTableDefinitionType::Binary {
                            fixed_length: Some(16),
                        }),
                    ),
                )],
            ))),
            true,
        );
        let ddl = build_iceberg_create_table_ddl("cat", "ns", "tbl", &loaded, Vec::new())
            .expect("build ddl");
        assert!(ddl.contains("array(ROW(payload map(varchar, varbinary)))"));
    }

    #[test]
    fn no_comment_clause_when_comment_is_empty() {
        let loaded = loaded_table(Some(""), None, ConnectorTableDefinitionType::Int, true);
        let ddl = build_iceberg_create_table_ddl("cat", "ns", "tbl", &loaded, Vec::new())
            .expect("build ddl");
        assert!(!ddl.contains("COMMENT"));
    }

    #[test]
    fn empty_definition_facts_fail_closed() {
        let mut loaded = loaded_table(None, None, ConnectorTableDefinitionType::Int, true);
        loaded.definition_facts = ConnectorTableDefinitionFacts::empty();
        let error = build_iceberg_create_table_ddl("cat", "ns", "tbl", &loaded, Vec::new())
            .expect_err("empty definition facts must fail");
        assert!(error.contains("unsupported"));
    }
}
