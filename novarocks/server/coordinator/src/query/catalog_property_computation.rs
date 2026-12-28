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

pub(crate) use novarocks_catalog::catalog_properties::CatalogPropertyCpuInput;
#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query::preparation::property_cpu_context::PropertyCpuContext;
    use novarocks_sql::semantic::command::CatalogCreateCommand;
    use novarocks_sql_parser::ast::TrinoCreateCatalog;
    use std::sync::Arc;

    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query::sql::session::SessionSqlState;
    use novarocks_query::test_support::AdmittedQuery;
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::ResultWindowAlias;
    use novarocks_sql::compiler::SqlCompileControl;
    use std::sync::RwLock;

    struct Fixture {
        root: AdmittedQuery,
        window: ResultWindowAlias,
        _control: StatementService,
    }
    impl Fixture {
        fn new() -> Self {
            let control =
                StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();

            control.admission.open();
            let (root, grant) =
                control.test_window(novarocks_query_results::ResultWindowClass::Local);
            Self {
                root,
                window: grant.retain_alias(),
                _control: control,
            }
        }
        fn trino_input(&self, source: &str) -> CatalogPropertyCpuInput {
            let novarocks_sql_parser::ast::TrinoStatement::CreateCatalog(statement) =
                novarocks_sql_parser::parser::parse_statement(source).unwrap()
            else {
                panic!("real typed CREATE CATALOG");
            };
            self.input_with_syntax(source, statement)
        }

        fn input_with_syntax(
            &self,
            source: &str,
            statement: TrinoCreateCatalog,
        ) -> CatalogPropertyCpuInput {
            let frozen = SessionSqlState::default();
            let (interpreter, functions) =
                novarocks_query::preparation::required_constant_eval::test_constant_functions(&[
                    &crate::fixtures::functions::Identity,
                ]);
            CatalogPropertyCpuInput {
                source: Arc::from(source),
                statement,
                context: PropertyCpuContext {
                    current_database: frozen.current_database().to_owned(),
                    sql_semantics: frozen.sql_semantics().clone(),
                    interpreter: Arc::new(interpreter),
                    control: SqlCompileControl::unbounded(),
                    scope: self.root.statement.clone(),
                    window: self.window.clone(),
                    catalog: Arc::new(RwLock::new(
                        novarocks_sql::planning::catalog::PlannerMemoryCatalog::default(),
                    )),
                    functions,
                    policy: crate::application::test_constant_policy(),
                },
            }
        }
        fn close(self) {
            assert_eq!(self.window.retained_payload_bytes(), 0);
            drop(self.window);
            self.root.statement.settle();
        }
    }

    pub(crate) fn prepare_catalog_for_test(source: &str) -> CatalogCreateCommand {
        let fixture = Fixture::new();
        let command = fixture
            .trino_input(source)
            .run()
            .expect("real catalog property preparation");
        fixture.close();
        command
    }

    #[test]
    fn typed_catalog_cpu_preserves_connector_properties_and_guard_exit() {
        let fixture = Fixture::new();
        let input = fixture.trino_input("CREATE CATALOG IF NOT EXISTS Warehouse USING iceberg COMMENT 'admitted' WITH (\"MixedKey\" = 'selected中')");
        let original_catalog = input.context.catalog.clone();
        let command = input.run().unwrap();
        assert_eq!(command.name, "Warehouse");
        assert!(command.if_not_exists);
        assert_eq!(command.connector_name, "iceberg");
        assert_eq!(
            command.properties,
            vec![("MixedKey".into(), "selected中".into())]
        );
        drop(original_catalog.try_write().expect("catalog guard exited"));
        drop(command);
        let error = fixture
            .trino_input(
                "CREATE CATALOG Warehouse USING iceberg WITH (same = 'first', same = 'second')",
            )
            .run()
            .unwrap_err();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_catalog_property"
        );
        assert!(error.user_error().unwrap().location().is_some());
        drop(error);
        fixture.close();
    }
    #[test]
    fn typed_create_catalog_lowers_without_the_legacy_sql_facade() {
        use novarocks_catalog::command::lower_semantic_create_catalog;
        let statement =
            prepare_catalog_for_test("CREATE CATALOG IF NOT EXISTS Warehouse USING iceberg");

        let command = lower_semantic_create_catalog(&statement).expect("lower catalog command");
        assert_eq!(command.catalog_name.as_str(), "warehouse");
        assert_eq!(command.display_name, "Warehouse");
        assert_eq!(command.connector_name, "iceberg");
        assert!(command.properties.is_empty());
        assert!(command.if_not_exists);

        let quoted =
            prepare_catalog_for_test(r#"CREATE CATALOG " Café.Warehouse-1 " USING iceberg"#);
        let lowered = lower_semantic_create_catalog(&quoted).expect("lower quoted catalog command");
        assert_eq!(lowered.catalog_name.as_str(), " café.warehouse-1 ");
        assert_eq!(lowered.display_name, " Café.Warehouse-1 ");
    }
}
