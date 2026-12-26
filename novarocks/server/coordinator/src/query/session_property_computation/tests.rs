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

use super::*;
use novarocks_connector_types::ConnectorName;
use novarocks_iceberg::catalog_config::{
    IcebergCatalogReadConfig, PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE,
    PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY as ROWS,
    PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY as SIZE, parse_parquet_read_block_size,
    validate_parquet_read_block_rows,
};
use novarocks_query::sql::session::registry::{
    CatalogPropertyDeclarationFactory, CatalogPropertyIdentity, CatalogPropertyMetadata,
    PropertyDeclaration, SessionCatalogPropertyAdmission, SessionPropertyError,
    SessionPropertyValue,
};
use novarocks_workload_control::{
    ResourceConfig, RootWork, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
};
use std::collections::BTreeMap;

struct SystemOnly;
impl SessionCatalogPropertyPort for SystemOnly {
    fn session_property_catalog(
        &self,
        _: &str,
    ) -> Result<
        novarocks_query::sql::session::registry::SessionCatalogPropertyAdmission,
        QueryServiceError,
    > {
        panic!("a system property has no catalog scope")
    }
}

struct Fixture {
    root: RootWork,
    window: ResultWindowAlias,
    _control: WorkloadControl,
}
impl Fixture {
    fn new() -> Self {
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1 << 20,
                control_bytes: 1024,
                per_scope_bytes: (1 << 20) - 1024,
            },
        )
        .unwrap();

        control.mark_ready().unwrap();
        let (root, grant) = control
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                novarocks_workload_control::ResultWindowClass::Local,
            )
            .unwrap();
        Self {
            root,
            window: grant.retain_alias(),
            _control: control,
        }
    }
    fn input(&self, sql: &str, staged: SessionSqlState) -> SessionPropertyCpuInput {
        self.input_with_catalogs(
            sql,
            staged,
            Arc::new(SessionPropertyRegistry::new().unwrap()),
            Arc::new(SystemOnly),
        )
    }
    fn input_with_catalogs(
        &self,
        sql: &str,
        staged: SessionSqlState,
        registry: Arc<SessionPropertyRegistry>,
        catalogs: Arc<dyn SessionCatalogPropertyPort>,
    ) -> SessionPropertyCpuInput {
        let mutation = match novarocks_sql_parser::parser::parse_statement(sql).unwrap() {
            ast::TrinoStatement::SetSession(set) => ScopedSessionMutation::Set {
                name: set.name,
                value: set.value,
            },
            ast::TrinoStatement::ResetSession(reset) => ScopedSessionMutation::Reset {
                name: reset.name,
                span: reset.span,
            },
            _ => panic!("SET SESSION or RESET SESSION fixture"),
        };
        use crate::fixtures::functions::{Numeric, Value};
        let (interpreter, functions) =
            crate::query_execution::required_constant_eval::test_constant_functions(&[
                &Numeric, &Value,
            ]);
        SessionPropertyCpuInput {
            source: Arc::from(sql),
            mutation: SessionPropertyMutation {
                mutation: Box::new(mutation),
                parameters: None,
                catalogs,
            },
            staged,
            statement_time: crate::application::test_statement_time(),
            registry,
            interpreter: Arc::new(interpreter),
            control: SqlCompileControl::unbounded(),
            scope: self.root.owner.scope(),
            window: self.window.clone(),
            catalog: Arc::new(RwLock::new(Default::default())),
            functions,
            policy: crate::application::test_constant_policy(),
        }
    }
    fn close(self) {
        assert_eq!(self.window.retained_payload_bytes(), 0);
        drop(self.window);
        self.root.owner.complete();
        self.root.business.release();
    }
}
#[test]
fn scoped_query_cpu_uses_real_parser_and_checked_root_retention() {
    let workload = WorkloadControl::try_new(
        WorkloadConfig::default(),
        ResourceConfig {
            total_bytes: 1 << 20,
            control_bytes: 1024,
            per_scope_bytes: (1 << 20) - 1024,
        },
    )
    .unwrap();

    workload.mark_ready().unwrap();
    let root = workload
        .root_admission()
        .begin_query_root_with_deferred_deadline()
        .unwrap();
    let window = ResultWindowAlias::from_root_owner(&root.owner).unwrap();
    let registry = Arc::new(SessionPropertyRegistry::new().unwrap());
    let live = SessionSqlState::default();
    let source = "WITH SESSION query_priority = 3 + 4, query_max_run_time = concat(CAST(1 + 2 AS VARCHAR), 's'), novarocks_enable_scan_datacache = true AND false, novarocks_explain_detail = 'LOGICAL_VERBOSE' SELECT 1 AS answer";
    let parsed = novarocks_sql_parser::parser::parse_query(source).unwrap();
    let catalogs = Arc::new(
        crate::query_execution::kernels::SessionCatalogResolver::new(
            Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service()),
            None,
            Arc::new(crate::query_execution::compiler::TestConnectorControlRegistry::default()),
            Arc::clone(&registry),
            Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
        ),
    );
    let run = |phase, original, statement| {
        use crate::fixtures::functions::{Numeric, Text};
        let (interpreter, functions) =
            crate::query_execution::required_constant_eval::test_constant_functions(&[
                &Numeric, &Text,
            ]);
        QuerySessionPropertyCpuInput {
            phase,
            source: Arc::from(source),
            parameters: None,
            statement,
            original,
            registry: registry.clone(),
            catalogs: catalogs.clone(),
            context: PropertyCpuContext {
                current_database: live.current_database().to_owned(),
                sql_semantics: live.sql_semantics().clone(),
                interpreter: Arc::new(interpreter),
                control: SqlCompileControl::unbounded(),
                scope: root.owner.scope(),
                window: window.clone(),
                catalog: Arc::new(RwLock::new(Default::default())),
                functions,
                policy: crate::application::test_constant_policy(),
            },
        }
        .run()
        .unwrap()
    };
    use super::super::compiler::ExplainInput;
    use novarocks_resource_group_types::{PriorityOrigin, QueryPriority};
    for statement in [
        QueryFamily::Read(Box::new(parsed.clone())),
        QueryFamily::Explain(ExplainInput::plan(Box::new(parsed.clone()))),
        QueryFamily::Explain(ExplainInput::analyze(Box::new(parsed.clone()), false)),
    ] {
        let phase = PropertyPhase::before_admission(&statement);
        let prepared = run(phase, live.clone(), statement);
        assert_eq!(
            prepared.state.execution_settings().query_max_run_time(),
            Some(std::time::Duration::from_secs(3))
        );
        let prepared = if matches!(prepared.statement, QueryFamily::Explain(_)) {
            assert_eq!(
                prepared.state.execution_settings().explain_detail(),
                live.execution_settings().explain_detail()
            );
            assert!(prepared.state.execution_settings().enable_scan_datacache());
            assert_eq!(
                prepared.state.property_inputs().query_priority().unwrap(),
                QueryPriority::DEFAULT
            );
            run(PropertyPhase::Admitted, prepared.state, prepared.statement)
        } else {
            prepared
        };
        assert_eq!(prepared.statement.query(), &parsed);
        assert_eq!(
            prepared.state.execution_settings().query_max_run_time(),
            Some(std::time::Duration::from_secs(3))
        );
        assert!(!prepared.state.execution_settings().enable_scan_datacache());
        assert_eq!(
            prepared.state.execution_settings().explain_detail(),
            novarocks_query::sql::session::ExplainDetail::LogicalVerbose
        );
        assert_eq!(
            prepared.state.property_inputs().query_priority().unwrap(),
            QueryPriority {
                value: 7,
                origin: PriorityOrigin::Statement
            }
        );
    }
    assert_eq!(
        live.property_inputs().query_priority().unwrap(),
        QueryPriority::DEFAULT
    );
    assert_eq!(live.execution_settings().query_max_run_time(), None);
    assert!(live.execution_settings().enable_scan_datacache());
    assert_eq!(window.retained_payload_bytes(), 0);
    drop(window);
    root.owner.complete();
}

struct IcebergReadProperties(ConnectorName);

impl CatalogPropertyDeclarationFactory for IcebergReadProperties {
    fn connector_name(&self) -> &ConnectorName {
        &self.0
    }

    fn declarations(
        &self,
        _: &CatalogPropertyIdentity,
        configuration: &[(String, String)],
    ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
        let (rows, size) = IcebergCatalogReadConfig::session_defaults(configuration).unwrap();
        Ok(vec![
            PropertyDeclaration::catalog(
                ROWS,
                SessionPropertyType::Integer,
                Some(SessionPropertyValue::Integer(rows)),
                "Parquet batch row limit",
                false,
                |value| match value {
                    SessionPropertyValue::Integer(rows) => {
                        validate_parquet_read_block_rows(*rows).map(|_| ())
                    }
                    _ => Err("Expected INTEGER".into()),
                },
            )?,
            PropertyDeclaration::catalog(
                SIZE,
                SessionPropertyType::Varchar,
                Some(SessionPropertyValue::Varchar(size)),
                "Parquet batch byte limit",
                false,
                |value| match value {
                    SessionPropertyValue::Varchar(size) => {
                        parse_parquet_read_block_size(size).map(|_| ())
                    }
                    _ => Err("Expected a data size".into()),
                },
            )?,
        ])
    }
}

struct ReadCatalogs(BTreeMap<&'static str, Arc<CatalogPropertyMetadata>>);

impl SessionCatalogPropertyPort for ReadCatalogs {
    fn session_property_catalog(
        &self,
        catalog: &str,
    ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
        Ok(SessionCatalogPropertyAdmission::Ready(
            self.0[catalog].clone(),
        ))
    }
}

pub(crate) struct CatalogReadStep {
    pub(crate) step: u8,
    pub(crate) catalog: &'static str,
    pub(crate) state: SessionSqlState,
    pub(crate) rows: Option<i32>,
    pub(crate) size: Option<&'static str>,
}

pub(crate) fn capture_catalog_read_settings(
    identity: impl Fn(&str) -> CatalogPropertyIdentity,
) -> Vec<CatalogReadStep> {
    const DEFAULT: &str = "ice_default";
    const OUTPUT: &str = "ice_rest_parquet_output";
    const SESSION: &str = "ice_rest_parquet_session";
    let registry = Arc::new(
        SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(IcebergReadProperties(
            ConnectorName::parse("iceberg").unwrap(),
        ))])
        .unwrap(),
    );
    let catalogs = Arc::new(ReadCatalogs(
        [
            (DEFAULT, 8192, "16MB"),
            (OUTPUT, 512, "32MB"),
            (SESSION, 128, "0B"),
        ]
        .into_iter()
        .map(|(name, rows, size)| {
            let configuration = if name == DEFAULT {
                vec![]
            } else {
                vec![
                    (PARQUET_MAX_READ_BLOCK_ROW_COUNT.into(), rows.to_string()),
                    (PARQUET_MAX_READ_BLOCK_SIZE.into(), size.into()),
                ]
            };
            let metadata = registry
                .bind_catalog(name, identity(name), &configuration)
                .unwrap();
            assert_eq!(
                metadata.lookup(ROWS).unwrap().default_value(),
                Some(&SessionPropertyValue::Integer(rows))
            );
            assert_eq!(
                metadata.lookup(SIZE).unwrap().default_value(),
                Some(&SessionPropertyValue::Varchar(size.into()))
            );
            (name, Arc::new(metadata))
        })
        .collect(),
    ));
    let fixture = Fixture::new();
    let (interpreter, metadata) =
        crate::query_execution::required_constant_eval::test_constant_functions(&[
            &crate::fixtures::functions::Identity,
        ]);
    let catalog = Arc::new(RwLock::new(Default::default()));
    let functions: Arc<dyn SqlFunctionCatalog> = metadata;
    let control = SqlCompileControl::unbounded();
    let scope = fixture.root.owner.scope();
    let prepare_query = |source: &str, live: &SessionSqlState| {
        let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
        let evaluator = SessionPropertyEvaluation {
            interpreter: &interpreter,
            sql_semantics: live.statement_sql_semantics(crate::application::test_statement_time()),
            control: &control,
            scope: &scope,
            window: &fixture.window,
            catalog: &catalog,
            functions: &functions,
            policy: crate::application::test_constant_policy(),
            parameters: None,
        };
        registry
            .prepare_query_session(
                source,
                &query.session_properties,
                live,
                catalogs.as_ref(),
                &control,
                |original, property, value| {
                    evaluator.evaluate(
                        original,
                        value,
                        &property.qualified_name(),
                        property.value_type(),
                    )
                },
            )
            .unwrap()
    };
    let mutate = |source: &str, live: &mut SessionSqlState| {
        let mutation =
            fixture.input_with_catalogs(source, live.clone(), registry.clone(), catalogs.clone());
        let prepared = mutation.run().unwrap();
        live.apply_effects(&prepared.effects).unwrap();
    };
    let mut observations = Vec::new();
    let mut record = |step, catalog, state: &SessionSqlState, rows, size| {
        observations.push(CatalogReadStep {
            step,
            catalog,
            state: state.clone(),
            rows,
            size,
        });
    };
    let mut live = SessionSqlState::default();
    record(3, DEFAULT, &live, None, None);
    record(7, OUTPUT, &live, None, None);
    record(8, SESSION, &live, None, None);
    mutate(
        "SET SESSION ice_rest_parquet_output.parquet_max_read_block_row_count = 256",
        &mut live,
    );
    record(10, OUTPUT, &live, Some(256), None);
    record(11, SESSION, &live, None, None);
    let query = |size| {
        format!(
            "WITH SESSION ice_rest_parquet_output.{ROWS} = 512, ice_rest_parquet_output.{SIZE} = '{size}' SELECT count(v) FROM ice_rest_parquet_output.db.read_blocks"
        )
    };
    record(
        12,
        OUTPUT,
        &prepare_query(&query("1kB"), &live),
        Some(512),
        Some("1kB"),
    );
    let plain = prepare_query(
        "SELECT count(v) FROM ice_rest_parquet_output.db.read_blocks",
        &live,
    );
    assert_eq!(
        plain.property_inputs().raw_catalog_value(OUTPUT, ROWS),
        Some("256")
    );
    assert_eq!(
        plain.property_inputs().raw_catalog_value(OUTPUT, SIZE),
        None
    );
    record(
        13,
        OUTPUT,
        &prepare_query(&query("0B"), &live),
        Some(512),
        Some("0B"),
    );
    mutate(
        "SET SESSION ice_rest_parquet_session.parquet_max_read_block_row_count = 256",
        &mut live,
    );
    mutate(
        "SET SESSION ice_rest_parquet_session.parquet_max_read_block_size = '1kB'",
        &mut live,
    );
    record(15, SESSION, &live, Some(256), Some("1kB"));
    mutate(
        "RESET SESSION ice_rest_parquet_output.parquet_max_read_block_row_count",
        &mut live,
    );
    mutate(
        "RESET SESSION ice_rest_parquet_session.parquet_max_read_block_row_count",
        &mut live,
    );
    mutate(
        "RESET SESSION ice_rest_parquet_session.parquet_max_read_block_size",
        &mut live,
    );
    record(17, OUTPUT, &live, None, None);
    record(18, SESSION, &live, None, None);
    fixture.close();
    observations
}

#[test]
fn catalog_read_settings_follow_set_with_and_reset() {
    use novarocks_connector_types::{
        CatalogName, ConnectorControlRuntimeId, LocalConnectorBindingEpoch,
        LocalConnectorBindingKey,
    };
    let observations = capture_catalog_read_settings(|name| {
        let generation = match name {
            "ice_default" => 1,
            "ice_rest_parquet_output" => 2,
            "ice_rest_parquet_session" => 3,
            other => panic!("unexpected catalog {other}"),
        };
        let catalog_name = CatalogName::parse(name).unwrap();
        CatalogPropertyIdentity {
            source_entry_id: uuid::Uuid::from_u128(u128::from(generation)),
            control_runtime_id: ConnectorControlRuntimeId::from_bytes([generation; 16]),
            catalog_name: catalog_name.clone(),
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            generation: u64::from(generation),
            binding_key: LocalConnectorBindingKey {
                catalog_name,
                incarnation: LocalConnectorBindingEpoch::from_bytes([generation; 16]),
            },
        }
    });
    for item in observations {
        let properties = item.state.property_inputs();
        let rows = item.rows.map(|rows| rows.to_string());
        assert_eq!(
            properties.raw_catalog_value(item.catalog, ROWS),
            rows.as_deref(),
            "step {}: retained row override",
            item.step
        );
        assert_eq!(
            properties.raw_catalog_value(item.catalog, SIZE),
            item.size,
            "step {}: retained byte override",
            item.step
        );
    }
}

#[test]
fn set_prepares_typed_values_and_effects_without_optional_folding() {
    let fixture = Fixture::new();
    let mut state = SessionSqlState::default();
    state
        .apply_session_property_text(
            &SessionPropertyRegistry::new().unwrap(),
            "novarocks_disable_optimizer_rules",
            "FoldConstant",
        )
        .unwrap();
    let prepared = fixture
        .input(
            "SET SESSION novarocks_pipeline_dop = 1 + CASE WHEN false AND (1 / 0 = 1) THEN 0 ELSE 2 END",
            state,
        )
        .run()
        .unwrap();
    assert_eq!(prepared.staged.execution_settings().pipeline_dop(), Some(3));
    assert_eq!(
        prepared.effects.set_properties().collect::<Vec<_>>(),
        vec![("novarocks_pipeline_dop".into(), "3".into())]
    );
    assert!(fixture.window.retained_payload_bytes() > 0);
    drop(prepared);
    fixture.close();
}
#[test]
fn refused_assignment_does_not_publish_session_state() {
    let fixture = Fixture::new();
    let state = SessionSqlState::default();
    let error = fixture
        .input("SET SESSION trc_unknown = true", state.clone())
        .run()
        .err()
        .unwrap();
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.admit.invalid_session_property"
    );
    assert_eq!(state.execution_settings().pipeline_dop(), None);
    assert!(
        state
            .render_session_property("novarocks_pipeline_dop")
            .is_none()
    );
    assert!(error.user_error().unwrap().location().is_some());
    drop(error);
    fixture.close();
}
#[test]
fn property_locations_distinguish_lookup_validation_and_required_evaluation() {
    let fixture = Fixture::new();
    for (sql, location) in [
        ("SET SESSION trc_unknown = 1", true),
        ("SET SESSION decimal_overflow_to_double = 1 / 0", true),
        ("SET SESSION query_max_run_time = '-1s'", true),
        ("SET SESSION novarocks_pipeline_dop = 1.5", false),
        ("SET SESSION novarocks_pipeline_dop = NULL", true),
        ("SET SESSION novarocks_pipeline_dop = missing_column", false),
        ("SET SESSION novarocks_pipeline_dop = (SELECT 1)", false),
        ("SET SESSION novarocks_pipeline_dop = 1 / 0", false),
    ] {
        let error = fixture
            .input(sql, SessionSqlState::default())
            .run()
            .err()
            .unwrap_or_else(|| panic!("{sql} must fail"));
        let user = error.user_error().unwrap();
        assert_eq!(
            user.code().as_str(),
            "sql.admit.invalid_session_property",
            "{sql}"
        );
        assert_eq!(user.location().is_some(), location, "{sql}");
    }
    fixture.close();
}

#[test]
fn declared_required_ineligibility_is_distinct_from_missing_execution_capability() {
    let original = SharedFailureCause::new(
        novarocks_sql::compiler::PackageSemanticsError::UnsupportedCapability(
            "an uninstalled execution capability".into(),
        ),
    );
    let error = evaluation_error(
        SqlConstantEvaluationError::Source(original.clone()),
        "novarocks_pipeline_dop",
    );
    assert_eq!(error.failure_cause(), Some(&original));
    assert!(
        error
            .user_error()
            .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
    );
    let eligibility = SharedFailureCause::new(
        crate::query_execution::required_constant_eval::RequiredConstantEligibilityFailure::new(),
    );
    let error = evaluation_error(
        SqlConstantEvaluationError::Source(eligibility.clone()),
        "novarocks_pipeline_dop",
    );
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.admit.invalid_session_property"
    );
    assert_eq!(error.failure_cause(), Some(&eligibility));
}

#[derive(Debug)]
struct OriginalData;
impl std::fmt::Display for OriginalData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("selected division failure")
    }
}
impl std::error::Error for OriginalData {}
impl FailureProjection for OriginalData {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_functions::DataFailureReason::DivisionByZero.failure_fact()
    }
}
#[test]
fn property_business_boundary_preserves_outer_and_control_source_identity() {
    let source = SharedFailureCause::new(OriginalData);
    let source_error = evaluation_error(
        SqlConstantEvaluationError::Source(source.clone()),
        "novarocks_pipeline_dop",
    );
    assert_eq!(source_error.failure_cause(), Some(&source));
    assert!(
        source_error
            .user_error()
            .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
    );
    let compile =
        compile_error_for_target(SqlCompileError::CompilationSource(source.clone()), None);
    assert_eq!(compile.failure_cause(), Some(&source));
    assert!(
        compile
            .user_error()
            .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
    );
    let outer = evaluation_error(
        SqlConstantEvaluationError::Outer(source.clone()),
        "novarocks_pipeline_dop",
    );
    assert_eq!(outer.failure_cause(), Some(&source));
    assert!(
        outer
            .user_error()
            .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
    );
    let control = evaluation_error(
        SqlConstantEvaluationError::Control(novarocks_scalar_types::CompileControlError::Source(
            source.clone(),
        )),
        "novarocks_pipeline_dop",
    );
    assert!(
        control
            .user_error()
            .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
    );
    let Some(novarocks_scalar_types::CompileControlError::Source(original)) =
        control.compile_control_error()
    else {
        panic!("original control source");
    };
    assert_eq!(original, source);
}
