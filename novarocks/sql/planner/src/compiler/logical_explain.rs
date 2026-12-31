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

//! Logical EXPLAIN's pure catalog observation and original analysis terminal.

mod estimates;
pub use estimates::{SqlColumnEstimates, SqlEstimateInput, SqlOutputEstimates};

use super::{
    CatalogRelationFact, CatalogRelationNeed, ExplainLevel, SqlAnalyzeRequest, SqlCompileControl,
    SqlCompileError, SqlCompileIntent, SqlCompiler, SqlFunctionCatalog, SqlPlannerTableSnapshot,
    SqlPlanningEnvironment, SqlSessionContext, SqlStatementInput,
    completion_catalog::CatalogCompletionState,
};

/// This source describes exact facts to observe. It is not a completed
/// physical plan and cannot encode a package or grant execution capacity.
pub struct SqlLogicalExplainCatalog {
    catalog: CatalogCompletionState,
    session: SqlSessionContext,
    control: SqlCompileControl,
    root_session_admitted: bool,
    allow_fresh_mv_storage: bool,
    prepared_parameters: Option<std::sync::Arc<super::SqlPreparedParameters>>,
}

impl SqlLogicalExplainCatalog {
    pub fn try_new(
        query: novarocks_sql_parser::ast::Query,
        session: SqlSessionContext,
        control: SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_for_input(
            SqlStatementInput::parsed_query(Box::new(query)),
            session,
            control,
        )
    }

    pub fn try_new_for_input(
        input: SqlStatementInput,
        session: SqlSessionContext,
        control: SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_for_input_with_qualifications(
            input,
            session,
            control,
            super::CatalogQualifications::default(),
        )
    }

    pub fn try_new_for_input_with_qualifications(
        input: SqlStatementInput,
        session: SqlSessionContext,
        control: SqlCompileControl,
        qualifications: super::CatalogQualifications,
    ) -> Result<Self, SqlCompileError> {
        control.check()?;
        control.observe_final_plan(super::SqlFinalPlanEvent::AnalysisStarted);
        let prepared_parameters = input.prepared_parameters;
        let (query, root_session_admitted) = match input.kind {
            super::SqlStatementInputKind::ParsedQuery(query) => (*query, false),
            super::SqlStatementInputKind::AdmittedSessionQuery(query) => (*query, true),
            _ => {
                return Err(SqlCompileError::InvalidRequest(
                    "logical EXPLAIN requires a parsed query".into(),
                ));
            }
        };
        let effective;
        let semantics = if root_session_admitted {
            &session.sql_semantics
        } else {
            effective = crate::sql_mode::query_sql_semantics(&session.sql_semantics, &query)?;
            &effective
        };
        let allow_fresh_mv_storage = semantics.has_default_computation_semantics();
        let mut catalog = CatalogCompletionState::try_new_with_qualifications(
            query,
            &[],
            &[],
            session.current_catalog.as_deref(),
            &session.current_database,
            crate::catalog::TableLookupMode::ExplainStats,
            0,
            qualifications,
        )?
        .with_completion_limits(super::DEFAULT_COMPLETION_LIMITS)?;
        catalog.bind_period_context(semantics, prepared_parameters.as_ref());
        catalog.hide_inaccessible_columns = semantics.hide_inaccessible_columns();
        if allow_fresh_mv_storage {
            catalog.allow_fresh_mv_storage();
        }
        Ok(Self {
            catalog,
            session,
            control,
            root_session_admitted,
            allow_fresh_mv_storage,
            prepared_parameters,
        })
    }

    pub fn continue_catalog(
        mut self,
        facts: Box<[CatalogRelationFact]>,
    ) -> Result<Self, SqlCompileError> {
        self.catalog.accept_facts(facts, &self.control)?;
        if self.allow_fresh_mv_storage {
            self.catalog.allow_fresh_mv_storage();
        }
        Ok(self)
    }

    pub fn needs(&self) -> &[CatalogRelationNeed] {
        self.catalog.needs()
    }

    pub fn has_table_changes(&self) -> bool {
        self.catalog.has_table_changes()
    }

    pub fn prepare_table_changes(
        &self,
        functions: std::sync::Arc<dyn SqlFunctionCatalog>,
        sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
    ) -> Result<Box<[super::TableChangesNeed]>, SqlCompileError> {
        let semantics = if self.root_session_admitted {
            self.session.sql_semantics.clone()
        } else {
            crate::sql_mode::query_sql_semantics(&self.session.sql_semantics, self.catalog.query())?
        };
        self.catalog.prepare_table_changes(
            functions,
            sealed_functions,
            &semantics,
            policy,
            self.prepared_parameters.as_deref(),
            &self.control,
        )
    }

    pub fn continue_table_changes(
        &mut self,
        needs: &[super::TableChangesNeed],
        facts: Box<[super::TableChangesFact]>,
    ) -> Result<(), SqlCompileError> {
        self.control.check()?;
        super::table_changes::validate_descriptions(needs, &facts)?;
        self.catalog.install_table_changes(facts)
    }

    pub fn finish(
        self,
        facts: &[CatalogRelationFact],
        functions: &dyn SqlFunctionCatalog,
        sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
        environment: SqlPlanningEnvironment,
        level: ExplainLevel,
    ) -> Result<Vec<String>, SqlCompileError> {
        self.bind_with_table_arguments(
            facts,
            functions,
            sealed_functions,
            policy,
            environment,
            |_| {
                Err(SqlCompileError::InvalidRequest(
                    "Logical EXPLAIN requires the original table argument evaluator".into(),
                ))
            },
        )
        .and_then(|bound| bound.explain(level))
    }

    pub fn bind_with_table_arguments(
        self,
        facts: &[CatalogRelationFact],
        functions: &dyn SqlFunctionCatalog,
        sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
        environment: SqlPlanningEnvironment,
        evaluate: impl FnOnce(
            Box<[super::RelationArgumentNeed]>,
        ) -> Result<Box<[super::RelationArgumentFact]>, SqlCompileError>,
    ) -> Result<super::SqlBoundQuery, SqlCompileError> {
        use super::relation_arguments::RelationArgumentPass;
        self.control.check()?;
        let facts = self.catalog.fact_catalog(facts)?;
        let snapshot = SqlPlannerTableSnapshot::new(&facts);
        let functions = functions.snapshot_with_execution(std::sync::Arc::clone(&sealed_functions));
        let make_request = |pass: &RelationArgumentPass| {
            let query = Box::new(self.catalog.query().clone());
            let mut input = if self.root_session_admitted {
                SqlStatementInput::query_with_admitted_session(query)
            } else {
                SqlStatementInput::parsed_query(query)
            };
            input.prepared_parameters = self.prepared_parameters.clone();
            let mut request = SqlAnalyzeRequest::new(
                input,
                SqlCompileIntent::LogicalOnly,
                self.session.clone(),
                environment,
                &snapshot,
                functions.as_ref(),
                std::sync::Arc::clone(&sealed_functions),
                None,
                policy,
                self.control.clone(),
            );
            request.relation_arguments = Some(pass);
            let analyzed = SqlCompiler::bind_query(request);
            if !matches!(analyzed, Ok(None)) {
                self.control
                    .observe_final_plan(super::SqlFinalPlanEvent::AnalysisFinished);
            }
            analyzed
        };
        let pass = RelationArgumentPass::request(
            std::sync::Arc::clone(&sealed_functions),
            self.catalog.next_need_ordinal(),
        );
        let analyzed = make_request(&pass)?;
        let (occurrences, _) = pass.into_requests();
        let analyzed = if occurrences.is_empty() {
            analyzed.ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Logical EXPLAIN did not publish an analysis".into(),
                )
            })?
        } else {
            let needs = RelationArgumentPass::needs(&occurrences);
            let facts = evaluate(needs.clone())?;
            if facts.len() != needs.len()
                || !facts
                    .iter()
                    .zip(&needs)
                    .all(|(fact, need)| fact.matches(need))
            {
                return Err(SqlCompileError::InvalidRequest(
                    "Logical EXPLAIN table argument facts differ from their prepared expressions"
                        .into(),
                ));
            }
            let pass = RelationArgumentPass::resume(occurrences, facts, &self.control)?;
            let analyzed = make_request(&pass)?.ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Logical EXPLAIN still needs table arguments".into(),
                )
            })?;
            pass.check_consumed()?;
            analyzed
        };
        Ok(analyzed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(sql: &str) -> novarocks_sql_parser::ast::Query {
        let query = &mut novarocks_sql_parser::parser::parse_query(sql).unwrap();
        query.clone()
    }
    fn session() -> SqlSessionContext {
        SqlSessionContext {
            sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
            current_catalog: Some("ice".to_string()),
            current_database: "db".to_string(),
            optimizer_settings: super::super::SessionOptimizerSettings::default(),
        }
    }

    #[test]
    fn logical_catalog_terminal_keeps_the_original_logical_analysis_result() {
        let installation = installation![Identity];

        let functions = installation.metadata() as &dyn crate::compiler::SqlFunctionCatalog;
        let control = SqlCompileControl::unbounded();
        let source =
            SqlLogicalExplainCatalog::try_new(query("SELECT 1 AS a"), session(), control.clone())
                .unwrap();
        assert!(source.needs().is_empty());
        let actual = source
            .finish(
                &[],
                functions,
                installation.clone(),
                crate::constant::test_constant_policy(),
                SqlPlanningEnvironment::Distributed,
                ExplainLevel::Normal,
            )
            .unwrap();
        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let original = SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(Box::new(query("SELECT 1 AS a"))),
            SqlCompileIntent::LogicalOnly,
            session(),
            SqlPlanningEnvironment::Distributed,
            &snapshot,
            functions,
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control.clone(),
        );
        let expected = SqlCompiler::analyze(original)
            .unwrap()
            .into_complete()
            .unwrap()
            .into_explain_lines(ExplainLevel::Normal, true, &control)
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn logical_explain_carries_admitted_session_through_catalog_and_final_analysis() {
        let installation = installation![Text];

        let sql = "WITH SESSION sql_mode = concat('3', '2') SELECT 1 AS a";
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let mut effective = session();
        effective.sql_semantics = effective
            .sql_semantics
            .with_sql_mode(crate::sql_mode::SqlMode::from_assignment("32"));
        let logical = SqlLogicalExplainCatalog::try_new_for_input(
            SqlStatementInput::query_with_admitted_session(Box::new(query)),
            effective,
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert!(logical.needs().is_empty());
        let lines = logical
            .finish(
                &[],
                installation.metadata(),
                installation.clone(),
                crate::constant::test_constant_policy(),
                SqlPlanningEnvironment::Distributed,
                ExplainLevel::Normal,
            )
            .unwrap();
        assert!(!lines.is_empty());
    }

    #[test]
    fn logical_catalog_terminal_requires_the_exact_declared_observation() {
        let installation = installation![Identity];

        let functions = installation.metadata() as &dyn crate::compiler::SqlFunctionCatalog;
        let source = SqlLogicalExplainCatalog::try_new(
            query("SELECT * FROM orders"),
            session(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(source.needs().len(), 1);
        assert!(
            source
                .finish(
                    &[],
                    functions,
                    installation.clone(),
                    crate::constant::test_constant_policy(),
                    SqlPlanningEnvironment::Distributed,
                    ExplainLevel::Normal
                )
                .is_err()
        );
    }
}
