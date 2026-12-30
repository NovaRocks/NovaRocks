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

//! Pure catalog observation and analysis for a prepared DML write source.

use super::{
    CatalogRelationFact, CatalogRelationNeed, ConstantValidation, RootDistributionRequirement,
    SqlAnalyzeRequest, SqlAnalyzedQuery, SqlCompileControl, SqlCompileError, SqlCompileIntent,
    SqlCompiler, SqlFunctionCatalog, SqlPlannerTableSnapshot, SqlPlanningEnvironment,
    SqlQueryRootUse, SqlSessionContext, SqlStatementInput, SqlStatementInputKind,
    completion_catalog::CatalogCompletionState,
    relation_arguments::{
        RelationArgumentFact, RelationArgumentNeed, RelationArgumentOccurrence,
        RelationArgumentPass,
    },
};
use std::sync::Arc;

/// Owns the original prepared syntax while the application observes the exact
/// catalog facts. No application catalog or connector callback crosses this boundary.
pub struct SqlDmlCatalogPreparation {
    statement: SqlStatementInput,
    catalog: CatalogCompletionState,
    session: SqlSessionContext,
    control: SqlCompileControl,
    intent: SqlCompileIntent,
    root_use: SqlQueryRootUse,
    write_assignments: Option<std::sync::Arc<super::SqlWriteAssignments>>,
}

/// The original DML analysis may need statement-scoped table arguments.
pub enum SqlDmlAnalysisProgress {
    Ready(Box<super::SqlBoundQuery>),
    TableChanges(Box<SqlDmlTableChangesAnalysis>),
    RelationArgument(Box<SqlDmlRelationArgumentAnalysis>),
}

/// Direct and stored calls must be described before binding the write source.
pub struct SqlDmlTableChangesAnalysis {
    preparation: SqlDmlCatalogPreparation,
    needs: Box<[super::TableChangesNeed]>,
    functions: Arc<dyn SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    policy: ConstantValidation,
}

impl SqlDmlTableChangesAnalysis {
    pub fn needs(&self) -> &[super::TableChangesNeed] {
        &self.needs
    }

    pub fn resume(
        mut self,
        facts: Box<[super::TableChangesFact]>,
    ) -> Result<SqlDmlAnalysisProgress, SqlCompileError> {
        self.preparation.control.check()?;
        super::table_changes::validate_descriptions(&self.needs, &facts)?;
        self.preparation.catalog.install_table_changes(facts)?;
        self.preparation.begin_relation_arguments(
            self.functions,
            self.sealed_functions,
            self.policy,
        )
    }
}

/// Retains the same completed DML catalog, exact write declarations and
/// requested occurrences across the original statement's argument evaluation.
pub struct SqlDmlRelationArgumentAnalysis {
    preparation: SqlDmlCatalogPreparation,
    occurrences: Vec<RelationArgumentOccurrence>,
    functions: Arc<dyn SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    policy: ConstantValidation,
}

impl SqlDmlRelationArgumentAnalysis {
    pub fn needs(&self) -> Box<[RelationArgumentNeed]> {
        RelationArgumentPass::needs(&self.occurrences)
    }

    pub fn resume(
        self,
        facts: Box<[RelationArgumentFact]>,
    ) -> Result<super::SqlBoundQuery, SqlCompileError> {
        let pass =
            RelationArgumentPass::resume(self.occurrences, facts, &self.preparation.control)?;
        let analyzed = self
            .preparation
            .analyze_with_pass(
                &[],
                self.functions.as_ref(),
                self.sealed_functions,
                self.policy,
                Some(&pass),
            )?
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "DML source still needs its original relation arguments".into(),
                )
            })?;
        pass.check_consumed()?;
        Ok(analyzed)
    }
}

impl SqlDmlCatalogPreparation {
    pub fn try_new(
        statement: SqlStatementInput,
        session: SqlSessionContext,
        control: SqlCompileControl,
        root_distribution: RootDistributionRequirement,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_for_intent(
            statement,
            session,
            control,
            SqlCompileIntent::IcebergWrite { root_distribution },
        )
    }

    /// The same catalog prepass for the closed DML write computation families.
    pub fn try_new_for_intent(
        statement: SqlStatementInput,
        session: SqlSessionContext,
        control: SqlCompileControl,
        intent: SqlCompileIntent,
    ) -> Result<Self, SqlCompileError> {
        Self::try_new_for_intent_with_qualifications(
            statement,
            session,
            control,
            intent,
            super::CatalogQualifications::default(),
        )
    }

    pub fn try_new_for_intent_with_qualifications(
        statement: SqlStatementInput,
        session: SqlSessionContext,
        control: SqlCompileControl,
        intent: SqlCompileIntent,
        qualifications: super::CatalogQualifications,
    ) -> Result<Self, SqlCompileError> {
        if !matches!(
            &intent,
            SqlCompileIntent::IcebergWrite { .. } | SqlCompileIntent::ChangeStreamWrite
        ) {
            return Err(SqlCompileError::InvalidRequest(
                "DML catalog preparation requires its exact write contract".into(),
            ));
        }
        control.check()?;
        let query = match &statement.kind {
            SqlStatementInputKind::ParsedQuery(query)
            | SqlStatementInputKind::MaterializedValuesQuery { query, .. } => (**query).clone(),
            _ => {
                return Err(SqlCompileError::InvalidRequest(
                    "DML catalog preparation requires the original prepared query input".into(),
                ));
            }
        };
        let query = match &statement.prepared_parameters {
            Some(parameters) => parameters.complete_query(query)?,
            None => query,
        };
        let mut catalog = CatalogCompletionState::try_new_with_qualifications(
            query,
            &[],
            &[],
            session.current_catalog.as_deref(),
            &session.current_database,
            crate::catalog::TableLookupMode::SchemaOnly,
            0,
            qualifications,
        )?
        .with_completion_limits(super::DEFAULT_COMPLETION_LIMITS)?;
        catalog.bind_period_context(
            &session.sql_semantics,
            statement.prepared_parameters.as_ref(),
        );
        catalog.hide_inaccessible_columns = session.sql_semantics.hide_inaccessible_columns();
        // Validate the producer's structural sites against the actual query
        // retained by the original prepass before requesting external facts.
        if let SqlStatementInputKind::MaterializedValuesQuery { source, .. } = &statement.kind {
            source.loan(catalog.query(), &control)?;
        }
        control.check()?;
        Ok(Self {
            statement,
            catalog,
            session,
            control,
            intent,
            root_use: SqlQueryRootUse::default(),
            write_assignments: None,
        })
    }

    /// State that the statement writes the rows of this query. Every analysis
    /// round reads the same fact.
    pub fn with_root_use(mut self, root_use: SqlQueryRootUse) -> Self {
        self.root_use = root_use;
        self
    }

    pub fn with_write_assignments(
        mut self,
        assignments: std::sync::Arc<super::SqlWriteAssignments>,
    ) -> Result<Self, SqlCompileError> {
        self.control.check()?;
        if self.write_assignments.is_some() {
            return Err(SqlCompileError::InvalidRequest(
                "DML source already has write assignments".into(),
            ));
        }
        if let Some(target) = &assignments.insert_policy {
            self.catalog.add_insert_policy(target, &self.control)?;
        }
        self.write_assignments = Some(assignments);
        Ok(self)
    }

    pub fn continue_catalog(
        mut self,
        facts: Box<[CatalogRelationFact]>,
    ) -> Result<Self, SqlCompileError> {
        self.catalog.accept_facts(facts, &self.control)?;
        Ok(self)
    }

    pub fn needs(&self) -> &[CatalogRelationNeed] {
        self.catalog.needs()
    }

    pub fn analyze(
        self,
        facts: &[CatalogRelationFact],
        functions: &dyn SqlFunctionCatalog,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: ConstantValidation,
    ) -> Result<SqlAnalyzedQuery, SqlCompileError> {
        self.analyze_with_pass(facts, functions, sealed_functions, policy, None)?
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "DML source did not complete its relation arguments".into(),
                )
            })?
            .plan()
    }

    pub fn begin_analysis(
        self,
        functions: &dyn SqlFunctionCatalog,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: ConstantValidation,
    ) -> Result<SqlDmlAnalysisProgress, SqlCompileError> {
        let functions = functions.snapshot_with_execution(Arc::clone(&sealed_functions));
        if self.catalog.has_table_changes() {
            let semantics = crate::sql_mode::query_sql_semantics(
                &self.session.sql_semantics,
                self.catalog.query(),
            )?;
            let needs = self.catalog.prepare_table_changes(
                Arc::clone(&functions),
                Arc::clone(&sealed_functions),
                &semantics,
                policy,
                self.statement.prepared_parameters.as_deref(),
                &self.control,
            )?;
            if !needs.is_empty() {
                return Ok(SqlDmlAnalysisProgress::TableChanges(Box::new(
                    SqlDmlTableChangesAnalysis {
                        preparation: self,
                        needs,
                        functions,
                        sealed_functions,
                        policy,
                    },
                )));
            }
        }
        self.begin_relation_arguments(functions, sealed_functions, policy)
    }

    fn begin_relation_arguments(
        self,
        functions: Arc<dyn SqlFunctionCatalog>,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: ConstantValidation,
    ) -> Result<SqlDmlAnalysisProgress, SqlCompileError> {
        let pass = RelationArgumentPass::request(
            Arc::clone(&sealed_functions),
            self.catalog.next_need_ordinal(),
        );
        let analyzed = self.analyze_with_pass(
            &[],
            functions.as_ref(),
            Arc::clone(&sealed_functions),
            policy,
            Some(&pass),
        )?;
        let (occurrences, _) = pass.into_requests();
        match analyzed {
            Some(analyzed) if occurrences.is_empty() => {
                Ok(SqlDmlAnalysisProgress::Ready(Box::new(analyzed)))
            }
            None if !occurrences.is_empty() => Ok(SqlDmlAnalysisProgress::RelationArgument(
                Box::new(SqlDmlRelationArgumentAnalysis {
                    preparation: self,
                    occurrences,
                    functions,
                    sealed_functions,
                    policy,
                }),
            )),
            _ => Err(SqlCompileError::InvalidRequest(
                "DML source analysis returned inconsistent relation argument requests".into(),
            )),
        }
    }

    fn analyze_with_pass(
        &self,
        facts: &[CatalogRelationFact],
        functions: &dyn SqlFunctionCatalog,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: ConstantValidation,
        pass: Option<&RelationArgumentPass>,
    ) -> Result<Option<super::SqlBoundQuery>, SqlCompileError> {
        self.control.check()?;
        let catalog = self.catalog.fact_catalog(facts)?;
        let snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let query = Box::new(self.catalog.query().clone());
        let mut statement = match &self.statement.kind {
            SqlStatementInputKind::MaterializedValuesQuery { source, .. } => {
                // Keep the original pool and ordinal. The analysis borrow is
                // rebuilt from structural sites on this actual owned AST.
                source.loan(&query, &self.control)?;
                SqlStatementInput {
                    kind: SqlStatementInputKind::MaterializedValuesQuery {
                        query,
                        source: source.clone(),
                    },
                    prepared_parameters: None,
                }
            }
            SqlStatementInputKind::ParsedQuery(_) => SqlStatementInput::parsed_query(query),
            _ => {
                return Err(SqlCompileError::InvalidRequest(
                    "DML catalog preparation lost its original prepared query input".into(),
                ));
            }
        };
        statement.prepared_parameters = self.statement.prepared_parameters.clone();
        let mut request = SqlAnalyzeRequest::new(
            statement,
            self.intent.clone(),
            self.session.clone(),
            SqlPlanningEnvironment::Distributed,
            &snapshot,
            functions,
            sealed_functions,
            None,
            policy,
            self.control.clone(),
        )
        .with_root_use(self.root_use);
        request.relation_arguments = pass;
        let request = match &self.write_assignments {
            Some(assignments) => request.with_write_assignments(Arc::clone(assignments))?,
            None => request,
        };
        SqlCompiler::bind_query(request)
    }
}

#[cfg(test)]
mod tests;
