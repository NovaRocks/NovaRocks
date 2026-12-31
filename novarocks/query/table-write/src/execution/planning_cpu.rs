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

//! Synchronous pieces of one admitted write. Only the caller observes catalogs,
//! checks access, waits for workers, or changes the planning clock.

use std::sync::Arc;

use novarocks_failure_types::SharedFailureCause;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_query::cancellation::QueryCancellationView;
use novarocks_query::cpu::{DispatchExecutor, ExecutorRunError};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use novarocks_sql::compiler::{
    CatalogQualifications, SqlBoundQuery, SqlCompileControl, SqlCompileError, SqlCompileIntent,
    SqlDmlCatalogPreparation, SqlPreparedParameters, SqlQueryRootUse, SqlSessionContext,
    SqlStatementInput, SqlWriteAssignments,
};
use novarocks_sql_parser::ast::Query;

use crate::compiler::PreparedDmlWriteAssembly;
use crate::dml::error::DmlExecutionError;
use crate::kernel::DmlExecutionKernel;
use crate::planning::WriteBindings;
use crate::planning::WriteSource;

/// What one write statement states about the compilation of its source query.
pub struct WriteSourceCompilation {
    pub session: SqlSessionContext,
    pub intent: SqlCompileIntent,
    /// INSERT and CTAS write the root rows. Row-level statements read a root
    /// that they build themselves.
    pub root_use: SqlQueryRootUse,
}

impl WriteSourceCompilation {
    fn prepare(
        self,
        query: Query,
        parameters: Option<Arc<SqlPreparedParameters>>,
        assignments: Option<Arc<SqlWriteAssignments>>,
        qualifications: CatalogQualifications,
        control: SqlCompileControl,
    ) -> Result<SqlDmlCatalogPreparation, SqlCompileError> {
        let mut statement = SqlStatementInput::parsed_query(Box::new(query));
        if let Some(parameters) = parameters {
            statement = statement.with_prepared_parameters(parameters);
        }
        let preparation = SqlDmlCatalogPreparation::try_new_for_intent_with_qualifications(
            statement,
            self.session,
            control,
            self.intent,
            qualifications,
        )?
        .with_root_use(self.root_use);
        match assignments {
            Some(assignments) => preparation.with_write_assignments(assignments),
            None => Ok(preparation),
        }
    }
}

pub struct WritePlanningCpu {
    dispatcher: DispatchExecutor,
    cancellation: QueryCancellationView,
    control: SqlCompileControl,
}

impl WritePlanningCpu {
    pub fn new(
        state: &DmlExecutionKernel,
        execution: &QueryExecutionContext,
    ) -> Result<Self, String> {
        Ok(Self {
            dispatcher: state.dispatch_executor()?.clone(),
            cancellation: execution.cancellation().clone(),
            control: sql_compile_control_from_execution(execution),
        })
    }

    /// No read access or publication obligation may be returned by this path.
    pub async fn run<T, E>(
        &self,
        _stage: &'static str,
        work: impl FnOnce(SqlCompileControl) -> Result<T, E> + Send + 'static,
    ) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<SqlCompileError> + Send + 'static,
    {
        let cancel = self.cancellation.clone();
        let control = self.control.clone();
        control
            .checkpoint(CompilePhase::Validate, 0)
            .map_err(SqlCompileError::from)?;
        let result = self
            .dispatcher
            .submitter()
            .run_cancellable_job(self.cancellation.clone(), move || {
                let _cpu = cancel.charge_planning_cpu();
                #[cfg(any(test, feature = "test-support"))]
                let _published = tests::enter(&cancel, "published");
                control
                    .checkpoint(CompilePhase::Validate, 0)
                    .map_err(SqlCompileError::from)?;
                #[cfg(any(test, feature = "test-support"))]
                let _guard = tests::enter(&cancel, _stage);
                work(control)
            })
            .await
            .map_err(|error| match error {
                ExecutorRunError::Cancelled(_) => SqlCompileError::Cancelled,
                ExecutorRunError::Submission(error) => {
                    SqlCompileError::CompilationSource(SharedFailureCause::new(error))
                }
                ExecutorRunError::Job(error) => {
                    SqlCompileError::CompilationSource(SharedFailureCause::new(error))
                }
            })??;
        self.control
            .checkpoint(CompilePhase::Validate, 0)
            .map_err(SqlCompileError::from)?;
        Ok(result)
    }

    /// The producer supplies its original statement and any write-specific
    /// assignment material. Only the explicit catalog demands cross back.
    pub async fn bind<T: Send + 'static>(
        &self,
        state: &DmlExecutionKernel,
        execution: &QueryExecutionContext,
        bindings: &WriteBindings,
        source: &WriteSource,
        compilation: WriteSourceCompilation,
        seal_catalog: bool,
        input: impl FnOnce(&SqlCompileControl) -> Result<(Query, T), SqlCompileError> + Send + 'static,
        assignments: impl FnOnce(
            &T,
            &SqlCompileControl,
        ) -> Result<Option<Arc<SqlWriteAssignments>>, SqlCompileError>
        + Send
        + 'static,
    ) -> Result<(SqlBoundQuery, T), SqlCompileError> {
        let (query, extra, candidates, compilation) = self
            .run("query", move |control| {
                let (query, extra) = input(&control)?;
                let candidates = novarocks_sql::compiler::quoted_metadata_catalogs(
                    &query,
                    compilation.session.current_catalog.as_deref(),
                    &compilation.session.current_database,
                    &control,
                )?;
                Ok::<_, SqlCompileError>((query, extra, candidates, compilation))
            })
            .await?;
        let qualifications = bindings.observe_catalog_qualifications(
            &candidates,
            state.catalog_application().map(Arc::as_ref),
        )?;
        let parameters = execution.prepared_parameters().cloned();
        let (mut preparation, extra) = self
            .run("catalog", move |control| {
                let assignments = assignments(&extra, &control)?;
                let preparation =
                    compilation.prepare(query, parameters, assignments, qualifications, control)?;
                Ok::<_, SqlCompileError>((preparation, extra))
            })
            .await?;
        while !preparation.needs().is_empty() {
            let facts = source
                .resolve_catalog_relations(preparation.needs())
                .await?;
            preparation = self
                .run("continue_catalog", move |_| {
                    preparation.continue_catalog(facts.into_boxed_slice())
                })
                .await?;
        }
        // Function descriptions can still observe source tables after named
        // relations have been resolved. Seal before planning the bound query.
        let bound = source.bind_dml_source(self, preparation, state).await?;
        if seal_catalog {
            bindings.seal_catalog_observations().await;
        }
        Ok((bound, extra))
    }

    /// Describe the statement by its bound source. Engine-composed target
    /// scans are not part of it.
    pub fn publish_references(&self, bound: &SqlBoundQuery) {
        self.cancellation
            .publish_references(bound.references().clone());
    }

    /// Unlike speculative work, final encoding consumes the original access
    /// set. The completion owner keeps the job until its actual exit.
    pub async fn encode(
        &self,
        source: &WriteSource,
        work: impl FnOnce(SqlCompileControl) -> Result<PreparedDmlWriteAssembly, DmlExecutionError>
        + Send
        + 'static,
    ) -> Result<PreparedDmlWriteAssembly, DmlExecutionError> {
        let cancel = self.cancellation.clone();
        let control = self.control.clone();
        control
            .checkpoint(CompilePhase::Validate, 0)
            .map_err(SqlCompileError::from)?;
        let encoded = source
            .encode_write(
                self.dispatcher.clone(),
                Box::new(move || {
                    let _cpu = cancel.charge_planning_cpu();
                    control
                        .checkpoint(CompilePhase::Validate, 0)
                        .map_err(SqlCompileError::from)?;
                    #[cfg(any(test, feature = "test-support"))]
                    let _guard = tests::enter(&cancel, "encode");
                    work(control)
                }),
            )
            .await?;
        self.control
            .checkpoint(CompilePhase::Validate, 0)
            .map_err(SqlCompileError::from)?;
        Ok(encoded)
    }
}
#[cfg(any(test, feature = "test-support"))]
pub mod tests;

use novarocks_query::preparation::planning::sql_compile_control_from_execution;
