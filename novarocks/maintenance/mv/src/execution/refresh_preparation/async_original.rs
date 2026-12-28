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

//! Stable, closed original readers for refresh preparation and catalog capture.

use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};

use super::io_gate::MvRefreshPreparationIo;
use crate::bindings::QueryTableBindingStore;
use crate::domain::application::MvApplicationError;
use crate::domain::iceberg_refresh::IcebergMvCorePorts;
use novarocks_catalog::query_catalog::CatalogServiceSource;
use novarocks_catalog::query_materializer::OriginalCatalogLookup;
use novarocks_catalog::query_materializer::QueryLocalTableOverlay;
use novarocks_catalog::query_materializer::build_catalog_service_connector_with_bindings_and_query_local_overlays;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_sql::compiler::{
    SqlCapturedCatalog, SqlCapturedCatalogPreparation, SqlCompileControl, quoted_metadata_catalogs,
};
use novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifact;

/// The opaque SQL artifact comes back unchanged with its captured catalog.
/// Its private query AST remains owned by the original SQL author.
pub(crate) enum MvCatalogCaptureQuery {
    Query(Box<novarocks_sql_parser::ast::Query>),
    FirstSql(Box<SqlMvFirstRefreshArtifact>),
}
pub(crate) struct MvCatalogCaptureInput {
    pub(crate) query: MvCatalogCaptureQuery,
    pub(crate) ports: IcebergMvCorePorts,
    pub(crate) current_catalog: Option<String>,
    pub(crate) current_database: String,
    pub(crate) context: ConnectorRequestContext,
    pub(crate) control: SqlCompileControl,
    pub(crate) bindings: Arc<QueryTableBindingStore>,
    pub(crate) overlays: Vec<QueryLocalTableOverlay>,
}
pub(crate) struct MvCatalogCaptureOutput {
    pub(crate) query: MvCatalogCaptureQuery,
    pub(crate) catalog: SqlCapturedCatalog,
    pub(crate) declaration: Option<SqlCapturedCatalog>,
    pub(crate) bindings: Arc<QueryTableBindingStore>,
}
pub(crate) enum MvRefreshPreparationOutput {
    Create(super::super::create_preparation::PreparedNamedCreate),
    Explain(Vec<String>),
    Refresh(Box<super::pure_reader::MvRefreshPrepared>),
    AggregateResult(Box<super::super::refresh_handoff::PreparedMvRefreshWork>),
    WriteAnalysis(Box<super::super::activation_preparation::MvWriteAnalysisPrepared>),
}

type Reader = Pin<
    Box<
        dyn Future<Output = Result<MvRefreshPreparationOutput, MvApplicationError>>
            + Send
            + 'static,
    >,
>;
struct Body {
    reader: Option<Reader>,
    result: Option<Result<MvRefreshPreparationOutput, MvApplicationError>>,
    received: bool,
}
/// The CPU packet and the original Action borrow this same Source. Neither a
/// waiter nor a CPU marker owns the unique reader, input graph or output.
pub(crate) struct MvRefreshPreparationOriginal {
    body: Mutex<Option<Body>>,
    poisoned: AtomicBool,
    io: Arc<MvRefreshPreparationIo>,
}
struct Loan<'a> {
    source: &'a MvRefreshPreparationOriginal,
    body: Option<Body>,
}
impl Drop for Loan<'_> {
    fn drop(&mut self) {
        let body = self.body.take().expect("MV reader loan owns its body");
        let mut slot = self.source.body.lock().unwrap_or_else(|e| e.into_inner());
        assert!(slot.is_none(), "MV reader loan was restored twice");
        *slot = Some(body);
    }
}
impl MvRefreshPreparationOriginal {
    #[cfg(test)]
    pub(crate) fn original_io_for_test(&self) -> &Arc<MvRefreshPreparationIo> {
        &self.io
    }

    pub(crate) fn is_for_io(&self, io: &Arc<MvRefreshPreparationIo>) -> bool {
        Arc::ptr_eq(&self.io, io)
    }
    pub(crate) fn for_refresh(
        input: Arc<super::pure_reader::MvRefreshPreparationInput>,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::pure_reader::prepare_refresh(input, &reader_io)
                        .await
                        .map(Box::new)
                        .map(MvRefreshPreparationOutput::Refresh)
                })),
                result: None,
                received: false,
            })),
            poisoned: AtomicBool::new(false),
            io,
        })
    }
    pub(crate) fn for_create(
        input: super::super::create_preparation::MvCreatePreparationInput,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::super::create_preparation::prepare_create(input, &reader_io)
                        .await
                        .map(MvRefreshPreparationOutput::Create)
                })),
                result: None,
                received: false,
            })),
            poisoned: AtomicBool::new(false),
            io,
        })
    }
    pub(crate) fn for_aggregate_result(
        prepared: Arc<super::super::aggregate_state_write::PreparedPrivateAggregateRefresh>,
        source: IcebergMvCorePorts,
        attempt: crate::product::MvRefreshAttemptIdentity,
        committed_state: Option<i64>,
        context: ConnectorRequestContext,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::pure_reader::prepare_aggregate_result(
                        &reader_io,
                        &source,
                        &prepared,
                        &attempt,
                        committed_state,
                        &context,
                    )
                    .await
                    .map(|work| MvRefreshPreparationOutput::AggregateResult(Box::new(work)))
                    .map_err(|error| error.0)
                })),
                result: None,
                received: false,
            })),
            poisoned: AtomicBool::new(false),
            io,
        })
    }
    pub(crate) fn for_explain(
        input: super::super::refresh_explain::MvExplainPreparationInput,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::super::refresh_explain::explain_original(input, &reader_io)
                        .await
                        .map(MvRefreshPreparationOutput::Explain)
                })),
                result: None,
                received: false,
            })),
            poisoned: AtomicBool::new(false),
            io,
        })
    }
    pub(crate) fn for_write_analysis(
        input: super::super::activation_preparation::MvWriteAnalysisPreparationInput,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::super::activation_preparation::prepare_analysis(input, &reader_io)
                        .await
                        .map(Box::new)
                        .map(MvRefreshPreparationOutput::WriteAnalysis)
                })),
                result: None,
                received: false,
            })),
            poisoned: AtomicBool::new(false),
            io,
        })
    }
    fn loan(&self) -> Loan<'_> {
        let body = self
            .body
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("MV reader has one original driver");
        Loan {
            source: self,
            body: Some(body),
        }
    }

    /// The closed InternalResultCpu turn is the only caller. Every suspension
    /// below is on the named I/O gate, never on an external Connector future.
    pub(crate) fn run_once(&self) {
        assert!(
            !self.poisoned.swap(true, Ordering::AcqRel),
            "MV reader is poisoned"
        );
        let mut loan = self.loan();
        let body = loan.body.as_mut().unwrap();
        if body.result.is_some() || body.received {
            self.poisoned.store(false, Ordering::Release);
            return;
        }
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        match body
            .reader
            .as_mut()
            .expect("MV reader is retained")
            .as_mut()
            .poll(&mut cx)
        {
            Poll::Pending => assert!(
                self.io.has_request(),
                "MV reader suspended outside its named I/O gate"
            ),
            Poll::Ready(result) => {
                body.result = Some(result);
                // The result is stable before any child Future can drop.
                let retired = body.reader.take();
                drop(retired);
            }
        }
        self.poisoned.store(false, Ordering::Release);
    }
    pub(crate) fn is_ready(&self) -> bool {
        let loan = self.loan();
        let body = loan.body.as_ref().unwrap();
        body.result.is_some() || body.received
    }
    pub(crate) fn poll_io(&self, cx: &mut Context<'_>) -> Poll<()> {
        assert!(
            !self.poisoned.load(Ordering::Acquire),
            "MV reader is poisoned"
        );
        self.io.poll_io(cx)
    }
    /// Observation of the original foreign-poll boundary only. The caller
    /// retains the actual CPU marker/cause; this does not fabricate an exit.
    pub(crate) fn foreign_exit_unproven(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    pub(crate) fn local_health_failure(
        &self,
    ) -> Option<novarocks_query::api::StatementBackendHealthFailure> {
        self.io.local_health_failure()
    }
    pub(crate) fn poll_closed(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), novarocks_query::api::StatementBackendHealthFailure>> {
        if self.poisoned.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        match self.io.poll_closed(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {}
        }
        let mut loan = self.loan();
        let retired = loan.body.as_mut().unwrap().reader.take();
        self.poisoned.store(true, Ordering::Release);
        drop(retired);
        self.poisoned.store(false, Ordering::Release);
        Poll::Ready(Ok(()))
    }
    pub(crate) fn take_result_in(
        &self,
        destination: &mut Option<Result<MvRefreshPreparationOutput, MvApplicationError>>,
    ) -> bool {
        assert!(
            destination.is_none(),
            "MV preparation result receiver is occupied"
        );
        let mut loan = self.loan();
        let body = loan.body.as_mut().unwrap();
        let Some(result) = body.result.take() else {
            return false;
        };
        *destination = Some(result);
        body.received = true;
        true
    }
}

pub(crate) async fn capture_catalog(
    input: MvCatalogCaptureInput,
    io: &MvRefreshPreparationIo,
) -> Result<MvCatalogCaptureOutput, MvApplicationError> {
    capture_catalog_with_source_history(input, io, CapturePurpose::Generated).await
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum CapturePurpose {
    Create,
    Refresh,
    /// Generated queries inherit the decisions from definition analysis.
    Generated,
}

pub(crate) async fn capture_catalog_with_source_history(
    mut input: MvCatalogCaptureInput,
    io: &MvRefreshPreparationIo,
    purpose: CapturePurpose,
) -> Result<MvCatalogCaptureOutput, MvApplicationError> {
    if let Some(views) = io.captured_sources().views() {
        input.bindings.retain_statement_views(views).await;
    }
    if matches!(&input.query, MvCatalogCaptureQuery::FirstSql(source) if source.uses_captured_sources())
    {
        // Generated reads of expanded views may use only their original table
        // overlays and the view versions retained during definition analysis.
        input.bindings.seal_catalog_observations().await;
    }
    let current_catalog = input.current_catalog.as_deref();
    let current_database = &input.current_database;
    let candidates = match &input.query {
        MvCatalogCaptureQuery::Query(query) => {
            quoted_metadata_catalogs(query, current_catalog, current_database, &input.control)
        }
        MvCatalogCaptureQuery::FirstSql(source) => {
            source.quoted_metadata_catalogs(current_catalog, current_database, &input.control)
        }
    }
    .map_err(MvApplicationError::from_compile)?;
    let qualifications = input
        .bindings
        .observe_catalog_qualifications(&candidates, input.ports.catalog_application())
        .map_err(MvApplicationError::from_compile)?;
    let mut preparation = match &input.query {
        MvCatalogCaptureQuery::Query(query) => {
            SqlCapturedCatalogPreparation::try_new_with_qualifications(
                query.as_ref().clone(),
                current_catalog,
                current_database,
                input.control.clone(),
                qualifications,
            )
        }
        MvCatalogCaptureQuery::FirstSql(source) => source.catalog_preparation(
            current_catalog,
            current_database,
            input.control.clone(),
            qualifications,
        ),
    }
    .map_err(MvApplicationError::from_compile)?;
    let access = input.ports.connector_control_host().access_control();
    let caller = (purpose != CapturePurpose::Generated)
        .then(|| novarocks_catalog::completion_facts::caller_access(&input.context, access.clone()))
        .transpose()
        .map_err(super::definition_access::access_failure)?;
    if let Some(caller) = &caller {
        preparation = preparation.with_policy_subject(
            novarocks_sql::compiler::CheckSubject::Explicit(caller.subject.clone()),
        );
    }
    let local_views = input
        .bindings
        .capture_local_views(|| input.ports.view_service().catalog_snapshot())
        .map_err(MvApplicationError::from_compile)?;
    let materializer = build_catalog_service_connector_with_bindings_and_query_local_overlays(
        input.current_catalog.as_deref(),
        input.ports.catalog_service().as_ref(),
        input.ports.connector_control(),
        input.context.clone(),
        Arc::clone(&input.bindings),
        std::mem::take(&mut input.overlays),
        input.ports.catalog_application(),
    )
    .with_local_views(local_views)
    .with_system_relations(input.ports.system_relations().clone());
    let storage = input.ports.storage_observation_port();
    let mut system_source = false;
    while !preparation.needs().is_empty() {
        if preparation.needs()[0].policy_request().is_some() {
            let facts = io
                .read_policies(preparation.needs(), &input)
                .await
                .map_err(super::definition_access::access_failure)?;
            preparation = preparation
                .continue_catalog(facts.into_boxed_slice())
                .map_err(MvApplicationError::from_compile)?;
            continue;
        }
        let mut facts = Vec::with_capacity(preparation.needs().len());
        for need in preparation.needs() {
            let fact = if matches!(
                need.target(),
                novarocks_sql::compiler::CatalogLookupTarget::Table { .. }
                    | novarocks_sql::compiler::CatalogLookupTarget::SystemTable
            ) {
                super::catalog_reader::resolve_original_relation_fact(
                    &materializer,
                    Some(storage.as_ref()),
                    need,
                    input.ports.connector_control(),
                    input.context.clone(),
                    io,
                    purpose == CapturePurpose::Refresh
                        || preparation.needs().iter().any(|candidate| {
                            candidate.version().is_some() && candidate.relation() == need.relation()
                        }),
                )
                .await?
            } else {
                match materializer
                    .begin_original_metadata_lookup(need, input.ports.connector_control())
                    .map_err(super::catalog_reader::catalog_error)?
                {
                    OriginalCatalogLookup::Fact(fact) => fact,
                    OriginalCatalogLookup::Metadata(lookup) => {
                        let observed = io
                            .metadata(
                                &lookup.planning_pin,
                                input.context.clone(),
                                &lookup.namespace,
                                &lookup.physical_table,
                                lookup.resolution,
                            )
                            .await;
                        materializer
                            .finish_original_metadata_lookup(lookup, observed)
                            .map_err(super::catalog_reader::catalog_error)?
                    }
                }
            };
            system_source |= matches!(
                fact.outcome(),
                novarocks_sql::compiler::CatalogRelationOutcome::SystemTable(Ok(_))
            );
            facts.push(fact);
        }
        // Most definitions read no DEFINER view and need no owner lookup.
        if facts.iter().any(|fact| {
            matches!(
                fact.outcome(),
                novarocks_sql::compiler::CatalogRelationOutcome::View(_)
            )
        }) {
            facts = io
                .complete_view_owners(
                    facts,
                    input.ports.connector_control_host().user_groups(),
                    input.context.stop().clone(),
                )
                .await
                .map_err(super::definition_access::access_failure)?;
        }
        if let Some(caller) = &caller {
            use novarocks_sql::compiler::CatalogRelationOutcome;
            for fact in &mut facts {
                if matches!(
                    fact.outcome(),
                    CatalogRelationOutcome::View(_)
                        | CatalogRelationOutcome::Resolved(_)
                        | CatalogRelationOutcome::SystemTable(Ok(_))
                ) && access
                    .may_supply_policies(&fact.relation().catalog)
                    .map_err(|error| {
                        MvApplicationError::from_compile(
                            novarocks_sql::compiler::SqlCompileError::access(
                                error,
                                novarocks_sql_parser::SYNTHETIC,
                            ),
                        )
                    })?
                {
                    fact.request_read_policies(caller.subject.clone());
                    break;
                }
            }
        }
        preparation = preparation
            .continue_catalog(facts.into_boxed_slice())
            .map_err(MvApplicationError::from_compile)?;
    }
    if preparation.has_table_changes() {
        io.complete_table_changes(&mut preparation, &input).await?;
    }
    let mut catalog = preparation
        .capture(&[])
        .map_err(MvApplicationError::from_compile)?;
    catalog.set_policy_time(io.statement_time);
    let declaration = if catalog.policy_applied() {
        Some(
            preparation
                .capture_definition()
                .map_err(MvApplicationError::from_compile)?,
        )
    } else {
        None
    };
    // Only a real system snapshot may need its first binding for another
    // catalog. The definition keeps all already resolved relations pinned.
    if !system_source || purpose != CapturePurpose::Refresh {
        input.bindings.seal_catalog_observations().await;
    }
    Ok(MvCatalogCaptureOutput {
        declaration,
        query: input.query,
        catalog,
        bindings: input.bindings,
    })
}
