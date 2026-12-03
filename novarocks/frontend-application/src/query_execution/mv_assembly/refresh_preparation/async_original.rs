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
use crate::catalog_application::query_bindings::QueryTableBindingStore;
use crate::catalog_application::query_catalog::CatalogServiceSource;
use crate::catalog_application::query_materializer::{
    OriginalCatalogLookup, QueryLocalTableOverlay,
    build_catalog_service_provider_with_bindings_and_query_local_overlays,
};
use crate::mv::domain::application::MvApplicationError;
use crate::mv::domain::iceberg_refresh::IcebergMvCorePorts;
use novarocks_spi::connector::ConnectorRequestContext;
use novarocks_sql::compiler::{
    SqlCapturedCatalog, SqlCapturedCatalogPreparation, SqlCompileControl, quoted_metadata_catalogs,
};
use novarocks_sql::planning::mv::first_refresh::SqlMvFirstRefreshArtifact;

/// The opaque SQL artifact comes back unchanged with its captured catalog.
/// Its private query AST remains owned by the original SQL author.
pub(crate) enum MvCatalogCaptureQuery {
    Query(Box<novarocks_parser::ast::Query>),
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
    pub(crate) bindings: Arc<QueryTableBindingStore>,
}
pub(crate) enum MvRefreshPreparationOutput {
    Create(super::super::create_preparation::PreparedNamedCreate),
    Explain(Vec<String>),
    Refresh(Box<super::pure_reader::MvRefreshPrepared>),
    AggregateResult(Box<super::super::refresh_handoff::PreparedMvRefreshWork>),
    AggregatePrefixRechecked,
    ReplacementState(Box<super::super::aggregate_state_write::ReplacementStateBinding>),
    WriteAnalysis(Box<super::super::activation_preparation::MvWriteAnalysisPrepared>),
    AggregatePrefix(Box<super::super::aggregate_prefix::CapturedAggregatePrefix>),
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
        attempt: novarocks_mv_application::product::MvRefreshAttemptIdentity,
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
    pub(crate) fn for_aggregate_prefix_recheck(
        prepared: Arc<super::super::aggregate_state_write::PreparedPrivateAggregateRefresh>,
        basis: super::super::aggregate_prefix::AggregatePrefixBasis,
        context: ConnectorRequestContext,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    basis.recheck(&prepared, &reader_io, &context).await?;
                    Ok(MvRefreshPreparationOutput::AggregatePrefixRechecked)
                })),
                result: None,
                received: false,
            })),
            poisoned: AtomicBool::new(false),
            io,
        })
    }
    pub(crate) fn for_aggregate_state_replacement(
        prepared: Arc<super::super::aggregate_state_write::PreparedPrivateAggregateRefresh>,
        created: super::super::create_publication::CreatedAggregateState,
        source: IcebergMvCorePorts,
        context: ConnectorRequestContext,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::super::aggregate_state_write::observe_replacement_state(
                        &prepared, created, &source, &reader_io, &context,
                    )
                    .await
                    .map(Box::new)
                    .map(MvRefreshPreparationOutput::ReplacementState)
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
    pub(crate) fn for_aggregate_prefix(
        input: super::super::aggregate_prefix::AggregatePrefixPreparationInput,
        io: Arc<MvRefreshPreparationIo>,
    ) -> Arc<Self> {
        let reader_io = Arc::clone(&io);
        Arc::new(Self {
            body: Mutex::new(Some(Body {
                reader: Some(Box::pin(async move {
                    super::super::aggregate_prefix::capture(input, &reader_io)
                        .await
                        .map(Box::new)
                        .map(MvRefreshPreparationOutput::AggregatePrefix)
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
    /// below is on the named I/O gate, never on an external Provider future.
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
    ) -> Option<novarocks_query_application::api::StatementNativeHealthFailure> {
        self.io.local_health_failure()
    }
    pub(crate) fn poll_closed(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), novarocks_query_application::api::StatementNativeHealthFailure>> {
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
    capture_catalog_with_source_history(input, io, false).await
}

pub(super) async fn capture_catalog_with_source_history(
    input: MvCatalogCaptureInput,
    io: &MvRefreshPreparationIo,
    complete_sources: bool,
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
    let local_views = input
        .bindings
        .capture_local_views(|| input.ports.view_service().catalog_snapshot())
        .map_err(MvApplicationError::from_compile)?;
    let materializer = build_catalog_service_provider_with_bindings_and_query_local_overlays(
        input.current_catalog.as_deref(),
        input.ports.catalog_service().as_ref(),
        input.ports.connector_control(),
        input.context.clone(),
        Arc::clone(&input.bindings),
        input.overlays,
        input.ports.catalog_application(),
    )
    .with_local_views(local_views)
    .with_system_relations(input.ports.system_relations().clone())
    .with_mv_storage_for_definition(input.ports.storage_observation_port());
    while !preparation.needs().is_empty() {
        let mut facts = Vec::with_capacity(preparation.needs().len());
        for need in preparation.needs() {
            let fact = if matches!(
                need.target(),
                novarocks_sql::compiler::CatalogLookupTarget::Table { .. }
            ) {
                materializer
                    .resolve_original_relation_fact(
                        need,
                        input.ports.connector_control(),
                        input.context.clone(),
                        io,
                        complete_sources
                            || preparation.needs().iter().any(|candidate| {
                                candidate.version().is_some()
                                    && candidate.relation() == need.relation()
                            }),
                    )
                    .await?
            } else {
                match materializer
                    .begin_original_metadata_lookup(need, input.ports.connector_control())?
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
                        materializer.finish_original_metadata_lookup(lookup, observed)?
                    }
                }
            };
            facts.push(fact);
        }
        preparation = preparation
            .continue_catalog(facts.into_boxed_slice())
            .map_err(MvApplicationError::from_compile)?;
    }
    let catalog = preparation
        .capture(&[])
        .map_err(MvApplicationError::from_compile)?;
    input.bindings.seal_catalog_observations().await;
    Ok(MvCatalogCaptureOutput {
        query: input.query,
        catalog,
        bindings: input.bindings,
    })
}
