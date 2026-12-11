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

//! Original DROP/ALTER control steps. The enclosing command owns Root and Store.
mod requests;
mod source;
pub(crate) use source::{
    observed_drop_storage, public_drop_aggregate, public_name_no_longer_owns_storage,
};
#[cfg(test)]
mod tests;

use super::{CommandInput, MvPhaseFailure, MvWake, original_error};
use crate::{
    mv::domain::application::{MvAlterStatement, MvDropStatement},
    query_execution::maintenance::io_admission::MetadataIoAdmission,
    state_store::execution::StateStoreOriginalOwner,
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_mv::{activity::MvActivityOwner, ports::MvProviderFailure};
use novarocks_query::{
    api::{StatementBackendHealthFailure, StatementExternalEffectDisposition},
    cancellation::QueryCancellationView,
    session_control::GovernedActionContext,
    session_error::QueryServiceError,
};
use novarocks_sql::planning::mv::SqlMvTarget;
use source::{ControlSource, Phase, PhaseObligation};
use std::{
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Clone)]
pub(crate) enum PublicMvDdl {
    Rename {
        destination: SqlMvTarget,
        if_exists: bool,
    },
    Comment {
        value: Option<Arc<str>>,
    },
    CommentColumn {
        column: Arc<str>,
        value: Option<Arc<str>>,
    },
}

#[derive(Clone)]
pub(crate) enum MvControlRequest {
    PublicView {
        target: SqlMvTarget,
        action: PublicMvDdl,
    },
    Drop {
        target: SqlMvTarget,
        statement: MvDropStatement,
    },
    Alter {
        target: SqlMvTarget,
        statement: MvAlterStatement,
    },
    #[cfg(novarocks_dev_controls)]
    DocumentExpiry {
        target: SqlMvTarget,
        keep_last: usize,
        token: String,
    },
}
impl MvControlRequest {
    pub(super) fn target(&self) -> &SqlMvTarget {
        match self {
            Self::Drop { target, .. }
            | Self::Alter { target, .. }
            | Self::PublicView { target, .. } => target,
            #[cfg(novarocks_dev_controls)]
            Self::DocumentExpiry { target, .. } => target,
        }
    }
    pub(super) fn owner(&self) -> MvActivityOwner {
        match self {
            Self::Drop { .. } => MvActivityOwner::Drop,
            Self::Alter { .. } | Self::PublicView { .. } => MvActivityOwner::Alter,
            #[cfg(novarocks_dev_controls)]
            Self::DocumentExpiry { .. } => MvActivityOwner::Alter,
        }
    }
}

pub(super) struct MvControlStepOriginal {
    input: Arc<CommandInput>,
    request: MvControlRequest,
    io: Arc<MetadataIoAdmission>,
    root: novarocks_workload_control::WorkScope,
    window: novarocks_workload_control::ResultWindowAlias,
    requests: Arc<requests::ControlProjectionRequests>,
    context: ConnectorRequestContext,
    wake: Arc<MvWake>,
    source: Option<Arc<ControlSource>>,
    phase: Option<PhaseObligation>,
    prepared: bool,
    published: bool,
    projected: bool,
    selected: Option<Result<(), MvPhaseFailure>>,
    health: Option<StatementBackendHealthFailure>,
    progress_refusal: Option<novarocks_workload_control::WorkError>,
}
impl MvControlStepOriginal {
    pub(super) fn new(
        input: Arc<CommandInput>,
        io: Arc<MetadataIoAdmission>,
        store: &StateStoreOriginalOwner,
        request: MvControlRequest,
        context: ConnectorRequestContext,
        wake: Arc<MvWake>,
    ) -> Result<Self, QueryServiceError> {
        let capacity = io.root_capacity().map_err(original_error)?;
        let root = capacity.root_scope().clone();
        let window = capacity.try_window_alias().map_err(original_error)?;
        let context = context.with_io_admission(io.clone());
        let requests = Arc::new(requests::ControlProjectionRequests::new(Arc::new(
            store
                .execution_requests(
                    input.state_store.transaction_deadline,
                    Some(context.deadline()),
                )
                .map_err(QueryServiceError::from_failure_cause)?,
        )));
        Ok(Self {
            input,
            request,
            io,
            root,
            window,
            requests,
            context,
            wake,
            source: None,
            phase: None,
            prepared: false,
            published: false,
            projected: false,
            selected: None,
            health: None,
            progress_refusal: None,
        })
    }
    pub(super) fn physical_exit_observed(&self) -> bool {
        self.source
            .as_ref()
            .is_none_or(|source| source.physical_exit_observed())
    }
    pub(super) fn performed_publication(&self) -> bool {
        self.source.as_ref().is_some_and(|s| s.applied())
    }
    pub(super) fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        self.source
            .as_ref()
            .and_then(|s| s.external_effect_disposition())
    }
    pub(super) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.source.as_ref().and_then(|s| s.local_health_failure()))
    }
    fn select(
        &mut self,
        mut result: Result<(), MvPhaseFailure>,
    ) -> Poll<Result<(), MvPhaseFailure>> {
        if let Some(source) = &self.source {
            if let Err(error) = source.finish_management()
                && result.is_ok()
            {
                result = Err(super::step::product_failure(error.into_product_error()));
            }
            if result.is_ok()
                && let Some(error) = source.finalization_failure()
            {
                result = Err(super::step::product_failure(error.into_product_error()));
            }
            source.release_activity();
        }
        self.selected = Some(result.clone());
        Poll::Ready(result)
    }
    pub(super) fn poll_business(
        &mut self,
        store: &StateStoreOriginalOwner,
        owner: &mut GovernedActionContext,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), MvPhaseFailure>> {
        self.progress(store, cx);
        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        let result = self.poll_business_inner(store, owner, cx);
        self.progress(store, cx);
        result
    }
    fn progress(&mut self, store: &StateStoreOriginalOwner, cx: &mut Context<'_>) {
        if let Err(error) = self.io.poll_continuing(cx) {
            self.progress_refusal.get_or_insert(error);
        }
        if let Err(cause) = store.poll_progress(cx) {
            self.health.get_or_insert_with(|| {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "MV control StateStore actual progress is unproven",
                    Arc::new(cause),
                )
            });
        }
    }
    fn poll_business_inner(
        &mut self,
        store: &StateStoreOriginalOwner,
        owner: &mut GovernedActionContext,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), MvPhaseFailure>> {
        if let Some(result) = &self.selected {
            return Poll::Ready(result.clone());
        }
        if self.source.is_none() {
            if let Some(error) = &self.progress_refusal {
                return self.select(Err(original_error(error.clone()).into()));
            }
            let cancellation =
                QueryCancellationView::governed(owner.cancellation().clone(), owner.timeout_ms());
            let source = ControlSource::new(
                self.input.clone(),
                self.request.clone(),
                self.context.clone(),
                self.io.clone(),
                self.root.clone(),
                self.window.clone(),
                self.requests.clone(),
                cancellation,
                self.wake.clone(),
            )?;
            self.source = Some(source);
        }
        let source = self.source.as_ref().unwrap().clone();
        if let Some(error) = &self.progress_refusal {
            source.receive_business_refusal(error.clone());
        }
        source.poll_progress(cx);
        if source.local_health_failure().is_some() {
            return Poll::Pending;
        }
        if !self.prepared {
            let result =
                std::task::ready!(poll_phase(&source, &mut self.phase, Phase::Prepare, cx));
            if let Err(error) = result {
                return self.select(Err(super::step::product_failure(
                    error.into_product_error(),
                )));
            }
            self.prepared = true;
            if source.public_noop() {
                return self.select(Ok(()));
            }
        }
        if !self.published {
            let result = std::task::ready!(source.poll_publication(cx));
            if let Err(error) = result {
                return self.select(Err(super::step::product_failure(
                    error.into_product_error(),
                )));
            }
            self.published = true;
        }
        if matches!(
            self.request,
            MvControlRequest::PublicView {
                action: PublicMvDdl::CommentColumn { .. },
                ..
            }
        ) && source.applied()
        {
            let result = std::task::ready!(poll_phase(
                &source,
                &mut self.phase,
                Phase::CarryCommentPublication,
                cx,
            ));
            if let Err(error) = result {
                tracing::warn!(
                    outcome = ?error.kind(),
                    detail = %error.message(),
                    "MV column comment committed without carrying the result publication",
                );
            }
            return self.select(Ok(()));
        }
        // NoOp has no necessary Current authority and no false committed marker.
        if matches!(self.request, MvControlRequest::PublicView { .. }) || !source.applied() {
            return self.select(Ok(()));
        }
        if matches!(self.request, MvControlRequest::Drop { .. }) {
            if self.phase.is_none()
                && let Err(error) = source
                    .select_existing_requests(store, self.input.state_store.transaction_deadline)
            {
                tracing::warn!(detail = %error.message(), "MV DROP could not prepare projection retirement");
            }
            let result = std::task::ready!(poll_phase(
                &source,
                &mut self.phase,
                Phase::RetirePublicStorage,
                cx
            ));
            return self.select(
                result.map_err(|error| super::step::product_failure(error.into_product_error())),
            );
        }
        if !self.projected {
            if self.phase.is_none()
                && let Err(error) = source
                    .select_existing_requests(store, self.input.state_store.transaction_deadline)
            {
                return self.select(Err(super::step::product_failure(
                    error.into_product_error(),
                )));
            }
            let result =
                std::task::ready!(poll_phase(&source, &mut self.phase, Phase::Project, cx));
            if let Err(error) = result {
                return self.select(Err(super::step::product_failure(
                    error.into_product_error(),
                )));
            }
            self.projected = true;
        }
        self.select(Ok(()))
    }
    pub(super) fn poll_closed(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        let Some(source) = &self.source else {
            return Poll::Ready(Ok(()));
        };
        source.poll_progress(cx);
        if let Some(obligation) = &mut self.phase {
            if obligation.poll(cx).is_pending() {
                return Poll::Pending;
            }
            // Receive the original result before retiring this borrowed phase.
            let _ = source.take_response();
            self.phase.take();
        }
        source.poll_closed(cx)
    }
}

fn poll_phase(
    source: &Arc<ControlSource>,
    obligation: &mut Option<PhaseObligation>,
    phase: Phase,
    cx: &mut Context<'_>,
) -> Poll<Result<(), MvProviderFailure>> {
    if obligation.is_none() {
        *obligation = Some(source.phase(phase));
    }
    std::task::ready!(obligation.as_mut().unwrap().poll(cx));
    let result = source.take_response();
    // PhaseObligation has already received raw and dropped its real F normally.
    obligation.take();
    Poll::Ready(result)
}
