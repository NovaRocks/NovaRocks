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

//! The connector-neutral table-maintenance product state machine.
//!
//! Connector and query adapters retain opaque sessions and execute their
//! physical effects.  This module owns the business ordering around those
//! effects: target conflict rights, cleanup execution, rewrite cohort/commit
//! transitions, and the interpretation of terminal connector facts.

#[cfg(test)]
use std::sync::Arc;

use crate::activity::{
    MaintenanceActivityBusy, MaintenanceActivityFamily, MaintenanceActivityPermit,
    TableMaintenanceActivity,
};
use crate::runtime::{MaintenanceJobState, TerminalError};
use crate::{
    AutomaticMaintenanceOutcome, MaintenanceActionOutcome, MaintenanceActionRequest,
    MaintenanceEffectId, MaintenanceTarget,
};

/// A connector-neutral rewrite intent.  SQL lowering remains outside this crate;
/// this value is the product's execution decision after lowering.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RewriteIntent {
    Optimize { file_size_threshold_bytes: u64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RewritePlanFacts {
    pub noop: bool,
    pub cohort_count: usize,
    pub input_bytes: u64,
}

/// Receipt facts proven by the connector. `None` remains unknown, never zero.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RewriteReceiptFacts {
    pub target_snapshot_id: Option<i64>,
    pub input_data_files: u64,
    pub input_delete_files: u64,
    pub output_data_files: Option<u64>,
    pub output_delete_files: Option<u64>,
    pub output_rows: Option<u64>,
}

/// Connector commit fact after a rewrite call.
/// A local diagnostic or one immutable originating failure, never a reclassification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RewriteFailure {
    message: String,
    cause: Option<novarocks_failure_types::SharedFailureCause>,
}
impl RewriteFailure {
    pub fn from_cause(cause: novarocks_failure_types::SharedFailureCause) -> Self {
        Self {
            message: cause.detail().to_owned(),
            cause: Some(cause),
        }
    }
    pub fn cause(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        self.cause.as_ref()
    }
    pub fn with_message(mut self, message: String) -> Self {
        self.message = message;
        self
    }
    pub fn into_terminal(self, make: fn(String) -> TerminalError) -> TerminalError {
        make(self.message).with_failure_cause(self.cause)
    }
}
impl From<String> for RewriteFailure {
    fn from(message: String) -> Self {
        Self {
            message,
            cause: None,
        }
    }
}
impl From<&str> for RewriteFailure {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl std::fmt::Display for RewriteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for RewriteFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_ref()
            .map(|cause| cause as &dyn std::error::Error)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RewriteCommit {
    KnownCommitted {
        effect: novarocks_coordination_types::ExecutionEffect,
        finalization_failed: Option<RewriteFailure>,
    },
    KnownUncommitted {
        failure: RewriteFailure,
    },
    CommitUnknown {
        failure: RewriteFailure,
    },
}

/// Actual abort frontier. The Source keeps the canonical NeededReady and
/// cleanup responsibility; this is only its neutral effect projection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RewriteAbort {
    KnownUncommitted,
    KnownCommitted {
        effect: novarocks_coordination_types::ExecutionEffect,
    },
    CommitUnknown {
        failure: RewriteFailure,
    },
}

/// Borrowed original operation; the caller retains the source until actual exit.
pub type MaintenanceFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Opaque connector/session for one product-owned rewrite transition.
pub trait DistributedRewriteSession: Send {
    fn plan_facts(&self) -> RewritePlanFacts;
    fn execute_cohort<'a>(
        &'a mut self,
        ordinal: usize,
    ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>>;
    fn commit<'a>(
        &'a mut self,
    ) -> crate::product::MaintenanceFuture<'a, Result<RewriteCommit, RewriteFailure>>;
    fn finalize_committed<'a>(
        &'a mut self,
    ) -> crate::product::MaintenanceFuture<'a, Result<RewriteReceiptFacts, RewriteFailure>>;
    fn abort<'a>(
        &'a mut self,
        reason: String,
    ) -> crate::product::MaintenanceFuture<'a, Result<RewriteAbort, RewriteFailure>>;
}

/// One owned-ref fact eligible for the GC first-observation safety window.
/// The only adapter surface needed by the table-maintenance product.
///
/// Implementations may own connector leases, encoders, and query clients,
/// but return only typed effect facts. The Product owns activity gates, worker
/// lifecycle, and commit terminal interpretation.
pub trait TableMaintenanceEffectPort: Sync {
    fn reject_user_action_on_mv<'a>(
        &'a self,
        target: &'a MaintenanceTarget,
    ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>>;
    fn execute_metadata<'a>(
        &'a self,
        request: MaintenanceActionRequest,
    ) -> crate::product::MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>>;
    /// Executes one automatic metadata effect using the caller-frozen identity.
    /// Adapters must report the connector's actual terminal classification.
    /// Success is `KnownCommitted` only when the connector proves a commit;
    /// an effect-free action is `NoOpWithoutCommit`.
    /// A failure before any effect uses `PreEffectFailed`; a possible
    /// effect must never be represented by that state.
    fn execute_metadata_with_id<'a>(
        &'a self,
        _request: MaintenanceActionRequest,
        _effect_id: MaintenanceEffectId,
    ) -> crate::product::MaintenanceFuture<'a, Result<AutomaticMaintenanceOutcome, TerminalError>>
    {
        Box::pin(async move {
            Err(TerminalError::pre_effect_failed(
                "automatic maintenance metadata effect identity is unsupported",
            ))
        })
    }
    fn begin_rewrite<'a>(
        &'a self,
        target: &'a MaintenanceTarget,
        intent: RewriteIntent,
    ) -> crate::product::MaintenanceFuture<
        'a,
        Result<Box<dyn DistributedRewriteSession + 'a>, String>,
    >;
    /// Plans one automatic distributed rewrite with the caller-frozen identity.
    /// Any failure after a possible connector call needs its true terminal
    /// classification, including `CommitUnknown` when commitment is uncertain.
    fn execute_cleanup<'a>(
        &'a self,
        _target: &'a MaintenanceTarget,
        _older_than_ms: i64,
    ) -> MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>> {
        Box::pin(async {
            Err(TerminalError::pre_effect_failed(
                "cleanup requires its original governed statement source",
            ))
        })
    }
}

/// Single process-local business owner for every table-maintenance operation.
#[derive(Default)]
pub struct TableMaintenanceProduct {
    activity: TableMaintenanceActivity,
}

impl TableMaintenanceProduct {
    pub fn acquire_activity(
        &self,
        target: &MaintenanceTarget,
        family: MaintenanceActivityFamily,
    ) -> Result<MaintenanceActivityPermit, MaintenanceActivityBusy> {
        self.activity.acquire(target, family)
    }

    /// Executes a user action after the SQL adapter has resolved its target.
    pub async fn execute_user_action<P: TableMaintenanceEffectPort + ?Sized>(
        &self,
        effects: &P,
        request: MaintenanceActionRequest,
    ) -> Result<MaintenanceActionOutcome, TerminalError> {
        effects.reject_user_action_on_mv(request.target()).await?;
        self.execute_action(effects, request).await
    }

    /// Executes an automatic action through the same target gate and effect
    /// state machine as SQL.  It deliberately does not apply the SQL-only MV
    /// mutation guard.
    pub async fn execute_action<P: TableMaintenanceEffectPort + ?Sized>(
        &self,
        effects: &P,
        request: MaintenanceActionRequest,
    ) -> Result<MaintenanceActionOutcome, TerminalError> {
        match request {
            MaintenanceActionRequest::RemoveOrphanFiles {
                target,
                older_than_ms,
            } => self.execute_cleanup(effects, target, older_than_ms).await,
            request => {
                let target = request.target().clone();
                let _permit = self
                    .acquire_activity(&target, MaintenanceActivityFamily::Metadata)
                    .map_err(|error| error.to_string())?;
                effects.execute_metadata(request).await
            }
        }
    }

    /// Runs one automatic action with a caller-frozen identity and an exact
    /// terminal result. The caller owns MV management admission and must settle
    /// this action before starting another action on the same target.
    pub async fn execute_automatic_action<P: TableMaintenanceEffectPort + ?Sized>(
        &self,
        effects: &P,
        request: MaintenanceActionRequest,
        effect_id: MaintenanceEffectId,
    ) -> Result<AutomaticMaintenanceOutcome, TerminalError> {
        match request {
            MaintenanceActionRequest::RemoveOrphanFiles { .. } => Err(
                TerminalError::pre_effect_failed("automatic orphan cleanup is unsupported"),
            ),
            request => {
                let target = request.target().clone();
                let _permit = self
                    .acquire_activity(&target, MaintenanceActivityFamily::Metadata)
                    .map_err(|error| TerminalError::pre_effect_failed(error.to_string()))?;
                effects.execute_metadata_with_id(request, effect_id).await
            }
        }
    }

    pub async fn execute_rewrite_terminal<P: TableMaintenanceEffectPort + ?Sized>(
        &self,
        effects: &P,
        target: &MaintenanceTarget,
        intent: RewriteIntent,
    ) -> Result<MaintenanceActionOutcome, TerminalError> {
        let session = effects
            .begin_rewrite(target, intent)
            .await
            .map_err(TerminalError::failed)?;
        Self::run_rewrite_session_terminal(session)
            .await
            .map(AutomaticMaintenanceOutcome::into_action_outcome)
    }

    async fn run_rewrite_session_terminal(
        mut session: Box<dyn DistributedRewriteSession + '_>,
    ) -> Result<AutomaticMaintenanceOutcome, TerminalError> {
        let plan = session.plan_facts();
        if plan.noop {
            // An effect-free plan creates no output files or rows. These
            // counts are known zeros, unlike absent connector commit facts.
            let receipt = RewriteReceiptFacts {
                output_data_files: Some(0),
                output_delete_files: Some(0),
                output_rows: Some(0),
                ..RewriteReceiptFacts::default()
            };
            return rewrite_outcome(receipt, plan)
                .map(AutomaticMaintenanceOutcome::NoOpWithoutCommit)
                .map_err(TerminalError::pre_effect_failed);
        }
        for ordinal in 0..plan.cohort_count {
            if let Err(error) = session.execute_cohort(ordinal).await {
                return abort_rewrite_terminal(session.as_mut(), error).await;
            }
        }
        // A plain error cannot prove that a connector commit request was
        // unapplied. Only a typed KnownUncommitted receipt grants that fact.
        match session
            .commit()
            .await
            .map_err(|failure| failure.into_terminal(TerminalError::commit_unknown))?
        {
            RewriteCommit::KnownCommitted {
                effect,
                finalization_failed: Some(error),
            } => {
                let message =
                    format!("distributed optimize committed but finalization failed: {error}");
                Err(error
                    .with_message(message)
                    .into_terminal(TerminalError::known_committed_finalization_failed)
                    .with_effect(effect))
            }
            RewriteCommit::KnownCommitted {
                effect,
                finalization_failed: None,
            } => rewrite_outcome(
                session.finalize_committed().await.map_err(|e| {
                    e.into_terminal(TerminalError::known_committed_finalization_failed)
                        .with_effect(effect)
                })?,
                plan,
            )
            .map(|outcome| match effect {
                novarocks_coordination_types::ExecutionEffect::External => {
                    AutomaticMaintenanceOutcome::KnownCommitted(outcome)
                }
                novarocks_coordination_types::ExecutionEffect::None => {
                    AutomaticMaintenanceOutcome::NoOpWithoutCommit(outcome)
                }
            })
            .map_err(|e| TerminalError::known_committed_finalization_failed(e).with_effect(effect)),
            RewriteCommit::KnownUncommitted { failure } => {
                let message = format!("distributed rewrite commit was not applied: {failure}");
                abort_rewrite_known_uncommitted(session.as_mut(), failure.with_message(message))
                    .await
            }
            RewriteCommit::CommitUnknown { failure } => {
                let message = format!(
                    "distributed rewrite commit outcome is unknown: {failure}; do not retry automatically"
                );
                Err(failure
                    .with_message(message)
                    .into_terminal(TerminalError::commit_unknown))
            }
        }
    }

    async fn execute_cleanup<P: TableMaintenanceEffectPort + ?Sized>(
        &self,
        effects: &P,
        target: MaintenanceTarget,
        older_than_ms: i64,
    ) -> Result<MaintenanceActionOutcome, TerminalError> {
        let _permit = self
            .acquire_activity(&target, MaintenanceActivityFamily::Cleanup)
            .map_err(|error| error.to_string())?;
        effects.execute_cleanup(&target, older_than_ms).await
    }
}

async fn abort_rewrite_terminal(
    session: &mut dyn DistributedRewriteSession,
    error: TerminalError,
) -> Result<AutomaticMaintenanceOutcome, TerminalError> {
    let outcome = session.abort(error.message.clone()).await;
    match outcome {
        Ok(RewriteAbort::KnownUncommitted) => Err(TerminalError::known_uncommitted(error.message)
            .with_compile_control(error.compile_control)
            .with_execution_failure(error.execution_failure)
            .with_failure_cause(error.failure_cause)),
        Ok(RewriteAbort::KnownCommitted { effect }) => {
            // Publication cannot rewrite the original computation cause into a
            // necessary-finalization failure. Preserve the task/control cause.
            let mut error = error.with_effect(effect);
            if error.state == MaintenanceJobState::PreEffectFailed {
                error.state = MaintenanceJobState::Failed;
            }
            Err(error)
        }
        Ok(RewriteAbort::CommitUnknown { failure }) | Err(failure) => {
            use novarocks_failure_types::{FailureEvidence, FailureProjection};
            let message = format!("{error}; distributed rewrite abort remains unknown: {failure}");
            let refine = failure.cause().is_some_and(|cause| {
                error.selected_failure_fact().is_none_or(|fact| {
                    fact.evidence() == FailureEvidence::StopObservation
                        && cause.failure_fact().evidence() == FailureEvidence::Originating
                })
            });
            if refine {
                Err(failure
                    .with_message(message)
                    .into_terminal(TerminalError::commit_unknown))
            } else {
                Err(TerminalError::commit_unknown(message)
                    .with_compile_control(error.compile_control)
                    .with_execution_failure(error.execution_failure)
                    .with_failure_cause(error.failure_cause))
            }
        }
    }
}

async fn abort_rewrite_known_uncommitted(
    session: &mut dyn DistributedRewriteSession,
    error: RewriteFailure,
) -> Result<AutomaticMaintenanceOutcome, TerminalError> {
    // The same operation already proved KnownUncommitted. A failed cleanup
    // observation cannot revoke that positive publication fact.
    let abort = session.abort(error.to_string()).await;
    match abort {
        Ok(RewriteAbort::KnownUncommitted) => {
            Err(error.into_terminal(TerminalError::known_uncommitted))
        }
        Ok(RewriteAbort::KnownCommitted { effect }) => {
            let message = format!(
                "{error}; same rewrite abort contradicts its proven KnownUncommitted frontier"
            );
            Err(error
                .with_message(message)
                .into_terminal(TerminalError::failed)
                .with_effect(effect))
        }
        Ok(RewriteAbort::CommitUnknown { failure }) | Err(failure) => {
            let message =
                format!("{error}; original uncommitted cleanup remains pending: {failure}");
            Err(error
                .with_message(message)
                .into_terminal(TerminalError::known_uncommitted))
        }
    }
}

fn rewrite_outcome(
    receipt: RewriteReceiptFacts,
    plan: RewritePlanFacts,
) -> Result<MaintenanceActionOutcome, String> {
    Ok(MaintenanceActionOutcome::RewriteDataFiles {
        target_snapshot_id: receipt.target_snapshot_id,
        rewritten_data_files_count: i32::try_from(receipt.input_data_files)
            .map_err(|_| "distributed rewrite input data file count exceeds i32")?,
        added_data_files_count: receipt
            .output_data_files
            .map(|count| {
                i32::try_from(count).map_err(|_| {
                    "distributed rewrite output data file count exceeds i32".to_string()
                })
            })
            .transpose()?,
        added_delete_files_count: receipt
            .output_delete_files
            .map(|count| {
                i32::try_from(count).map_err(|_| {
                    "distributed rewrite output delete file count exceeds i32".to_string()
                })
            })
            .transpose()?,
        rewritten_bytes_count: i64::try_from(plan.input_bytes)
            .map_err(|_| "distributed rewrite input byte count exceeds i64")?,
        failed_data_files_count: 0,
        removed_delete_files_count: i32::try_from(receipt.input_delete_files)
            .map_err(|_| "distributed rewrite input delete file count exceeds i32")?,
        output_record_count: receipt
            .output_rows
            .map(|count| {
                i64::try_from(count)
                    .map_err(|_| "distributed rewrite output row count exceeds i64".to_string())
            })
            .transpose()?,
    })
}

trait ActionTarget {
    fn target(&self) -> &MaintenanceTarget;
}

impl ActionTarget for MaintenanceActionRequest {
    fn target(&self) -> &MaintenanceTarget {
        match self {
            Self::RewriteManifests { target, .. }
            | Self::ExpireSnapshots { target, .. }
            | Self::RemoveOrphanFiles { target, .. } => target,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::MaintenanceJobState;
    use std::sync::Mutex;

    struct FixedRewritePort {
        commit: RewriteCommit,
    }

    struct FixedRewriteSession {
        commit: RewriteCommit,
        aborted: bool,
    }

    impl DistributedRewriteSession for FixedRewriteSession {
        fn plan_facts(&self) -> RewritePlanFacts {
            RewritePlanFacts {
                noop: false,
                cohort_count: 1,
                input_bytes: 0,
            }
        }

        fn execute_cohort<'a>(
            &'a mut self,
            _ordinal: usize,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Ok(()) })
        }

        fn commit<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteCommit, RewriteFailure>> {
            Box::pin(async move { Ok(self.commit.clone()) })
        }

        fn finalize_committed<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteReceiptFacts, RewriteFailure>>
        {
            Box::pin(async move { Ok(RewriteReceiptFacts::default()) })
        }

        fn abort<'a>(
            &'a mut self,
            _reason: String,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteAbort, RewriteFailure>> {
            Box::pin(async move {
                self.aborted = true;
                Ok(RewriteAbort::KnownUncommitted)
            })
        }
    }

    impl TableMaintenanceEffectPort for FixedRewritePort {
        fn reject_user_action_on_mv<'a>(
            &'a self,
            _target: &'a MaintenanceTarget,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Ok(()) })
        }

        fn execute_metadata<'a>(
            &'a self,
            _request: MaintenanceActionRequest,
        ) -> crate::product::MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>>
        {
            Box::pin(async move { unreachable!("rewrite test never executes metadata") })
        }

        fn begin_rewrite<'a>(
            &'a self,
            _target: &'a MaintenanceTarget,
            _intent: RewriteIntent,
        ) -> crate::product::MaintenanceFuture<
            'a,
            Result<Box<dyn DistributedRewriteSession + 'a>, String>,
        > {
            Box::pin(async move {
                Ok(Box::new(FixedRewriteSession {
                    commit: self.commit.clone(),
                    aborted: false,
                })
                    as Box<dyn DistributedRewriteSession + 'a>)
            })
        }
    }

    fn target() -> MaintenanceTarget {
        MaintenanceTarget {
            catalog: "catalog".to_string(),
            namespace: "namespace".to_string(),
            table: "table".to_string(),
        }
    }

    struct AutomaticPort {
        seen: Mutex<Vec<MaintenanceEffectId>>,
        metadata: Result<AutomaticMaintenanceOutcome, TerminalError>,
    }

    impl AutomaticPort {
        fn new() -> Self {
            Self {
                seen: Mutex::new(Vec::new()),
                metadata: Ok(AutomaticMaintenanceOutcome::KnownCommitted(
                    MaintenanceActionOutcome::RewriteManifests {
                        rewritten_manifests_count: 1,
                        added_manifests_count: 1,
                    },
                )),
            }
        }

        fn seen(&self) -> Vec<MaintenanceEffectId> {
            self.seen
                .lock()
                .expect("test recorder is not poisoned")
                .clone()
        }
    }

    struct AutomaticSession {
        commit: Result<RewriteCommit, RewriteFailure>,
        finalization: Result<RewriteReceiptFacts, RewriteFailure>,
        noop: bool,
    }

    impl DistributedRewriteSession for AutomaticSession {
        fn plan_facts(&self) -> RewritePlanFacts {
            RewritePlanFacts {
                noop: self.noop,
                cohort_count: 1,
                input_bytes: 10,
            }
        }

        fn execute_cohort<'a>(
            &'a mut self,
            _ordinal: usize,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Ok(()) })
        }

        fn commit<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteCommit, RewriteFailure>> {
            Box::pin(async move { self.commit.clone() })
        }

        fn finalize_committed<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteReceiptFacts, RewriteFailure>>
        {
            Box::pin(async move { self.finalization.clone() })
        }

        fn abort<'a>(
            &'a mut self,
            _reason: String,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteAbort, RewriteFailure>> {
            Box::pin(async move { Ok(RewriteAbort::KnownUncommitted) })
        }
    }

    impl TableMaintenanceEffectPort for AutomaticPort {
        fn reject_user_action_on_mv<'a>(
            &'a self,
            _target: &'a MaintenanceTarget,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Ok(()) })
        }

        fn execute_metadata<'a>(
            &'a self,
            _request: MaintenanceActionRequest,
        ) -> crate::product::MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>>
        {
            Box::pin(
                async move { unreachable!("automatic action must not use the user metadata port") },
            )
        }

        fn execute_metadata_with_id<'a>(
            &'a self,
            _request: MaintenanceActionRequest,
            effect_id: MaintenanceEffectId,
        ) -> crate::product::MaintenanceFuture<'a, Result<AutomaticMaintenanceOutcome, TerminalError>>
        {
            Box::pin(async move {
                self.seen
                    .lock()
                    .expect("test recorder is not poisoned")
                    .push(effect_id);
                self.metadata.clone()
            })
        }

        fn begin_rewrite<'a>(
            &'a self,
            _target: &'a MaintenanceTarget,
            _intent: RewriteIntent,
        ) -> crate::product::MaintenanceFuture<
            'a,
            Result<Box<dyn DistributedRewriteSession + 'a>, String>,
        > {
            Box::pin(
                async move { unreachable!("automatic action must not use the user rewrite port") },
            )
        }
    }

    #[tokio::test]
    async fn automatic_metadata_passes_exact_id_and_typed_terminal() {
        let product = TableMaintenanceProduct::default();
        let id = MaintenanceEffectId::from_bytes([7; 16]);
        let request = MaintenanceActionRequest::RewriteManifests {
            target: target(),
            use_caching: None,
            spec_id: None,
        };
        let port = AutomaticPort::new();
        assert_eq!(
            product
                .execute_automatic_action(&port, request.clone(), id)
                .await
                .expect("metadata committed"),
            port.metadata.clone().expect("fixed receipt")
        );
        assert_eq!(port.seen(), vec![id]);
        assert_eq!(id.to_bytes(), [7; 16]);

        let port = AutomaticPort {
            metadata: Err(TerminalError::commit_unknown("connector receipt lost")),
            ..AutomaticPort::new()
        };
        let error = product
            .execute_automatic_action(&port, request, id)
            .await
            .expect_err("connector unknown is terminal");
        assert_eq!(error.state, MaintenanceJobState::CommitUnknown);
        assert_eq!(port.seen(), vec![id]);
    }

    #[tokio::test]
    async fn automatic_expiration_passes_its_frozen_id() {
        let product = TableMaintenanceProduct::default();
        let expire_id = MaintenanceEffectId::from_bytes([12; 16]);
        let expire = AutomaticPort {
            metadata: Ok(AutomaticMaintenanceOutcome::KnownCommitted(
                MaintenanceActionOutcome::ExpireSnapshots {
                    deleted_data_files_count: Some(0),
                    deleted_position_delete_files_count: Some(0),
                    deleted_equality_delete_files_count: Some(0),
                    deleted_manifest_files_count: Some(0),
                    deleted_manifest_lists_count: Some(0),
                    deleted_statistics_files_count: Some(0),
                },
            )),
            ..AutomaticPort::new()
        };
        assert!(matches!(
            product
                .execute_automatic_action(
                    &expire,
                    MaintenanceActionRequest::ExpireSnapshots {
                        target: target(),
                        older_than_ms: None,
                        retain_last: Some(1),
                    },
                    expire_id,
                )
                .await
                .expect("expiration committed"),
            AutomaticMaintenanceOutcome::KnownCommitted(
                MaintenanceActionOutcome::ExpireSnapshots { .. }
            )
        ));
        assert_eq!(expire.seen(), vec![expire_id]);
    }

    #[tokio::test]
    async fn optimize_noop_reports_known_zero_without_a_commit() {
        let session = Box::new(AutomaticSession {
            commit: Err("no-op must not invoke a commit".into()),
            finalization: Err("no-op must not finalize a commit".into()),
            noop: true,
        });
        let outcome = TableMaintenanceProduct::run_rewrite_session_terminal(session)
            .await
            .expect("no-op is a successful terminal without a commit");
        let AutomaticMaintenanceOutcome::NoOpWithoutCommit(
            MaintenanceActionOutcome::RewriteDataFiles {
                added_data_files_count,
                added_delete_files_count,
                output_record_count,
                ..
            },
        ) = outcome
        else {
            panic!("expected an effect-free optimize");
        };
        assert_eq!(added_data_files_count, Some(0));
        assert_eq!(added_delete_files_count, Some(0));
        assert_eq!(output_record_count, Some(0));
    }

    #[tokio::test]
    async fn rewrite_unknown_output_is_not_converted_to_zero() {
        let outcome = rewrite_outcome(
            RewriteReceiptFacts {
                output_data_files: None,
                output_delete_files: Some(0),
                output_rows: None,
                ..RewriteReceiptFacts::default()
            },
            RewritePlanFacts {
                noop: false,
                cohort_count: 1,
                input_bytes: 0,
            },
        )
        .expect("receipt is valid");
        let MaintenanceActionOutcome::RewriteDataFiles {
            added_data_files_count,
            added_delete_files_count,
            output_record_count,
            ..
        } = outcome
        else {
            panic!("expected data rewrite")
        };
        assert_eq!(added_data_files_count, None);
        assert_eq!(added_delete_files_count, Some(0));
        assert_eq!(output_record_count, None);
    }

    #[tokio::test]
    async fn rewrite_commit_unknown_is_a_product_terminal_not_a_retry() {
        let product = TableMaintenanceProduct::default();
        let error = product
            .execute_rewrite_terminal(
                &FixedRewritePort {
                    commit: RewriteCommit::CommitUnknown {
                        failure: "receipt lost".into(),
                    },
                },
                &target(),
                RewriteIntent::Optimize {
                    file_size_threshold_bytes: 1,
                },
            )
            .await
            .expect_err("unknown commit cannot be reported as success");
        assert_eq!(error.state, MaintenanceJobState::CommitUnknown);
        assert!(error.message.contains("do not retry automatically"));
    }

    #[tokio::test]
    async fn known_committed_finalization_failure_keeps_its_terminal_fact() {
        let product = TableMaintenanceProduct::default();
        let error = product
            .execute_rewrite_terminal(
                &FixedRewritePort {
                    commit: RewriteCommit::KnownCommitted {
                        effect: novarocks_coordination_types::ExecutionEffect::External,
                        finalization_failed: Some("projection unavailable".into()),
                    },
                },
                &target(),
                RewriteIntent::Optimize {
                    file_size_threshold_bytes: 1,
                },
            )
            .await
            .expect_err("known committed finalization failure is not plain failure");
        assert_eq!(
            error.state,
            MaintenanceJobState::KnownCommittedFinalizationFailed
        );
        assert!(error.message.contains("projection unavailable"));
    }

    #[tokio::test]
    async fn two_groups_share_one_publication_and_second_group_failure_aborts_the_first() {
        struct Groups<'s> {
            fail_second: bool,
            events: &'s mut Vec<&'static str>,
        }
        impl DistributedRewriteSession for Groups<'_> {
            fn plan_facts(&self) -> RewritePlanFacts {
                RewritePlanFacts {
                    noop: false,
                    cohort_count: 2,
                    input_bytes: 12,
                }
            }
            fn execute_cohort<'a>(
                &'a mut self,
                ordinal: usize,
            ) -> MaintenanceFuture<'a, Result<(), TerminalError>> {
                Box::pin(async move {
                    self.events.push(["first", "second"][ordinal]);
                    if self.fail_second && ordinal == 1 {
                        return Err(TerminalError::pre_effect_failed("second group refused"));
                    }
                    Ok(())
                })
            }
            fn commit(&mut self) -> MaintenanceFuture<'_, Result<RewriteCommit, RewriteFailure>> {
                Box::pin(async move {
                    self.events.push("commit");
                    Ok(RewriteCommit::KnownCommitted {
                        effect: novarocks_coordination_types::ExecutionEffect::External,
                        finalization_failed: None,
                    })
                })
            }
            fn finalize_committed(
                &mut self,
            ) -> MaintenanceFuture<'_, Result<RewriteReceiptFacts, RewriteFailure>> {
                Box::pin(async move {
                    self.events.push("finalize");
                    Ok(RewriteReceiptFacts {
                        output_rows: Some(7),
                        ..Default::default()
                    })
                })
            }
            fn abort(
                &mut self,
                reason: String,
            ) -> MaintenanceFuture<'_, Result<RewriteAbort, RewriteFailure>> {
                Box::pin(async move {
                    assert_eq!(reason, "second group refused");
                    self.events.push("abort");
                    Ok(RewriteAbort::KnownUncommitted)
                })
            }
        }
        for fail_second in [false, true] {
            let mut events = Vec::new();
            let result = TableMaintenanceProduct::run_rewrite_session_terminal(Box::new(Groups {
                fail_second,
                events: &mut events,
            }))
            .await;
            if fail_second {
                assert_eq!(events, ["first", "second", "abort"]);
                let error = result.unwrap_err();
                assert_eq!(error.state, MaintenanceJobState::KnownUncommitted);
                assert_eq!(error.message, "second group refused");
            } else {
                assert_eq!(events, ["first", "second", "commit", "finalize"]);
                assert!(matches!(
                    result.unwrap(),
                    AutomaticMaintenanceOutcome::KnownCommitted(
                        MaintenanceActionOutcome::RewriteDataFiles {
                            output_record_count: Some(7),
                            ..
                        }
                    )
                ));
            }
        }
    }
    struct CompileFailureSession {
        control: novarocks_scalar_types::CompileControlError,
        execution_failure: Option<novarocks_query::execution_error::ExecutionFailureInput>,
        abort_fails: bool,
        calls: Arc<Mutex<Vec<&'static str>>>,
    }

    impl DistributedRewriteSession for CompileFailureSession {
        fn plan_facts(&self) -> RewritePlanFacts {
            RewritePlanFacts {
                noop: false,
                cohort_count: 2,
                input_bytes: 1,
            }
        }
        fn execute_cohort<'a>(
            &'a mut self,
            ordinal: usize,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move {
                assert_eq!(ordinal, 0);
                self.calls.lock().unwrap().push("cohort");
                Err(TerminalError::from_compile_control(self.control.clone())
                    .with_execution_failure(self.execution_failure.clone()))
            })
        }
        fn commit<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteCommit, RewriteFailure>> {
            Box::pin(async move { panic!("a compilation failure must not commit") })
        }
        fn finalize_committed<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteReceiptFacts, RewriteFailure>>
        {
            Box::pin(async move { panic!("a compilation failure must not finalize") })
        }
        fn abort<'a>(
            &'a mut self,
            reason: String,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteAbort, RewriteFailure>> {
            Box::pin(async move {
                assert_eq!(reason, self.control.to_string());
                self.calls.lock().unwrap().push("abort");
                if self.abort_fails {
                    Err("lost abort reply".into())
                } else {
                    Ok(RewriteAbort::KnownUncommitted)
                }
            })
        }
    }

    #[tokio::test]
    async fn cohort_compilation_failure_aborts_once_and_retains_cause_and_disposition() {
        use novarocks_scalar_types::CompileControlError;
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for abort_fails in [false, true] {
                let calls = Arc::new(Mutex::new(Vec::new()));
                let session = CompileFailureSession {
                    control: control.clone(),
                    execution_failure: None,
                    abort_fails,
                    calls: calls.clone(),
                };
                let failure =
                    TableMaintenanceProduct::run_rewrite_session_terminal(Box::new(session))
                        .await
                        .unwrap_err();
                assert_eq!(failure.compile_control, Some(control.clone()));
                assert_eq!(
                    failure.state,
                    if abort_fails {
                        MaintenanceJobState::CommitUnknown
                    } else {
                        MaintenanceJobState::KnownUncommitted
                    }
                );
                assert_eq!(*calls.lock().unwrap(), ["cohort", "abort"]);
            }
        }
    }

    #[tokio::test]
    async fn cohort_selected_failure_survives_abort_without_changing_publication_state_or_tail() {
        let input = novarocks_query::session_error::QueryServiceError::from_compile_control(
            novarocks_scalar_types::CompileControlError::ResourceExhausted,
        )
        .execution_failure()
        .unwrap()
        .clone();
        for abort_fails in [false, true] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let session = CompileFailureSession {
                control: novarocks_scalar_types::CompileControlError::ResourceExhausted,
                execution_failure: Some(input.clone()),
                abort_fails,
                calls: calls.clone(),
            };
            let failure = TableMaintenanceProduct::run_rewrite_session_terminal(Box::new(session))
                .await
                .unwrap_err();
            assert_eq!(failure.execution_failure, Some(input.clone()));
            assert_eq!(
                failure.state,
                if abort_fails {
                    MaintenanceJobState::CommitUnknown
                } else {
                    MaintenanceJobState::KnownUncommitted
                }
            );
            assert_eq!(*calls.lock().unwrap(), ["cohort", "abort"]);
        }
    }

    // Transfer the sentinel's sole strong reference into the connector session.
    // A retained result or adapter must not keep attempt-owned content alive.
    struct ReleaseRewritePort {
        content: Mutex<Option<Arc<()>>>,
        calls: Arc<Mutex<Vec<&'static str>>>,
        noop: bool,
        cohort_fails: bool,
        abort_fails: bool,
        commit: Result<RewriteCommit, RewriteFailure>,
        finalization: Result<RewriteReceiptFacts, RewriteFailure>,
    }

    struct ReleaseRewriteSession {
        _content: Arc<()>,
        calls: Arc<Mutex<Vec<&'static str>>>,
        noop: bool,
        cohort_fails: bool,
        abort_fails: bool,
        commit: Result<RewriteCommit, RewriteFailure>,
        finalization: Result<RewriteReceiptFacts, RewriteFailure>,
    }

    impl DistributedRewriteSession for ReleaseRewriteSession {
        fn plan_facts(&self) -> RewritePlanFacts {
            self.calls.lock().unwrap().push("plan");
            RewritePlanFacts {
                noop: self.noop,
                cohort_count: 1,
                input_bytes: 1,
            }
        }

        fn execute_cohort<'a>(
            &'a mut self,
            ordinal: usize,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move {
                assert_eq!(ordinal, 0);
                self.calls.lock().unwrap().push("cohort");
                if self.cohort_fails {
                    Err(TerminalError::failed("cohort failed"))
                } else {
                    Ok(())
                }
            })
        }

        fn commit<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteCommit, RewriteFailure>> {
            Box::pin(async move {
                self.calls.lock().unwrap().push("commit");
                self.commit.clone()
            })
        }

        fn finalize_committed<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteReceiptFacts, RewriteFailure>>
        {
            Box::pin(async move {
                self.calls.lock().unwrap().push("finalize");
                self.finalization.clone()
            })
        }

        fn abort<'a>(
            &'a mut self,
            _reason: String,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteAbort, RewriteFailure>> {
            Box::pin(async move {
                self.calls.lock().unwrap().push("abort");
                if self.abort_fails {
                    Err("abort reply lost".into())
                } else {
                    Ok(RewriteAbort::KnownUncommitted)
                }
            })
        }
    }

    impl TableMaintenanceEffectPort for ReleaseRewritePort {
        fn reject_user_action_on_mv<'a>(
            &'a self,
            _target: &'a MaintenanceTarget,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Ok(()) })
        }

        fn execute_metadata<'a>(
            &'a self,
            _request: MaintenanceActionRequest,
        ) -> crate::product::MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>>
        {
            Box::pin(async move { unreachable!("release test never executes metadata") })
        }

        fn begin_rewrite<'a>(
            &'a self,
            _target: &'a MaintenanceTarget,
            _intent: RewriteIntent,
        ) -> crate::product::MaintenanceFuture<
            'a,
            Result<Box<dyn DistributedRewriteSession + 'a>, String>,
        > {
            Box::pin(async move {
                Ok(Box::new(ReleaseRewriteSession {
                    _content: self.content.lock().unwrap().take().expect("begin once"),
                    calls: self.calls.clone(),
                    noop: self.noop,
                    cohort_fails: self.cohort_fails,
                    abort_fails: self.abort_fails,
                    commit: self.commit.clone(),
                    finalization: self.finalization.clone(),
                })
                    as Box<dyn DistributedRewriteSession + 'a>)
            })
        }
    }

    #[tokio::test]
    async fn rewrite_terminal_paths_release_attempt_content() {
        let cases = [
            ("noop", None, vec!["plan"]),
            (
                "cohort failure",
                Some(MaintenanceJobState::KnownUncommitted),
                vec!["plan", "cohort", "abort"],
            ),
            (
                "cohort abort failure",
                Some(MaintenanceJobState::CommitUnknown),
                vec!["plan", "cohort", "abort"],
            ),
            (
                "commit error",
                Some(MaintenanceJobState::CommitUnknown),
                vec!["plan", "cohort", "commit"],
            ),
            (
                "connector finalization failure",
                Some(MaintenanceJobState::KnownCommittedFinalizationFailed),
                vec!["plan", "cohort", "commit"],
            ),
            (
                "finalize error",
                Some(MaintenanceJobState::KnownCommittedFinalizationFailed),
                vec!["plan", "cohort", "commit", "finalize"],
            ),
            (
                "receipt projection error",
                Some(MaintenanceJobState::KnownCommittedFinalizationFailed),
                vec!["plan", "cohort", "commit", "finalize"],
            ),
            (
                "committed",
                None,
                vec!["plan", "cohort", "commit", "finalize"],
            ),
            (
                "uncommitted",
                Some(MaintenanceJobState::KnownUncommitted),
                vec!["plan", "cohort", "commit", "abort"],
            ),
            (
                "uncommitted abort failure",
                Some(MaintenanceJobState::KnownUncommitted),
                vec!["plan", "cohort", "commit", "abort"],
            ),
            (
                "unknown",
                Some(MaintenanceJobState::CommitUnknown),
                vec!["plan", "cohort", "commit"],
            ),
        ];
        let product = TableMaintenanceProduct::default();
        for (name, expected_state, expected_calls) in cases {
            let content = Arc::new(());
            let weak = Arc::downgrade(&content);
            let port = ReleaseRewritePort {
                content: Mutex::new(Some(content)),
                calls: Arc::new(Mutex::new(Vec::new())),
                noop: name == "noop",
                cohort_fails: name.starts_with("cohort"),
                abort_fails: name.ends_with("abort failure"),
                commit: match name {
                    "commit error" => Err("commit reply lost".into()),
                    "connector finalization failure" => Ok(RewriteCommit::KnownCommitted {
                        effect: novarocks_coordination_types::ExecutionEffect::External,
                        finalization_failed: Some("connector finalize failed".into()),
                    }),
                    "uncommitted" | "uncommitted abort failure" => {
                        Ok(RewriteCommit::KnownUncommitted {
                            failure: "conflict".into(),
                        })
                    }
                    "unknown" => Ok(RewriteCommit::CommitUnknown {
                        failure: "receipt lost".into(),
                    }),
                    _ => Ok(RewriteCommit::KnownCommitted {
                        effect: novarocks_coordination_types::ExecutionEffect::External,
                        finalization_failed: None,
                    }),
                },
                finalization: if name == "finalize error" {
                    Err("projection unavailable".into())
                } else {
                    Ok(RewriteReceiptFacts {
                        input_data_files: if name == "receipt projection error" {
                            u64::MAX
                        } else {
                            1
                        },
                        ..RewriteReceiptFacts::default()
                    })
                },
            };
            assert!(weak.upgrade().is_some(), "{name}: fixture owns content");
            let result = product
                .execute_rewrite_terminal(
                    &port,
                    &target(),
                    RewriteIntent::Optimize {
                        file_size_threshold_bytes: 1,
                    },
                )
                .await;
            assert_eq!(
                result.as_ref().err().map(|error| error.state),
                expected_state,
                "{name}: terminal classification"
            );
            assert_eq!(*port.calls.lock().unwrap(), expected_calls, "{name}");
            assert!(port.content.lock().unwrap().is_none(), "{name}: began");
            assert!(
                weak.upgrade().is_none(),
                "{name}: terminal result and live port must release content"
            );
        }
    }

    struct CleanupPort {
        calls: std::sync::atomic::AtomicUsize,
        terminal: Result<MaintenanceActionOutcome, TerminalError>,
    }

    impl TableMaintenanceEffectPort for CleanupPort {
        fn reject_user_action_on_mv<'a>(
            &'a self,
            _: &'a MaintenanceTarget,
        ) -> MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async { Ok(()) })
        }

        fn execute_metadata(
            &self,
            _: MaintenanceActionRequest,
        ) -> MaintenanceFuture<'_, Result<MaintenanceActionOutcome, TerminalError>> {
            unreachable!("cleanup never executes metadata")
        }

        fn begin_rewrite<'a>(
            &'a self,
            _: &'a MaintenanceTarget,
            _: RewriteIntent,
        ) -> MaintenanceFuture<'a, Result<Box<dyn DistributedRewriteSession + 'a>, String>>
        {
            unreachable!("cleanup never starts rewrite")
        }

        fn execute_cleanup<'a>(
            &'a self,
            _: &'a MaintenanceTarget,
            _: i64,
        ) -> MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { self.terminal.clone() })
        }
    }

    #[tokio::test]
    async fn cleanup_preserves_the_governed_terminal_and_blocks_automatic_dispatch() {
        use novarocks_coordination_types::ExecutionEffect;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let product = TableMaintenanceProduct::default();
        let terminal = TerminalError::known_uncommitted("original cleanup refusal")
            .with_effect(ExecutionEffect::External);
        let effects = CleanupPort {
            calls: AtomicUsize::new(0),
            terminal: Err(terminal),
        };
        let request = MaintenanceActionRequest::RemoveOrphanFiles {
            target: target(),
            older_than_ms: 1,
        };
        assert!(
            product
                .execute_automatic_action(
                    &effects,
                    request.clone(),
                    MaintenanceEffectId::from_bytes([6; 16])
                )
                .await
                .is_err()
        );
        assert_eq!(effects.calls.load(Ordering::SeqCst), 0);

        let error = product
            .execute_user_action(&effects, request)
            .await
            .unwrap_err();
        assert_eq!(error.message, "original cleanup refusal");
        assert_eq!(error.effect, Some(ExecutionEffect::External));
        assert_eq!(effects.calls.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod async_metadata_tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct GatedMetadata {
        entered: AtomicBool,
        release: tokio::sync::Notify,
    }
    impl TableMaintenanceEffectPort for GatedMetadata {
        fn reject_user_action_on_mv<'a>(
            &'a self,
            _: &'a MaintenanceTarget,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Ok(()) })
        }
        fn execute_metadata<'a>(
            &'a self,
            _: MaintenanceActionRequest,
        ) -> crate::product::MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>>
        {
            Box::pin(async move {
                self.entered.store(true, Ordering::SeqCst);
                self.release.notified().await;
                Ok(MaintenanceActionOutcome::ExpireSnapshots {
                    deleted_data_files_count: None,
                    deleted_position_delete_files_count: None,
                    deleted_equality_delete_files_count: None,
                    deleted_manifest_files_count: None,
                    deleted_manifest_lists_count: None,
                    deleted_statistics_files_count: None,
                })
            })
        }
        fn begin_rewrite<'a>(
            &'a self,
            _: &'a MaintenanceTarget,
            _: RewriteIntent,
        ) -> crate::product::MaintenanceFuture<
            'a,
            Result<Box<dyn DistributedRewriteSession + 'a>, String>,
        > {
            Box::pin(async move { panic!("metadata cannot enter rewrite") })
        }
    }
    #[tokio::test]
    async fn original_product_keeps_target_activity_across_actual_metadata_wait() {
        let product = TableMaintenanceProduct::default();
        let target = MaintenanceTarget {
            catalog: "ice.main".into(),
            namespace: "db".into(),
            table: "orders".into(),
        };
        let port = Arc::new(GatedMetadata {
            entered: AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
        });
        let mut wait = Box::pin(product.execute_action(
            port.as_ref(),
            MaintenanceActionRequest::ExpireSnapshots {
                target: target.clone(),
                older_than_ms: Some(1),
                retain_last: None,
            },
        ));
        use std::future::Future;
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        assert!(port.entered.load(Ordering::SeqCst));
        assert!(
            product
                .acquire_activity(&target, MaintenanceActivityFamily::Metadata)
                .is_err()
        );
        port.release.notify_one();
        assert!(wait.await.is_ok());
        assert!(
            product
                .acquire_activity(&target, MaintenanceActivityFamily::Metadata)
                .is_ok()
        );
    }
    struct LateEffectSession {
        effect: novarocks_coordination_types::ExecutionEffect,
    }
    impl DistributedRewriteSession for LateEffectSession {
        fn plan_facts(&self) -> RewritePlanFacts {
            RewritePlanFacts {
                noop: false,
                cohort_count: 1,
                input_bytes: 1,
            }
        }
        fn execute_cohort<'a>(
            &'a mut self,
            _: usize,
        ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
            Box::pin(async move { Err(TerminalError::failed("original Task failure")) })
        }
        fn commit<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteCommit, RewriteFailure>> {
            Box::pin(async move { panic!("cohort failure cannot publish a second commit") })
        }
        fn finalize_committed<'a>(
            &'a mut self,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteReceiptFacts, RewriteFailure>>
        {
            Box::pin(async move { panic!("Task failure is not a necessary-finalization failure") })
        }
        fn abort<'a>(
            &'a mut self,
            _: String,
        ) -> crate::product::MaintenanceFuture<'a, Result<RewriteAbort, RewriteFailure>> {
            Box::pin(async move {
                Ok(RewriteAbort::KnownCommitted {
                    effect: self.effect,
                })
            })
        }
    }
    #[tokio::test]
    async fn late_actual_effect_keeps_original_task_cause_and_distinguishes_noop() {
        use novarocks_coordination_types::ExecutionEffect;
        for effect in [ExecutionEffect::External, ExecutionEffect::None] {
            let error = TableMaintenanceProduct::run_rewrite_session_terminal(Box::new(
                LateEffectSession { effect },
            ))
            .await
            .unwrap_err();
            assert_eq!(error.state, MaintenanceJobState::Failed);
            assert_eq!(error.message, "original Task failure");
            assert_eq!(error.effect, Some(effect));
        }
    }
}
