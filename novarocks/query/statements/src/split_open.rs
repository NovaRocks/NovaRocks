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

//! Hold one exact FE split source, before it opens or before its first batch,
//! under an independently granted test action.

use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadColumnHandle, ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit,
    ConnectorSplitBatch, ConnectorSplitSource, DynamicFilterTargets, SchemaTableName,
    SplitSourceProfile,
};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_dev_controls::scope::{GrantHandle, ProcessBinding};
use novarocks_dev_controls::target_binding::StatementWorkNomination;
use novarocks_execution_types::QueryExecutionId;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

pub struct SplitOpenControl(BTreeMap<String, Arc<SplitOpenGrant>>);

pub struct SplitOpenGrant {
    permission: GrantHandle,
    target: Parameters,
    table: SchemaTableName,
    claimed: AtomicBool,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
enum Hold {
    /// An attempt opens its sources before it starts, so no scan gets splits.
    #[serde(rename = "hold-split-open")]
    Open,
    /// The execution runs, and only this scan has no splits.
    #[serde(rename = "hold-first-split-batch")]
    FirstBatch,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    action: Hold,
    token: String,
    catalog: String,
    namespace: String,
    table: String,
    barrier_directory: PathBuf,
}

impl SplitOpenControl {
    pub const DOMAIN: &'static str = "iceberg-manifest-pruning";

    pub fn from_grants(grants: Vec<GrantHandle>) -> Result<Option<Arc<Self>>, String> {
        if grants.is_empty() {
            return Ok(None);
        }
        let mut by_statement = BTreeMap::new();
        for permission in grants {
            let scope = permission.cancellation();
            let target: Parameters = serde_json::from_value(permission.parameters().clone())
                .map_err(|_| "Invalid Iceberg split-open grant parameters".to_owned())?;
            if permission.domain() != Self::DOMAIN
                || target.token.is_empty()
                || target.catalog.is_empty()
                || !target.barrier_directory.is_absolute()
                || !matches!(scope.process(), ProcessBinding::Coordinator(_))
                || !scope.is_active()
            {
                return Err("Invalid Iceberg split-open grant".into());
            }
            let table = SchemaTableName::try_new(&target.namespace, &target.table)
                .map_err(|error| error.to_string())?;
            let token = target.token.clone();
            if by_statement
                .insert(
                    token,
                    Arc::new(SplitOpenGrant {
                        permission,
                        target,
                        table,
                        claimed: AtomicBool::new(false),
                    }),
                )
                .is_some()
            {
                return Err("Duplicate Iceberg split-open grant for one statement".into());
            }
        }
        Ok(Some(Arc::new(Self(by_statement))))
    }

    pub fn for_nomination(
        &self,
        nomination: &StatementWorkNomination,
    ) -> Option<Arc<SplitOpenGrant>> {
        let grant = self.0.get(&nomination.statement_run_token)?;
        let scope = grant.permission.cancellation();
        if scope.is_active()
            && scope.session_id() == nomination.target_session_id
            && scope.process()
                == ProcessBinding::Coordinator(nomination.coordinator_process().ok()?)
        {
            Some(Arc::clone(grant))
        } else {
            None
        }
    }
}

impl SplitOpenGrant {
    pub fn targets(&self, catalog: &str, table: &SchemaTableName) -> bool {
        self.target.catalog == catalog && &self.table == table
    }

    pub fn holds_open(&self) -> bool {
        self.target.action == Hold::Open
    }

    /// Withholds the first batch of an opened source. The scan stays open and
    /// can be closed at any time.
    pub fn hold_first_batch(
        self: Arc<Self>,
        source: Box<dyn ConnectorSplitSource>,
        runtime: tokio::runtime::Handle,
        context: ConnectorRequestContext,
        execution: QueryExecutionId,
        fragment_id: impl std::fmt::Display + Send + 'static,
        plan_node_id: i32,
    ) -> Box<dyn ConnectorSplitSource> {
        let hold = self.wait(context, execution, fragment_id, plan_node_id);
        Box::new(HeldSplitSource {
            source,
            runtime,
            hold: Some(Box::pin(hold)),
        })
    }

    /// Waits until the test removes the trigger.
    pub async fn wait(
        self: Arc<Self>,
        context: ConnectorRequestContext,
        execution: QueryExecutionId,
        fragment_id: impl std::fmt::Display,
        plan_node_id: i32,
    ) -> Result<(), ConnectorError> {
        let invalid =
            |message: String| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
        let scope = self.permission.cancellation();
        if !scope.is_active() || self.claimed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        context.check_active()?;
        let mut claim = self
            .permission
            .claim_once(scope.process())
            .map_err(|error| invalid(error.to_string()))?;
        let trigger = self
            .target
            .barrier_directory
            .join("iceberg-manifest-split-open.trigger");
        let expect = format!("token={}\n", self.target.token);
        let input = std::fs::read_to_string(&trigger).map_err(|error| {
            invalid(format!(
                "Read the selected Iceberg split-open trigger: {error}"
            ))
        })?;
        if input != expect {
            return Err(invalid(
                "Iceberg split-open trigger has a foreign token".into(),
            ));
        }
        claim
            .record_hit()
            .map_err(|error| invalid(error.to_string()))?;
        eprintln!(
            "{} token={} execution={}:{}:{} fragment_id={} plan_node_id={}",
            match self.target.action {
                Hold::Open => novarocks_observation_markers::ICEBERG_MANIFEST_SPLIT_OPEN,
                Hold::FirstBatch => novarocks_observation_markers::FIRST_SPLIT_BATCH_HELD,
            },
            self.target.token.escape_default(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            fragment_id,
            plan_node_id,
        );
        loop {
            context.check_active()?;
            match trigger.try_exists() {
                Ok(false) => return Ok(()),
                Ok(true) => {}
                Err(error) => {
                    return Err(invalid(format!(
                        "Check Iceberg split-open trigger: {error}"
                    )));
                }
            }
            tokio::select! {
                _ = scope.cancelled() => return Err(ConnectorError::new(
                    ConnectorErrorKind::Cancelled,
                    "Iceberg split-open role authorization ended",
                )),
                _ = tokio::time::sleep(Duration::from_millis(20)) => {},
            }
        }
    }
}

struct HeldSplitSource {
    source: Box<dyn ConnectorSplitSource>,
    runtime: tokio::runtime::Handle,
    hold: Option<BoxFuture<'static, Result<(), ConnectorError>>>,
}

impl ConnectorSplitSource for HeldSplitSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.source.profile_snapshot()
    }

    fn dynamic_filter_targets(&self) -> DynamicFilterTargets<ConnectorReadColumnHandle> {
        self.source.dynamic_filter_targets()
    }

    fn next_batch(
        &mut self,
        _: usize,
        _: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "a held split source can only be polled",
        ))
    }

    fn poll_next_batch(
        &mut self,
        context: &mut Context<'_>,
        max_size: usize,
        dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Poll<Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError>> {
        if let Some(hold) = &mut self.hold {
            // The caller polls outside a runtime, and the hold uses its timer.
            let _runtime = self.runtime.enter();
            let held = std::task::ready!(hold.as_mut().poll(context));
            self.hold = None;
            held?;
        }
        self.source
            .poll_next_batch(context, max_size, dynamic_filter)
    }

    fn is_finished(&self) -> bool {
        self.source.is_finished()
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.source.close()
    }

    fn poll_close(&mut self, context: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.source.poll_close(context)
    }
}
