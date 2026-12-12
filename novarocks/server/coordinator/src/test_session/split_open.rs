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

//! Hold one exact FE split opening under an independently granted test action.

use novarocks_connector_api::connector::read_stack::SchemaTableName;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_execution_types::QueryExecutionId;
use novarocks_failpoint::scope::{GrantHandle, ProcessBinding};
use novarocks_failpoint::target_binding::StatementWorkNomination;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(crate) struct SplitOpenControl(BTreeMap<String, Arc<SplitOpenGrant>>);

pub(crate) struct SplitOpenGrant {
    permission: GrantHandle,
    target: Parameters,
    table: SchemaTableName,
    claimed: AtomicBool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    action: String,
    token: String,
    catalog: String,
    namespace: String,
    table: String,
    barrier_directory: PathBuf,
}

impl SplitOpenControl {
    pub(crate) const DOMAIN: &'static str = "iceberg-manifest-pruning";

    pub(crate) fn from_grants(grants: Vec<GrantHandle>) -> Result<Option<Arc<Self>>, String> {
        if grants.is_empty() {
            return Ok(None);
        }
        let mut by_statement = BTreeMap::new();
        for permission in grants {
            let scope = permission.cancellation();
            let target: Parameters = serde_json::from_value(permission.parameters().clone())
                .map_err(|_| "Invalid Iceberg split-open grant parameters".to_owned())?;
            if permission.domain() != Self::DOMAIN
                || target.action != "hold-split-open"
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

    pub(crate) fn for_nomination(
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
    pub(crate) fn targets(&self, catalog: &str, table: &SchemaTableName) -> bool {
        self.target.catalog == catalog && &self.table == table
    }

    pub(crate) async fn before_open(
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
            novarocks_failpoint::observation_marker::ICEBERG_MANIFEST_SPLIT_OPEN,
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
