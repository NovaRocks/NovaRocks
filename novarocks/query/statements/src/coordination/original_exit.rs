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

//! Keep typed background results beside the sole execution exit observation.
use crate::session_control::{
    BackgroundActionResultGuard, StatementActionFailure, StatementActionSource,
};
pub(super) use novarocks_coordination::execution::OriginalLogicalExit;
use novarocks_coordination::execution::{
    self, BackgroundExit, LocalExecutionDisposition, LogicalExecutionExitView,
    LogicalOwnerFailureObservation, RemoteExecutionDisposition,
};
use novarocks_coordination_types::QueryExecutionError;
use std::{
    sync::Arc,
    task::{Context, Poll},
};

impl BackgroundExit for StatementActionSource {
    fn failed(&self) -> bool {
        self.failure().is_some()
    }
    fn actual_exit(&self) -> bool {
        self.background_actual_exit()
    }
    fn finish_after_bank_exit(self: Arc<Self>) {
        self.finish_background_after_bank_exit();
    }
}

pub struct LogicalExecutionExitObserver {
    original: execution::LogicalExecutionExitObserver,
    background: Option<Arc<StatementActionSource>>,
}

pub struct LogicalExecutionExitReceipt {
    original: execution::LogicalExecutionExitReceipt,
    background: Option<Arc<StatementActionSource>>,
}

impl LogicalExecutionExitObserver {
    pub(super) fn new(source: Arc<OriginalLogicalExit>) -> Self {
        Self {
            original: execution::LogicalExecutionExitObserver::new(source),
            background: None,
        }
    }
    pub(super) fn with_background(
        source: Arc<OriginalLogicalExit>,
        background: Arc<StatementActionSource>,
    ) -> Self {
        Self {
            original: execution::LogicalExecutionExitObserver::new(source),
            background: Some(background),
        }
    }
    pub fn poll_owner_failure(&mut self, cx: &mut Context<'_>) -> Option<QueryExecutionError> {
        self.original.poll_owner_failure(cx)
    }
    pub fn owner_failure_observation(&self) -> Option<LogicalOwnerFailureObservation> {
        self.original.owner_failure_observation()
    }
    pub fn background_result(&self) -> Option<BackgroundActionResultGuard<'_>> {
        self.background.as_ref()?.try_background_result()
    }
    pub fn background_failure(&self) -> Option<Arc<StatementActionFailure>> {
        self.background.as_ref()?.failure()
    }
    pub fn view(&self) -> Option<LogicalExecutionExitView<'_>> {
        self.original.view()
    }
    pub fn poll_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<LogicalExecutionExitReceipt, QueryExecutionError>> {
        self.original
            .poll_exit(cx)
            .map_ok(|original| LogicalExecutionExitReceipt {
                original,
                background: self.background.take(),
            })
    }
}

impl LogicalExecutionExitReceipt {
    pub fn poll_owner_failure(&mut self, cx: &mut Context<'_>) -> Option<QueryExecutionError> {
        self.original.poll_owner_failure(cx)
    }
    pub fn owner_failure_observation(&self) -> LogicalOwnerFailureObservation {
        self.original.owner_failure_observation()
    }
    pub fn background_result(&self) -> Option<BackgroundActionResultGuard<'_>> {
        self.background.as_ref()?.try_background_result()
    }
    pub fn background_failure(&self) -> Option<Arc<StatementActionFailure>> {
        self.background.as_ref()?.failure()
    }
    pub const fn local_disposition(&self) -> LocalExecutionDisposition {
        self.original.local_disposition()
    }
    pub const fn remote_disposition(&self) -> RemoteExecutionDisposition {
        self.original.remote_disposition()
    }
    pub fn view(&self) -> LogicalExecutionExitView<'_> {
        self.original.view()
    }
}
