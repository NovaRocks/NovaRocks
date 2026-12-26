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

use super::{ComputationReadyToken, ExecutionOutput};
use novarocks_coordination_types::QueryExecutionError;
use novarocks_workload_control::{CancellationReason, WorkCancellationRequester};

/// Driver-owned control of a running logical execution.
pub trait ExecutionControl: Send + 'static {
    fn request_cancel(&self) -> Result<(), QueryExecutionError>;
}

impl ExecutionControl for WorkCancellationRequester {
    fn request_cancel(&self) -> Result<(), QueryExecutionError> {
        self.request(CancellationReason::Requested)
            .map_err(|error| {
                use novarocks_execution_types::failure::FailureProjection;
                QueryExecutionError::from_execution(
                    novarocks_coordination_types::ExecutionFailureInput::new(
                        error.failure_fact(),
                        novarocks_execution_types::SafeDetail::truncating(
                            "query workload control refused the cancellation request",
                        ),
                        novarocks_coordination_types::ExecutionFailureSite::Coordinator,
                    ),
                )
            })
    }
}

/// The accepted output before the statement attaches its own exit observer.
pub struct StartedOutput {
    control: Box<dyn ExecutionControl>,
    output: Option<ExecutionOutput>,
    ready: Option<ComputationReadyToken>,
}

impl StartedOutput {
    pub(crate) fn new(control: impl ExecutionControl, output: ExecutionOutput) -> Self {
        Self {
            control: Box::new(control),
            output: Some(output),
            ready: None,
        }
    }

    pub(crate) fn computation_ready(
        control: impl ExecutionControl,
        token: ComputationReadyToken,
    ) -> Self {
        Self {
            control: Box::new(control),
            output: None,
            ready: Some(token),
        }
    }

    /// Observes the accepted computation cut without granting publication rights.
    pub const fn ready_token(&self) -> Option<&ComputationReadyToken> {
        self.ready.as_ref()
    }

    pub fn request_cancel(&self) -> Result<(), QueryExecutionError> {
        self.control.request_cancel()
    }

    /// Transfers the single result consumer to the protocol/application owner.
    /// Cancellation remains available on this handle while that output is in
    /// use, and taking it twice cannot create another consumer.
    pub fn has_rows_output(&self) -> bool {
        matches!(self.output, Some(ExecutionOutput::Rows(_)))
    }
    pub fn take_output(&mut self) -> Option<ExecutionOutput> {
        self.output.take()
    }
}

#[cfg(any(test, feature = "test-support", novarocks_dev_controls))]
impl StartedOutput {
    pub fn for_test(control: impl ExecutionControl, output: ExecutionOutput) -> Self {
        Self::new(control, output)
    }
}

type Publish = Box<dyn FnOnce(Result<StartedOutput, QueryExecutionError>) + Send>;

/// Transfers the original reply to its statement synchronously, exactly once.
pub struct StartSink(Publish);
impl StartSink {
    pub fn new(
        publish: impl FnOnce(Result<StartedOutput, QueryExecutionError>) + Send + 'static,
    ) -> Self {
        Self(Box::new(publish))
    }
    pub(crate) fn send(self, result: Result<StartedOutput, QueryExecutionError>) {
        (self.0)(result)
    }
}
