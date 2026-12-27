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

//! Inspect the private projection from a launch error to the host refusal.

use super::*;
#[test]
fn opaque_result_open_failure_keeps_nominal_source_in_preparation_projection() {
    use novarocks_execution::runtime::task::io::{TaskIoError, TaskIoErrorKind, TaskIoOperation};
    use novarocks_execution::runtime::task::{
        LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
    };
    for (index, message) in [
        "Internal: same launch text",
        "Cancelled",
        "ResourceExhausted",
    ]
    .into_iter()
    .enumerate()
    {
        let task = identity(80_030 + index as i64, 1, 1);
        let source = TaskIoError::new(
            TaskIoOperation::ResultOpen,
            TaskIoErrorKind::Internal,
            message,
        );
        let error = LocalTaskLaunchError::from_failure(
            LocalTaskLaunchStage::BuildPipelines,
            LocalTaskLaunchErrorKind::PipelineBuild,
            ExecutionFailure::from_domain(source),
        );
        let refusal = super::super::preparation_failure_to_host(task, &error);
        assert_eq!(refusal.category(), TaskFailureCategory::Internal);
        let original = crate::execution_test_support::find_source::<TaskIoError>(&refusal)
            .expect("the original Root refusal survives the projection");
        assert_eq!(original.kind(), TaskIoErrorKind::Internal);
        assert_eq!(
            original.to_string(),
            format!("{} {}: {message}", original.operation(), original.kind())
        );
        assert!(!refusal.detail().as_str().contains(message));
        assert!(refusal.detail().as_str().contains("Unexpected failure"));
    }
}
