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

use super::CAUSES;
use crate::physical_binding_v2::{BindingCodecError, BindingProjectionLimits};
use novarocks_expression_types::BoundFunction;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionArgumentEvaluation, FunctionArgumentType,
    FunctionFailureBehavior, FunctionId, FunctionIntrinsicRowError, FunctionKind,
    FunctionOverloadId, FunctionValueType, FunctionVolatility, PureCompileControl,
};
use std::sync::Mutex;

pub const SOURCE: usize = 64 * 1024;

#[derive(Default)]
pub struct Control {
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Encode);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after primary refusal");
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}

pub fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 1024,
        max_type_references: 4096,
        max_request_bytes: 1024 * 1024,
        max_allocation_requests: 4096,
        max_coexisting_source_and_request_bytes: 2 * 1024 * 1024,
        max_work: 128 * 1024 * 1024,
    }
}

pub fn scalar(
    kind: FunctionKind,
    arguments: Vec<FunctionArgumentType>,
    result: FunctionValueType,
) -> BoundFunction {
    BoundFunction {
        function_id: FunctionId::try_new("builtin/test-signature/v1").unwrap(),
        overload: FunctionOverloadId::try_new("builtin/test-signature/exact-v1").unwrap(),
        kind,
        argument_types: novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
            arguments.into_boxed_slice(),
        ),
        result_type: result,

        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: FunctionIntrinsicRowError::NoRowError,
            semantic_parameters: Box::new([]),
        }),
    }
}

pub fn check_prefix<T>(call: impl Fn(&Control) -> Result<T, BindingCodecError>, success: bool) {
    let good = Control::default();
    assert_eq!(call(&good).is_ok(), success);
    let trace = good.trace.lock().unwrap().clone();
    for at in 0..trace.len() {
        for cause in CAUSES {
            let control = Control {
                trace: Mutex::new(Vec::new()),
                stop: Some((at, cause.clone())),
            };
            assert!(
                matches!(call(&control), Err(BindingCodecError::Control(actual)) if actual == cause),
                "refusal {at}: {cause:?}"
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}
