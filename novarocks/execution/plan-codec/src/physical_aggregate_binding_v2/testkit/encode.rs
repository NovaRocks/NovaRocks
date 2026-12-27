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

use crate::physical_binding_v2::BindingProjectionLimits;
use arrow::datatypes::DataType;
use novarocks_expression_types::BoundFunction;
use novarocks_physical_plan::{AggregateBinding, AggregatePhase};
use novarocks_scalar_types::{
    AggregateStateFormatId, CompileControlError, CompilePhase, FunctionArgumentEvaluation,
    FunctionArgumentType, FunctionFailureBehavior, FunctionId, FunctionIntrinsicRowError,
    FunctionKind, FunctionOverloadId, FunctionValueType, FunctionVolatility, PureCompileControl,
};
use std::sync::Mutex;

pub const SOURCE: usize = 65536;

#[derive(Default)]
pub struct Control {
    pub trace: Mutex<Vec<u32>>,
    pub stop: Option<(usize, CompileControlError)>,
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
        trace.push(units);
        match self.stop.clone() {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}

pub fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 1024,
        max_type_references: 1024,
        max_request_bytes: 1 << 20,
        max_allocation_requests: 2048,
        max_coexisting_source_and_request_bytes: 1 << 21,
        max_work: 1 << 30,
    }
}

pub fn function(value: &FunctionValueType) -> BoundFunction {
    BoundFunction {
        function_id: FunctionId::try_new("test.aggregate/full-signature").unwrap(),
        overload: FunctionOverloadId::try_new("test.aggregate/full-signature/one").unwrap(),
        kind: FunctionKind::Aggregate,
        argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
            FunctionArgumentType::Value(value.clone()),
        ])),
        result_type: value.clone(),

        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
            semantic_parameters: Box::default(),
        }),
    }
}

pub fn aggregate(
    function: &BoundFunction,
    intermediate: &FunctionValueType,
    phase: AggregatePhase,
) -> AggregateBinding {
    AggregateBinding {
        function: function.clone(),
        phase,
        logical_argument_count: 1,
        merge_state: Some(novarocks_physical_plan::AggregateMergeBinding {
            state_interpretation: None,
            intermediate_type: intermediate.clone(),
            state_argument_contract:
                novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
            state_format: AggregateStateFormatId::try_new("test/state-identity-v1").unwrap(),
        }),
    }
}

pub fn values() -> [(u32, FunctionValueType); 2] {
    [
        (0, FunctionValueType::new(DataType::Int64, true)),
        (u32::MAX, FunctionValueType::new(DataType::Binary, false)),
    ]
}
