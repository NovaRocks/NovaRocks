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

//! Shared inputs and checkpoint trace for selected function preparation.

use std::sync::{Arc, Mutex};

use arrow::datatypes::DataType;
use novarocks_functions::{
    CallEffectInput, FunctionArgument, FunctionBindingRequest, FunctionBindingSelection,
    FunctionKind, FunctionValueType, PureCallPreparation, ResolvedFunctionBinding,
    ScopedExpressionEffects,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
    ExpressionEffectContext, ExpressionUseId, PureCompileControl, SemanticParameters,
};

#[derive(Default)]
pub struct Control {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Mutex<Option<(usize, CompileControlError)>>,
}

impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let stop = self.stop.lock().unwrap().clone();
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = stop {
            assert!(at <= stop, "callback after original refusal");
        }
        trace.push((phase, units));
        match stop {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}

impl Control {
    pub fn reset(&self, stop: Option<(usize, CompileControlError)>) {
        self.trace.lock().unwrap().clear();
        *self.stop.lock().unwrap() = stop;
    }

    pub fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.trace.lock().unwrap().clone()
    }
}

pub fn context() -> ExpressionEffectContext {
    ExpressionEffectContext {
        use_id: ExpressionUseId::new(u32::MAX),
        region: EvaluationRegionId::new(7),
        demand: EvaluationDemand::Value,
    }
}

pub fn relation_context() -> novarocks_scalar_types::RelationEffectContext {
    novarocks_scalar_types::RelationEffectContext::call(
        novarocks_scalar_types::RelationCallId::new(7),
    )
}

pub fn arguments() -> [FunctionArgument; 1] {
    [FunctionArgument::Value {
        value_type: FunctionValueType::new(
            DataType::List(Arc::new(
                arrow::datatypes::Field::new("authored item", DataType::Int64, false)
                    .with_metadata(std::collections::HashMap::<String, String>::from([(
                        "original".into(),
                        "preserved".into(),
                    )])),
            )),
            true,
        ),
        constant: None,
    }]
}

pub fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        expected_result_type: None,
        logical_argument_count: arguments.len(),
    }
}

pub fn input<'a>(
    bound: &'a ResolvedFunctionBinding,
    selected: &'a FunctionBindingSelection,
    arguments: &'a [FunctionArgument],
    uses: &'a [Option<ExpressionUseId>],
    parameters: &'a SemanticParameters,
) -> CallEffectInput<'a> {
    let context = match bound.kind {
        FunctionKind::Scalar => novarocks_scalar_types::CallEffectContext::Expression(context()),
        FunctionKind::Aggregate | FunctionKind::Window | FunctionKind::Table => {
            novarocks_scalar_types::CallEffectContext::Relation(relation_context())
        }
    };
    CallEffectInput {
        context,
        argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(uses),
        function_id: &bound.function_id,
        kind: bound.kind,
        selected,
        request: request(arguments),
        environment: &[],
        parameters,
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        proof_scope: context.proof_scope(),
    }
}

pub fn options() -> PureCallPreparation {
    PureCallPreparation::Scalar {
        arguments: ScopedExpressionEffects::pure_value(context()),
    }
}
