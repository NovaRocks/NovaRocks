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

//! Exact table calls and dense argument validation.

use crate::kernel_control::{compile_failure, invalid};
use crate::kernel_input::validate_argument_carrier_observed;
use crate::{
    EvaluatedArgument, FunctionArgumentType, FunctionCallContract, FunctionResultType,
    KernelEvaluationControl, KernelFailure, Selection,
};
use arrow_array::ArrayRef;
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, CompilePhase, FunctionKind, FunctionValueType,
    PureCompileControl,
};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableCallContract(Arc<FunctionCallContract>);
impl TableCallContract {
    pub fn try_new(
        call: Arc<FunctionCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        if call.kind() != FunctionKind::Table
            || call.effects().argument_control != ArgumentControl::Table
            || !matches!(&call.selected().result_type, FunctionResultType::Relation(results) if !results.is_empty())
            || call.logical_argument_count() != call.selected().argument_types.len()
        {
            return Err(invalid(
                "table preparation requires its exact relation/control channels",
            ));
        }
        for channel in &call.selected().argument_types {
            if !matches!(channel, FunctionArgumentType::Value(_)) {
                return Err(invalid("table argument channel cannot be a lambda"));
            }
            work.step().map_err(compile_failure)?;
        }
        work.finish().map_err(compile_failure)?;
        Ok(Self(call))
    }
    pub fn call(&self) -> &Arc<FunctionCallContract> {
        &self.0
    }
    pub fn argument_types(&self) -> impl ExactSizeIterator<Item = &FunctionValueType> {
        self.0
            .selected()
            .argument_types
            .iter()
            .map(|argument| match argument {
                FunctionArgumentType::Value(value) => value,
                FunctionArgumentType::Lambda { .. }
                | FunctionArgumentType::CandidateGroup { .. } => {
                    unreachable!("checked table channels")
                }
            })
    }
    pub fn result_types(&self) -> &[FunctionValueType] {
        match &self.0.selected().result_type {
            FunctionResultType::Relation(results) => results,
            FunctionResultType::Scalar(_) => unreachable!("checked relation result"),
        }
    }
}

pub(crate) fn validate_arguments(
    contract: &TableCallContract,
    parents: usize,
    arguments: &[ArrayRef],
    control: &dyn KernelEvaluationControl,
) -> Result<(), KernelFailure> {
    control.checkpoint(0)?;
    if arguments.len() != contract.argument_types().len() {
        return Err(invalid(
            "table input differs from its selected argument channels",
        ));
    }
    for (argument, value_type) in arguments.iter().zip(contract.argument_types()) {
        validate_argument_carrier_observed(
            EvaluatedArgument::Column(argument),
            Selection::all(parents),
            value_type,
            control,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
