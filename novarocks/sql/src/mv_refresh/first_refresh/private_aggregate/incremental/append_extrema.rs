// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::compiler::SqlMvRelationOccurrenceId;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) enum AppendExtremum {
    Min,
    Max,
}

impl AppendExtremum {
    pub(super) fn for_call(call: &SqlMvAggregateStateCall) -> Option<Self> {
        if call.contract.kind() != AggregateMaintenanceKind::Witness
            || call.contract.admission() != AggregateMaintenanceAdmission::Supported
            || !call
                .contract
                .input()
                .is_some_and(MvExtremumKernel::supports_signed_input)
            || !matches!(call.contract.components(), [value, multiplicity, count]
                if value.role == AggregateMaintenanceRole::Extremum
                    && multiplicity.role == AggregateMaintenanceRole::ExtremumCount
                    && count.role == AggregateMaintenanceRole::NonNullCount)
        {
            return None;
        }
        match call.ordinary.function.as_str() {
            "builtin.aggregate/min/v1" => Some(Self::Min),
            "builtin.aggregate/max/v1" => Some(Self::Max),
            _ => None,
        }
    }

    pub(super) fn delta(self) -> MvExtremumKernel {
        match self {
            Self::Min => MvExtremumKernel::MinDelta,
            Self::Max => MvExtremumKernel::MaxDelta,
        }
    }

    pub(super) fn apply(self) -> MvExtremumKernel {
        match self {
            Self::Min => MvExtremumKernel::MinAppendApply,
            Self::Max => MvExtremumKernel::MaxAppendApply,
        }
    }
}

impl Author<'_> {
    pub(super) fn typed_extremum(
        &self,
        kernel: MvExtremumKernel,
        args: &[TypedExpr],
    ) -> Result<novarocks_functions::ResolvedFunctionBinding, SqlCompileError> {
        let arguments = self.arguments(args)?;
        kernel
            .bind(
                self.installed.metadata(),
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                self.control,
            )
            .map_err(SqlCompileError::from)
    }
}

pub(super) fn bind_exact_source(
    mut plan: &mut LogicalPlanNode,
    occurrence: SqlMvRelationOccurrenceId,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = novarocks_type_contract::CompileCheckpoints::try_new(
        control,
        novarocks_type_contract::CompilePhase::Validate,
    )?;
    loop {
        work.step()?;
        match &mut plan.kind {
            LogicalPlanKind::Scan(scan) => {
                let ScanSource::Sql(source) = &mut scan.table.source;
                if source
                    .mv_occurrence
                    .is_some_and(|bound| bound != occurrence)
                {
                    return Err(invalid(
                        "append-only aggregate lost the exact source occurrence",
                    ));
                }
                source.mv_occurrence = Some(occurrence);
                work.finish()?;
                return Ok(());
            }
            LogicalPlanKind::Project(_) | LogicalPlanKind::Filter(_) => {
                let [input] = plan.children.as_mut_slice() else {
                    return Err(invalid("append-only aggregate source changed arity"));
                };
                plan = input;
            }
            _ => {
                return Err(invalid(
                    "append-only aggregate requires a single original data scan",
                ));
            }
        }
    }
}
