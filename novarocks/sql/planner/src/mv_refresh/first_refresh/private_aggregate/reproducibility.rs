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

//! Proof inputs evaluated over the same rows as the original AVG call.

use super::*;
use crate::planner::payload::AggregateCall;
use novarocks_functions::{AggregateReproducibility, ResolvedFunctionBinding};

pub(super) fn is_proof_bound_bigint_average(call: &SqlMvAggregateStateCall) -> bool {
    call.ordinary.function.as_str() == "builtin.aggregate/avg/v1"
        && call.contract.admission()
            == AggregateMaintenanceAdmission::RequiresReproducibility(
                AggregateReproducibility::FloatingAverageOrder,
            )
        && call
            .contract
            .input()
            .is_some_and(|arg| arg.data_type() == &DataType::Int64)
        && stores_original_result(call)
}

pub(super) struct BigintAverageProof {
    pub(super) result: TypedExpr,
    pub(super) reductions: [(AggregateCall, OutputColumn); 2],
}

pub(super) fn prove_bigint_average(
    result: &OutputColumn,
    argument: TypedExpr,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<BigintAverageProof, SqlCompileError> {
    if argument.value_type.data_type() != &DataType::Int64 {
        return Err(invalid(
            "private AVG proof requires the exact original BIGINT argument",
        ));
    }
    let decimal = DataType::Decimal128(38, 0);
    let widened = TypedExpr {
        value_type: FunctionValueType::new(decimal.clone(), argument.value_type.nullable()),
        kind: ExprKind::Cast {
            cast_mode: None,
            expr: ast::AstBox::new(argument.clone()),
            target: decimal,
            decimal_overflow_policy: overflow,
        },
    };
    // Sum absolute values after widening, including BIGINT MIN. The largest
    // legal group has at most i64::MAX values with magnitude at most 2^63,
    // so this proof's DECIMAL(38,0) sum holds every legal input.
    let magnitude = vec![widened];
    let absolute = resolve(
        installed,
        "builtin.scalar/abs/v1",
        FunctionKind::Scalar,
        &magnitude,
        control,
    )?;
    let magnitude = scalar(absolute, "abs", magnitude, overflow)?;
    let count = reduction(
        installed,
        "count",
        "builtin.aggregate/count/v1",
        argument,
        factory,
        overflow,
        control,
    )?;
    let total = reduction(
        installed,
        "sum",
        "builtin.aggregate/sum/v1",
        magnitude,
        factory,
        overflow,
        control,
    )?;
    let args = vec![column(result), column(&count.1), column(&total.1)];
    let arguments = kernel_args(&args);
    let verifier = MvNumericKernel::AvgBigintProve
        .bind(
            installed.metadata(),
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
        .map_err(SqlCompileError::from)?;
    let verified = scalar(verifier, "__mv_avg_bigint_prove", args, overflow)?;
    if verified.value_type != result.value_type {
        return Err(invalid(
            "private AVG proof changed the original result declaration",
        ));
    }
    Ok(BigintAverageProof {
        result: verified,
        reductions: [count, total],
    })
}

fn resolve(
    installed: &PureEngineFunctionCatalog,
    id: &str,
    kind: FunctionKind,
    args: &[TypedExpr],
    control: &dyn PureCompileControl,
) -> Result<ResolvedFunctionBinding, SqlCompileError> {
    let arguments = kernel_args(args);
    installed
        .metadata()
        .resolve_bound_trusted_by_id(
            &FunctionId::try_new(id).map_err(|cause| invalid(cause.to_string()))?,
            kind,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
        .map_err(SqlCompileError::from)
}

fn reduction(
    installed: &PureEngineFunctionCatalog,
    name: &'static str,
    id: &'static str,
    argument: TypedExpr,
    factory: &mut ColumnRefFactory,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<(AggregateCall, OutputColumn), SqlCompileError> {
    let arguments = vec![argument];
    let resolved = resolve(installed, id, FunctionKind::Aggregate, &arguments, control)?;
    let value_type = function_result(&resolved)?;
    let output = OutputColumn {
        column_id: factory.create(None, name.to_owned(), value_type.clone()),
        name: name.to_owned(),
        value_type: value_type.clone(),
        is_internal: false,
    };
    let binding = SqlFunctionBinding::from_plan(
        PlanBindingAuthority::MvRefresh(super::super::BindingAuthority(())),
        resolved,
        overflow,
    );
    Ok((
        AggregateCall {
            name: name.to_owned(),
            distinct: false,
            result_type: value_type,
            output_column_id: output.column_id,
            source: AggregateArgumentSource::logical_update(arguments, Vec::new(), binding),
        },
        output,
    ))
}
