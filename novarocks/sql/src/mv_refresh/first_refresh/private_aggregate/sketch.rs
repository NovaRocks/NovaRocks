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

//! Complete private state author for a fixed BIGINT Trino sketch.
//! Public CREATE eligibility remains with the existing admission owner.

use super::*;
use crate::planning::mv_aggregate_layout::SqlMvAggregateSketchAccuracy;
use novarocks_functions::{
    AggregateMaintenanceEncoding, EngineFunctionCatalog, MvSketchKernel, ResolvedFunctionBinding,
};
use novarocks_type_contract::ValueLogicalType;

pub(super) const TRINO_APPROX_DISTINCT: &str = "builtin.aggregate/approx_distinct/v1";

pub(super) fn supports(call: &SqlMvAggregateStateCall) -> bool {
    call.ordinary.function.as_str() == TRINO_APPROX_DISTINCT
        && call.contract.admission() == AggregateMaintenanceAdmission::Supported
        && call.contract.input().is_some_and(|input| {
            input.data_type() == &DataType::Int64
                && input.logical_type() == ValueLogicalType::Physical
        })
        && match call.ordinary.overload.as_str() {
            "builtin.aggregate/approx_distinct/default-hll-v1" => call.sketch_accuracy.is_none(),
            "builtin.aggregate/approx_distinct/explicit-error-hll-v1" => {
                call.sketch_accuracy.is_some()
            }
            _ => false,
        }
        && matches!(call.contract.components(), [component]
        if component.role == AggregateMaintenanceRole::Sketch
            && component.value_type.data_type() == &DataType::BinaryView
            && !component.value_type.nullable()
            && matches!(component.encoding, AggregateMaintenanceEncoding::Sketch {
                hash_identity: "trino-xxhash64-type-recipe-v2",
                ..
            }))
}

pub(super) fn supports_append_layout(layout: &SqlMvAggregateStateTableLayout) -> bool {
    let [relation] = layout.relations.as_slice() else {
        return false;
    };
    let ([call], [key]) = (relation.calls.as_slice(), relation.group_keys.as_slice()) else {
        return false;
    };
    supports(call)
        && layout.state_columns.get(key.column).is_some_and(|column| {
            matches!(
                column.value_type.data_type(),
                DataType::Int32 | DataType::Int64
            ) && column.value_type.logical_type() == ValueLogicalType::Physical
        })
}

pub(super) fn input_witness(call: &SqlMvAggregateStateCall) -> Result<TypedExpr, SqlCompileError> {
    let value_type = call
        .contract
        .input()
        .ok_or_else(|| invalid("private sketch lacks its original input type"))?
        .with_nullable(true)
        .map_err(|error| invalid(error.to_string()))?;
    Ok(TypedExpr {
        value_type,
        kind: ExprKind::Literal(LiteralValue::Null),
    })
}

fn exact_accuracy(
    mut argument: &TypedExpr,
) -> Result<SqlMvAggregateSketchAccuracy, SqlCompileError> {
    let value_type = argument.value_type.clone();
    while let ExprKind::Nested(inner) = &argument.kind {
        argument = inner;
    }
    let ExprKind::Constant(value) = &argument.kind else {
        return Err(invalid(
            "private sketch lacks its original fixed DOUBLE argument",
        ));
    };
    SqlMvAggregateSketchAccuracy::try_new(value_type, value.clone()).map_err(invalid)
}

pub(super) fn verify_original_accuracy(
    call: &SqlMvAggregateStateCall,
    args: &[TypedExpr],
) -> Result<Option<FunctionArgument>, SqlCompileError> {
    let actual = match args {
        [_] => None,
        [_, accuracy] => Some(exact_accuracy(accuracy)?),
        _ => return Err(invalid("private sketch original argument width differs")),
    };
    if actual != call.sketch_accuracy {
        return Err(invalid(
            "private sketch accuracy differs from its rebound definition",
        ));
    }
    Ok(actual.map(|accuracy| FunctionArgument::Value {
        value_type: accuracy.value_type,
        constant: Some(accuracy.value),
    }))
}

pub(super) fn accuracy_expression(accuracy: &SqlMvAggregateSketchAccuracy) -> TypedExpr {
    TypedExpr {
        value_type: accuracy.value_type.clone(),
        kind: ExprKind::Constant(accuracy.value.clone()),
    }
}

pub(super) fn append_accuracy(call: &SqlMvAggregateStateCall, arguments: &mut Vec<TypedExpr>) {
    if let Some(accuracy) = &call.sketch_accuracy {
        arguments.push(accuracy_expression(accuracy));
    }
}

pub(super) fn bind(
    route: MvSketchKernel,
    call: &SqlMvAggregateStateCall,
    catalogue: &EngineFunctionCatalog,
    request: FunctionBindingRequest<'_>,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<ResolvedFunctionBinding, novarocks_functions::FunctionBindingError> {
    if !supports(call) {
        return Err(novarocks_functions::FunctionBindingError::NoMatchingOverload);
    }
    use novarocks_functions::FunctionBindingError;

    let accuracy = route.selected_accuracy(request)?;
    let observed = match accuracy {
        Some(FunctionArgument::Value {
            value_type,
            constant: Some(value),
        }) => Some(
            SqlMvAggregateSketchAccuracy::try_new(value_type.clone(), value.clone())
                .map_err(|error| FunctionBindingError::InvalidBinding(error.into()))?,
        ),
        None => None,
        _ => return Err(FunctionBindingError::NoMatchingOverload),
    };
    if observed != call.sketch_accuracy {
        return Err(FunctionBindingError::InvalidBinding(
            "private sketch caller lacks its exact original DOUBLE constant".into(),
        ));
    }
    route.bind(catalogue, &call.contract, request, overflow, control)
}

pub(super) fn finish(
    call: &SqlMvAggregateStateCall,
    payload: TypedExpr,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<TypedExpr, SqlCompileError> {
    let mut args = vec![payload, input_witness(call)?];
    append_accuracy(call, &mut args);
    let arguments = kernel_args(&args);
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: Some(call.contract.result()),
    };
    let route = MvSketchKernel::TrinoFinish;
    let selected = bind(
        route,
        call,
        installed.metadata(),
        request,
        overflow,
        control,
    )
    .map_err(SqlCompileError::from)?;
    scalar(selected, route.name(), args, overflow)
}
