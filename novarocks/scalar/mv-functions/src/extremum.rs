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

//! Exact signed and append-only integral extremum witnesses.
use super::registration::MaintenanceScalar;
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    authoring::{CompileCheckpoints, FunctionDependency, ValueRelation, batch},
    *,
};
use novarocks_scalar_types::ValueKind;
use std::sync::Arc;

mod evaluation;
use evaluation::Apply;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use MvExtremumKernel::*;
    macro_rules! register {
        ($variant:ident, $delta:ident, $append:literal, $pattern:literal) => {{
            let ordinary = $variant.ordinary();
            MaintenanceScalar {
                name: $variant.name(),
                profile: "mv-integral-extremum-apply-v1",
                implementation: "selected-v1",
                signature: ValueRelation::Maintenance {
                    canonical: $pattern,
                    result: |types, work| result_type(types, &$delta, $append, work),
                    check_witness: None,
                },
                dependency: Some(FunctionDependency {
                    function: ordinary.function.clone(),
                    kind: FunctionKind::Aggregate,
                    overload: Some(ordinary.overload.clone()),
                    arguments: |request| {
                        request
                            .arguments
                            .get(..1)
                            .ok_or_else(|| invalid("MV extremum needs its source"))
                    },
                }),
                // Both impossible witnesses and unexpected retractions are
                // invariants. A legitimate uncovered group requests repair.
                invocation_data: false,
                body: batch(move |contract, request, deps, _| {
                    let [FunctionArgument::Value { value_type, .. }, ..] = request.arguments else {
                        return Err(invalid("MV extremum source is not a value"));
                    };
                    let result = value_type.with_nullable(true).map_err(type_failure)?;
                    let domain = AggregateMaintenanceContract::from_validated_binding(
                        &deps.get(0)?.binding,
                        &ordinary,
                        &request.arguments[..1],
                        &result,
                        false,
                        contract.decimal_overflow_policy(),
                    )
                    .map_err(|_| {
                        invalid("signed MV extremum recipe differs from the ordinary owner")
                    })?;
                    Ok(Apply {
                        domain,
                        append_only: $append,
                    })
                }),
            }
            .register(builder)?;
        }};
    }
    register!(
        MinApply,
        MIN_DELTA,
        false,
        "(T?,i64?,i64?,i64?,min_delta<T>,i64)->repair<T>"
    );
    register!(
        MaxApply,
        MAX_DELTA,
        false,
        "(T?,i64?,i64?,i64?,max_delta<T>,i64)->repair<T>"
    );
    register!(
        MinAppendApply,
        MIN_DELTA,
        true,
        "(T?,i64?,i64?,i64?,min_delta<T>,i64,i64)->state<T>"
    );
    register!(
        MaxAppendApply,
        MAX_DELTA,
        true,
        "(T?,i64?,i64?,i64?,max_delta<T>,i64,i64)->state<T>"
    );
    Ok(())
}

fn result_type(
    types: &[FunctionValueType],
    delta: &[(&str, Lane)],
    append: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    use FunctionBindingError::NoMatchingOverload as Mismatch;
    let [source, count, total, rows, receipt, new_rows, rest @ ..] = types else {
        return Err(Mismatch);
    };
    if !source.nullable()
        || !MvExtremumKernel::supports_signed_input(source)
        || ![count, total, rows]
            .into_iter()
            .all(|ty| physical(ty, &DataType::Int64, true))
        || !physical(new_rows, &DataType::Int64, false)
        || !(if append {
            matches!(rest,[r] if physical(r,&DataType::Int64,false))
        } else {
            rest.is_empty()
        })
        || !matches_row(receipt, source, delta, work)?
    {
        return Err(Mismatch);
    }
    work.flush()?;
    let result = if append { APPEND_APPLY } else { APPLY };
    let fields = result
        .iter()
        .map(|(name, lane)| Arc::new(Field::new(*name, lane.ty(source).clone(), lane.nullable())))
        .collect::<Vec<_>>();
    Ok(FunctionValueType::new(
        DataType::Struct(fields.into()),
        false,
    ))
}
#[derive(Clone, Copy)]
enum Lane {
    Value,
    Count,
    Flag,
}

const fn delta_fields(positive: &'static str, negative: &'static str) -> [(&'static str, Lane); 6] {
    [
        ("_inserted", Lane::Count),
        ("_retracted", Lane::Count),
        (positive, Lane::Value),
        ("_positive_count", Lane::Count),
        (negative, Lane::Value),
        ("_negative_count", Lane::Count),
    ]
}

const MIN_DELTA: [(&str, Lane); 6] = delta_fields("_positive_min", "_negative_min");
const MAX_DELTA: [(&str, Lane); 6] = delta_fields("_positive_max", "_negative_max");
const APPLY: &[(&str, Lane)] = &[
    ("_needs_repair", Lane::Flag),
    ("_value", Lane::Value),
    ("_multiplicity", Lane::Count),
    ("_non_nulls", Lane::Count),
];
const APPEND_APPLY: &[(&str, Lane)] = &[
    ("_value", Lane::Value),
    ("_multiplicity", Lane::Count),
    ("_non_nulls", Lane::Count),
];
impl Lane {
    fn ty(self, source: &FunctionValueType) -> &DataType {
        match self {
            Self::Value => source.data_type(),
            Self::Count => &DataType::Int64,
            Self::Flag => &DataType::Boolean,
        }
    }
    fn nullable(self) -> bool {
        matches!(self, Self::Value)
    }
}

fn physical(ty: &FunctionValueType, data: &DataType, nullable: bool) -> bool {
    ty.value_type().kind() == &ValueKind::Scalar(data.clone())
        && ty.data_type() == data
        && ty.nullable() == nullable
}
fn matches_row(
    row: &FunctionValueType,
    source: &FunctionValueType,
    shape: &[(&str, Lane)],
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    let (DataType::Struct(fields), ValueKind::Struct(semantic)) =
        (row.data_type(), row.value_type().kind())
    else {
        return Ok(false);
    };
    if row.nullable() || fields.len() != shape.len() || semantic.len() != shape.len() {
        return Ok(false);
    }
    for ((field, semantic), (name, lane)) in fields.iter().zip(semantic.iter()).zip(shape) {
        work.step()?;
        let data = lane.ty(source);
        if field.name() != *name
            || semantic.name() != *name
            || field.data_type() != data
            || field.is_nullable() != lane.nullable()
            || semantic.value_type().nullable() != lane.nullable()
            || !matches!(semantic.value_type().kind(), ValueKind::Scalar(ty) if ty == data)
        {
            return Ok(false);
        }
    }
    Ok(true)
}
