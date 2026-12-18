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

use arrow_schema::DataType;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionArgument, FunctionBindingError, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionValueType,
    authoring::{
        Signature, TypeSpec,
        fixed::{FixedRules, register_metadata},
    },
};
use novarocks_scalar_types::CompileCheckpoints;

use novarocks_functions::authoring::fixed::{CheckInputs, Nullability};

// The source itself must supply serialized state and a BIGINT scale.
// UNKNOWN and implicit widening cannot manufacture those channels.
fn check_state<const N: usize>(
    args: &[FunctionArgument],
    _: &[FunctionValueType],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    for ordinal in 0..N {
        work.step()?;
        if !matches!(
            source(args, ordinal),
            Some(DataType::Binary | DataType::LargeBinary)
        ) {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
    }
    Ok(())
}
fn source(args: &[FunctionArgument], ordinal: usize) -> Option<&DataType> {
    match args.get(ordinal)? {
        FunctionArgument::Value { value_type, .. } => Some(value_type.data_type()),
        _ => None,
    }
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use Nullability::{NonNull, Nullable};
    use TypeSpec::{Any, Binary, Boolean, Float64, Int64};
    let mut state = |name: &str, signatures: Vec<Signature>, nullable, check: CheckInputs| {
        register_metadata(
            builder,
            name,
            signatures,
            FixedRules {
                nullable,
                check: Some(check),
                ..Default::default()
            },
            FunctionIntrinsicRowError::MayRaise,
        )
    };
    for name in [
        "count_state_union",
        "count_distinct_state_union",
        "approx_count_distinct_state_union",
        "avg_state_union",
        "sum_state_union",
        "min_state_union",
        "max_state_union",
        "bool_or_state_union",
        "bool_and_state_union",
    ] {
        state(
            name,
            vec![Signature::new(vec![Binary, Binary], Binary)],
            NonNull,
            check_state::<2>,
        )?;
    }
    for name in [
        "count_state_visible",
        "count_distinct_state_visible",
        "approx_count_distinct_state_visible",
    ] {
        state(
            name,
            vec![Signature::new(vec![Binary], Int64)],
            NonNull,
            check_state::<1>,
        )?;
    }
    for name in [
        "min_state_visible",
        "max_state_visible",
        "sum_state_visible",
    ] {
        state(
            name,
            vec![
                Signature::new(vec![Binary], Int64),
                Signature::new(vec![Binary, Any("T")], Any("T")),
            ],
            Nullable,
            check_state::<1>,
        )?;
    }
    for name in ["bool_or_state_visible", "bool_and_state_visible"] {
        state(
            name,
            vec![Signature::new(vec![Binary], Boolean)],
            Nullable,
            check_state::<1>,
        )?;
    }
    state(
        "avg_state_visible",
        vec![
            Signature::new(vec![Binary, Binary], Float64),
            Signature::new(vec![Binary, Binary, Int64], Float64),
            Signature::new(vec![Binary, Binary, Int64, Any("T")], Any("T")),
        ],
        Nullable,
        |args, values, work| {
            work.step()?;
            if args.len() >= 3 && source(args, 2) != Some(&DataType::Int64) {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            check_state::<2>(args, values, work)
        },
    )?;
    state(
        "state_all_zero",
        vec![
            Signature::new(vec![Binary], Boolean),
            Signature::new(vec![Int64], Boolean),
        ],
        NonNull,
        |args, _, work| {
            work.step()?;
            matches!(
                source(args, 0),
                Some(DataType::Binary | DataType::LargeBinary | DataType::Int64)
            )
            .then_some(())
            .ok_or(FunctionBindingError::NoMatchingOverload)
        },
    )?;
    // Grouping columns are independent and may have different types.
    register_metadata(
        builder,
        "mv_group_row_id",
        [Signature::variadic(vec![TypeSpec::AnyType], TypeSpec::Utf8)],
        FixedRules {
            nullable: NonNull,
            check: Some(|args, _, _| {
                (!args.is_empty())
                    .then_some(())
                    .ok_or(FunctionBindingError::NoMatchingOverload)
            }),
            ..Default::default()
        },
        FunctionIntrinsicRowError::NoRowError,
    )
}
