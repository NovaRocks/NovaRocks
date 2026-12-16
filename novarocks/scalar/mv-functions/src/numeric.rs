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

//! Reversible numeric maintenance and exact repair evidence.
use super::registration::MaintenanceScalar;
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    authoring::{
        CompileCheckpoints, FunctionDependencies, FunctionDependency, ValueRelation, batch,
    },
    *,
};
use std::sync::Arc;

mod evaluation;
use evaluation::Numeric;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use MvNumericKernel::*;
    // The signature chooses the original domain. These functions cannot
    // compete with public aggregate overloads or use storage as a witness.
    macro_rules! register {
        ($variant:ident, $relation:literal) => {{
            let route = $variant;
            let dependency = route.ordinary().map(|ordinary| FunctionDependency {
                function: ordinary.function,
                kind: FunctionKind::Aggregate,
                overload: Some(ordinary.overload),
                arguments: |request| witness($variant, request),
            });
            MaintenanceScalar {
                name: route.name(),
                profile: "mv-numeric-finalize-v1",
                implementation: "selected-v1",
                signature: ValueRelation::Maintenance {
                    canonical: $relation,
                    result: |types, work| result_type($variant, types, work),
                    check_witness: None,
                },
                dependency,
                // The SUM finalizer forwards ordinary overflow. The distinct
                // receipt reports a contradictory count as Data. Other counts
                // are invariants. AVG proves the scale and accumulator range
                // before rounding or reports a reproducibility refusal.
                invocation_data: matches!(route, SumFinalize | DistinctRepairReceipt),
                body: batch(move |contract, request, deps, _| {
                    prepare(route, contract, request, deps)
                }),
            }
            .register(builder)?;
        }};
    }
    register!(SumFinalize, "(accumulator<T>,i64,i64,T)->sum<T>");
    register!(
        SumApply,
        "(accumulator<T>?,i64?,i64?,accumulator<T>,i64,i64,i64,T)->sum_state<T>"
    );
    register!(GroupCountApply, "(i64?,i64,i64)->i64");
    register!(CountApply, "(i64?,i64?,i64,i64,i64)->i64");
    register!(
        DistinctRepairReceipt,
        "(bool,i64,i64,i64?,i64?,i64?,i64?,i64?)->i64?"
    );
    register!(RepairRowsReceipt, "(bool,i64,i64,i64?,i64?,i64?)->i64?");
    register!(
        AvgDecimalFinalize,
        "(binary32,i64,i64,decimal<P,S>)->avg<P,S>"
    );
    register!(
        AvgDecimalApply,
        "(binary32?,i64?,i64?,binary32,i64,i64,i64,decimal<P,S>)->avg_state<P,S>"
    );
    register!(AvgBigintProve, "(f64?,i64,decimal<38,0>?)->f64?");
    register!(AvgBigintPrevious, "(bool,i64?,f64?)->f64?");
    register!(BoolAndFinalize, "(i64,i64,i64,bool)->bool?");
    register!(BoolOrFinalize, "(i64,i64,i64,bool)->bool?");
    register!(
        BoolApply,
        "(i64?,i64?,i64?,i64,i64,i64,i64,i64)->boolean_state"
    );
    Ok(())
}

fn witness(
    route: MvNumericKernel,
    request: FunctionBindingRequest<'_>,
) -> Result<&[FunctionArgument], KernelFailure> {
    use MvNumericKernel::*;
    match (route, request.arguments) {
        (
            SumFinalize | AvgDecimalFinalize | BoolAndFinalize | BoolOrFinalize,
            [_, _, _, witness],
        )
        | (SumApply | AvgDecimalApply, [_, _, _, _, _, _, _, witness]) => {
            Ok(std::slice::from_ref(witness))
        }
        _ => Err(invalid("MV numeric call has no ordinary aggregate witness")),
    }
}

fn prepare(
    route: MvNumericKernel,
    contract: &ScalarCallContract,
    request: FunctionBindingRequest<'_>,
    deps: &FunctionDependencies<'_>,
) -> Result<Numeric, KernelFailure> {
    let Some(ordinary) = route.ordinary() else {
        return Ok(Numeric {
            maintenance: None,
            route,
        });
    };
    let arguments = witness(route, request)?;
    let [FunctionArgument::Value { value_type, .. }] = arguments else {
        return Err(invalid("MV numeric witness is not a scalar"));
    };
    let result = match route {
        MvNumericKernel::SumApply | MvNumericKernel::AvgDecimalApply => sum_result(
            sum_input(route, value_type)
                .ok_or_else(|| invalid("MV transition lost its original input"))?,
        )?,
        _ => contract.result_type().clone(),
    };
    let maintenance = AggregateMaintenanceContract::from_validated_binding(
        &deps.get(0)?.binding,
        &ordinary,
        arguments,
        &result,
        false,
        contract.decimal_overflow_policy(),
    )
    .map_err(|_| invalid("MV numeric recipe differs from the exact ordinary aggregate"))?;
    let complete_count_proof = route == MvNumericKernel::AvgDecimalFinalize
        && maintenance.supports_complete_decimal_average_count_proof();
    if maintenance.admission() != AggregateMaintenanceAdmission::Supported && !complete_count_proof
    {
        return Err(invalid(
            "MV numeric recipe lacks original aggregate reproducibility",
        ));
    }
    Ok(Numeric {
        maintenance: Some(maintenance),
        route,
    })
}

fn sum_input(route: MvNumericKernel, witness: &FunctionValueType) -> Option<SumInput> {
    match route {
        MvNumericKernel::AvgDecimalFinalize => SumInput::average(witness, true),
        MvNumericKernel::AvgDecimalApply => SumInput::average(witness, false),
        _ => SumInput::for_type(witness),
    }
}

fn lanes(first: (&str, DataType), second: &str) -> FunctionValueType {
    let fields = [
        Arc::new(Field::new(first.0, first.1, false)),
        Arc::new(Field::new(second, DataType::Int64, false)),
    ];
    FunctionValueType::new(DataType::Struct(fields.into()), false)
}

fn result_type(
    route: MvNumericKernel,
    types: &[FunctionValueType],
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    use DataType::{Boolean, FixedSizeBinary, Float64, Int64};
    use FunctionBindingError::NoMatchingOverload as Mismatch;
    use MvNumericKernel::*;
    work.step()?;
    let counts = |nullable: usize| {
        types
            .iter()
            .enumerate()
            .all(|(i, ty)| physical(ty, &Int64, i < nullable))
    };
    match (route, types) {
        (SumFinalize | AvgDecimalFinalize, [acc, count, rows, witness]) => {
            let sum = sum_input(route, witness).ok_or(Mismatch)?;
            if !required_physical(acc, &FixedSizeBinary(sum.width()))
                || !required_physical(count, &Int64)
                || !required_physical(rows, &Int64)
            {
                return Err(Mismatch);
            }
            sum_result(sum).map_err(|_| Mismatch)
        }
        (BoolAndFinalize | BoolOrFinalize, [yes, no, rows, witness])
            if [yes, no, rows]
                .into_iter()
                .all(|value| required_physical(value, &Int64))
                && physical(witness, &Boolean, witness.nullable()) =>
        {
            Ok(FunctionValueType::new(Boolean, true))
        }
        (AvgBigintPrevious, [global, rows, previous])
            if required_physical(global, &Boolean)
                && physical(rows, &Int64, true)
                && physical(previous, &Float64, true) =>
        {
            Ok(FunctionValueType::new(Float64, true))
        }
        (AvgBigintProve, [value, count, sum])
            if physical(value, &Float64, true)
                && required_physical(count, &Int64)
                && physical(sum, &DataType::Decimal128(38, 0), true) =>
        {
            Ok(FunctionValueType::new(Float64, true))
        }
        (
            SumApply | AvgDecimalApply,
            [
                old,
                count,
                rows,
                delta,
                inserted,
                retracted,
                new_rows,
                witness,
            ],
        ) => {
            let wide = FixedSizeBinary(sum_input(route, witness).ok_or(Mismatch)?.width());
            if !physical(old, &wide, true)
                || !physical(count, &Int64, true)
                || !physical(rows, &Int64, true)
                || !required_physical(delta, &wide)
                || ![inserted, retracted, new_rows]
                    .into_iter()
                    .all(|value| required_physical(value, &Int64))
            {
                return Err(Mismatch);
            }
            Ok(lanes(("_sum", wide), "_non_nulls"))
        }
        (GroupCountApply, [_, _, _]) if counts(1) => Ok(FunctionValueType::new(Int64, false)),
        (CountApply, [_, _, _, _, _]) if counts(2) => Ok(FunctionValueType::new(Int64, false)),
        (DistinctRepairReceipt, [global, _, _, _, _, _, _, _])
        | (RepairRowsReceipt, [global, _, _, _, _, _])
            if required_physical(global, &Boolean)
                && types
                    .iter()
                    .enumerate()
                    .skip(1)
                    .all(|(i, ty)| physical(ty, &Int64, i >= 3)) =>
        {
            Ok(FunctionValueType::new(Int64, true))
        }
        (BoolApply, [_, _, _, _, _, _, _, _]) if counts(3) => {
            Ok(lanes(("_true_count", Int64), "_false_count"))
        }
        _ => Err(Mismatch),
    }
}
#[derive(Clone, Copy)]
enum SumInput {
    Integer,
    LargeInt,
    Decimal(i8),
    DecimalAverage { precision: u8, scale: i8 },
}

impl SumInput {
    fn average(ty: &FunctionValueType, complete_count_proof: bool) -> Option<Self> {
        if ty.logical_type() != ValueLogicalType::Physical {
            return None;
        }
        let DataType::Decimal128(precision, input_scale) = ty.data_type() else {
            return None;
        };
        let DataType::Decimal128(output_precision, output_scale) =
            novarocks_scalar_types::canonical_agg_decimal_type("avg", ty.data_type())?
        else {
            return None;
        };
        decimal_average_exact_for_count(
            *precision,
            *input_scale,
            output_scale,
            if complete_count_proof { 1 } else { i64::MAX },
        )
        .then_some(Self::DecimalAverage {
            precision: output_precision,
            scale: output_scale,
        })
    }

    fn for_type(ty: &FunctionValueType) -> Option<Self> {
        Some(match (ty.logical_type(), ty.data_type()) {
            (
                ValueLogicalType::Physical,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) => Self::Integer,
            (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)) => Self::LargeInt,
            (ValueLogicalType::Physical, DataType::Decimal128(_, scale)) => Self::Decimal(*scale),
            _ => return None,
        })
    }
    fn width(self) -> i32 {
        match self {
            Self::Integer => 16,
            Self::LargeInt | Self::Decimal(_) | Self::DecimalAverage { .. } => 32,
        }
    }
    fn result(self) -> (DataType, ValueLogicalType) {
        match self {
            Self::Integer => (DataType::Int64, ValueLogicalType::Physical),
            Self::LargeInt => (DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt),
            Self::Decimal(scale) => (DataType::Decimal128(38, scale), ValueLogicalType::Physical),
            Self::DecimalAverage { precision, scale } => (
                DataType::Decimal128(precision, scale),
                ValueLogicalType::Physical,
            ),
        }
    }
}
fn sum_result(sum: SumInput) -> Result<FunctionValueType, KernelFailure> {
    let (data, logical) = sum.result();
    FunctionValueType::try_with_logical_type(data, true, logical).map_err(type_failure)
}

fn required_physical(typed: &FunctionValueType, data: &DataType) -> bool {
    physical(typed, data, false)
}

fn physical(typed: &FunctionValueType, data: &DataType, nullable: bool) -> bool {
    typed.data_type() == data
        && typed.logical_type() == ValueLogicalType::Physical
        && typed.value_type().temporal().is_none()
        && typed.nullable() == nullable
}
