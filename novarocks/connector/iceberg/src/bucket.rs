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

//! Catalog-qualified Iceberg bucket scalar. Only the analyzer can select the hidden binding.
use crate::iceberg::spec::{Datum, PrimitiveLiteral, Transform};
use crate::iceberg::transform::create_transform_function;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionBundleContributor,
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelFailure, PureImplementationId, RowDataError,
    ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        row::{
            BigInt, BorrowedBytes, BorrowedText, Date, Decimal128, Integer, RowFailure,
            RowFunction, RowKernelFactory, RowResult, RowWork, SmallInt, Temporal, TinyInt,
            kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};
use novarocks_scalar_types::TemporalValue;

pub struct IcebergBucketFunctions;

impl FunctionBundleContributor for IcebergBucketFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        let implementation_id = PureImplementationId::try_new("iceberg.scalar/bucket/selected-v1")?;
        let overload = |input, body| ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(vec![input, TypeSpec::Int32], TypeSpec::Int32),
            effects: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: FunctionIntrinsicRowError::MayRaise,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::Strict,
                argument_control: ArgumentControl::OrderedNull,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
            implementation_id: implementation_id.clone(),
            result_type: Some(|arguments, _, _| {
                Ok(ScalarResultType::Declared {
                    nullable: arguments.iter().any(FunctionValueType::nullable),
                })
            }),
            static_row_error: None,
            preimage: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(body),
        };
        builder.register_partial_scalar(
            "iceberg",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: "__iceberg_bucket",
                    visibility: FunctionVisibility::Hidden,
                    description: "",
                },
                overloads: vec![
                    overload(TypeSpec::Int8, RowKernelFactory::new(Tiny)),
                    overload(TypeSpec::Int16, RowKernelFactory::new(Small)),
                    overload(TypeSpec::Int32, RowKernelFactory::new(Int)),
                    overload(TypeSpec::Int64, RowKernelFactory::new(Long)),
                    overload(TypeSpec::Date, RowKernelFactory::new(Day)),
                    overload(TypeSpec::SqlDecimal, RowKernelFactory::new(Decimal)),
                    overload(TypeSpec::Utf8, RowKernelFactory::new(Text)),
                    overload(TypeSpec::Binary, RowKernelFactory::new(Binary)),
                    overload(TypeSpec::Timestamp("p"), RowKernelFactory::new(Instant)),
                    overload(
                        TypeSpec::TimestampWithTimeZone("p"),
                        RowKernelFactory::new(Instant),
                    ),
                ],
            },
        )
    }
}

fn invalid(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        novarocks_functions::DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    ))
}

fn bucket(value: Datum, count: i32) -> Result<RowResult<i32>, RowFailure> {
    let result = create_transform_function(&Transform::Bucket(count as u32))
        .and_then(|transform| transform.transform_literal_result(&value))
        .map_err(|_| invalid("Invalid Iceberg bucket input"))?;
    match result.literal() {
        PrimitiveLiteral::Int(bucket) => Ok(RowResult::Value(*bucket)),
        _ => Err(invalid("Unexpected Iceberg bucket result")),
    }
}

// The transform hashes the minimal signed big-endian representation of a
// DECIMAL coefficient, including the sign byte. SQL supports all 38 digits.
fn decimal(value: i128) -> Datum {
    let bytes = value.to_be_bytes();
    let start = novarocks_iceberg_functions::minimal_twos_complement_start(&bytes);
    Datum::binary(bytes[start..].iter().copied())
}

macro_rules! input {
    ($body:ident,$input:ty,$native:ty,$value:ident,$datum:expr) => {
        struct $body;
        impl RowFunction for $body {
            type Inputs = ($input, Integer);
            type Output = Integer;
            type State = ();
            fn prepare(
                &self,
                _: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<(), KernelFailure> {
                Ok(())
            }
            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                args: (Option<$native>, Option<i32>),
                _: &mut (),
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<i32>, RowFailure> {
                let (Some($value), Some(count)) = args else {
                    return Ok(RowResult::Null);
                };
                if count <= 0 {
                    return Err(invalid("Invalid number of buckets: must be positive"));
                }
                bucket($datum, count)
            }
        }
    };
}

input!(Tiny, TinyInt, i8, v, Datum::long(v));
input!(Small, SmallInt, i16, v, Datum::long(v));
input!(Int, Integer, i32, v, Datum::long(v));
input!(Long, BigInt, i64, v, Datum::long(v));
input!(Day, Date, i32, v, Datum::date(v));
input!(Decimal, Decimal128, i128, v, decimal(v));
input!(Text, BorrowedText, &'batch str, v, Datum::string(v));
input!(
    Binary,
    BorrowedBytes,
    &'batch [u8],
    v,
    Datum::binary(v.iter().copied())
);
input!(
    Instant,
    Temporal,
    TemporalValue,
    v,
    match v {
        TemporalValue::Timestamp(value) => Datum::timestamp_micros(value.micros()),
        TemporalValue::TimestampWithTimeZone { instant, .. } =>
            Datum::timestamptz_micros(instant.micros()),
        _ => return Err(invalid("Expected an Iceberg timestamp")),
    }
);
