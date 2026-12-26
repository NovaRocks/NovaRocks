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

//! Authored conversion scalar functions.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionArgumentType, FunctionBindingRequest,
    FunctionBundleContributor, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, KernelDiagnostic,
    KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        ArgumentControl, DataType, ExactPattern, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, ObservableEffects, PureCompileControl, ScalarFunctionFacts,
        ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
        row::{
            BorrowedBytes, Bytes, HyperLogLog, QDigestBigint, QDigestDouble, QDigestReal,
            RowFailure, RowFunction, RowInputs, RowKernelFactory, RowOutput, RowResult, RowWork,
            SetDigest, TDigest,
        },
    },
    date_shift::preimage,
    value_conversion::{Conversion, SketchDomain, VALUE_CONVERSION_NAME},
};

// Every concrete body has one strict input. Keep the checked source reader,
// destination writer and immutable state typed throughout the row loop.
macro_rules! unary {
    ($name:ident, $input:ty => $output:ty, $state:ty, |$contract:ident| $prepare:expr,
        |$value:ident, $bound:ident, $writer:ident, $work:ident| $body:expr) => {
        struct $name;

        impl RowFunction for $name {
            type Inputs = $input;
            type Output = $output;
            type State = $state;

            fn prepare(
                &self,
                $contract: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<Self::State, KernelFailure> {
                $prepare
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                $bound: &Self::State,
                input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                $writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
                $work: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let Some($value) = input else {
                    return Ok(RowResult::Null);
                };
                $body
            }
        }
    };
}

mod array_common;
mod decimal_float;
mod json_path;
mod largeint;
mod temporal;
mod temporal_assignment;

// Byte-preserving sketch conversions. TDigest input requires eager decoding.
macro_rules! sketch_cast {
    ($name:ident, $input:ty => $output:ty) => {
        unary!($name, $input => $output, (), |_contract| Ok(()),
        |bytes, _state, writer, _work| {
            writer.append(bytes)?;
            Ok(RowResult::Value(()))
        });
    };
}

fn invalid() -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(
        "conversion does not match its selected ports",
    ))
}

pub struct ConversionFunctions;

impl FunctionBundleContributor for ConversionFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        use Conversion::*;
        use FunctionIntrinsicRowError::{MayRaise, NoRowError};
        use ScalarImplementation::Row;
        let mut overloads = Vec::new();
        let mut add = |op: Conversion,
                       errors,
                       implementation|
         -> Result<(), FunctionCatalogError> {
            let signature = ExactPattern::Conversion(op);
            let decimal = matches!(
                op,
                Decimal128LargeInt | Decimal256LargeInt | LargeIntDecimal
            );
            let safe = matches!(
                op,
                TryTextJsonPath | TryBinaryToSketch(_) | TrySketchToBinary(_) | TrySetDigestToHll
            ) || op.temporal_mode().is_some_and(|(_, safe)| safe);
            overloads.push(ScalarOverload {
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                signature,
                effects: FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: errors,
                    failure_behavior: if safe {
                        FunctionFailureBehavior::ReturnsNull
                    } else {
                        FunctionFailureBehavior::Propagate
                    },
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects::NONE,
                    environment_dependencies: signature.dependencies().into(),
                },
                implementation_id: PureImplementationId::try_new(
                    "builtin.scalar/__value_domain_conversion/selected-v2",
                )?,
                result_type: None,
                static_row_error: if decimal {
                    Some(largeint::decimal_error)
                } else {
                    None
                },
                preimage: match op {
                    Temporal => Some(preimage::date),
                    TemporalWiden => Some(preimage::widen),
                    _ => None,
                },
                refine_effects: if decimal {
                    Some(largeint::refine_decimal)
                } else {
                    None
                },
                implementation,
            });
            Ok(())
        };

        // Preserve the original automatic resolution order.
        add(
            OpaqueBinary,
            NoRowError,
            Conversion::opaque_binary_implementation(),
        )?;
        add(SignedLargeInt, NoRowError, Row(largeint::signed()))?;
        add(BooleanLargeInt, NoRowError, Row(largeint::boolean()))?;
        add(Decimal128LargeInt, MayRaise, Row(largeint::decimal128()))?;
        add(Decimal256LargeInt, MayRaise, Row(largeint::decimal256()))?;
        add(Float32LargeInt, NoRowError, Row(largeint::real()))?;
        add(Float64LargeInt, NoRowError, Row(largeint::double()))?;
        add(LargeIntSigned, NoRowError, Row(largeint::narrow()))?;
        add(LargeIntDecimal, MayRaise, Row(largeint::decimal()))?;
        add(LargeIntFloat, NoRowError, Row(largeint::float()))?;
        add(LargeIntText, NoRowError, Row(largeint::render()))?;
        add(TextLargeInt, NoRowError, Row(largeint::parse()))?;
        add(NullLift, NoRowError, ScalarImplementation::strict_null())?;
        add(Temporal, MayRaise, Row(temporal::factory(false)))?;
        add(TemporalWiden, NoRowError, Row(temporal::widen()))?;
        add(TemporalZone, MayRaise, Row(temporal::factory(false)))?;
        add(TemporalClock, MayRaise, Row(temporal::factory(false)))?;

        add(TextJsonPath, MayRaise, Row(json_path::factory(false)))?;
        add(TryTextJsonPath, NoRowError, Row(json_path::factory(true)))?;

        // These purposes require an explicit selection by their caller.
        macro_rules! register_sketch {
            ($domain:ident) => {{
                sketch_cast!(FromBinary, BorrowedBytes => $domain);
                sketch_cast!(ToBinary, $domain => Bytes);
                let sketch = SketchDomain::$domain;
                for op in [BinaryToSketch(sketch), TryBinaryToSketch(sketch)] {
                    add(op, NoRowError, Row(RowKernelFactory::new(FromBinary)))?;
                }
                for op in [SketchToBinary(sketch), TrySketchToBinary(sketch)] {
                    add(op, NoRowError, Row(RowKernelFactory::new(ToBinary)))?;
                }
            }};
        }
        register_sketch!(HyperLogLog);
        register_sketch!(SetDigest);
        macro_rules! extract_hll {
            ($name:ident, $op:ident, $errors:ident, $safe:literal) => {{
                unary!($name, SetDigest => HyperLogLog, (), |_contract| Ok(()),
                |bytes, _state, writer, work| {
                    let Some(hll) = work.setdigest_hll(bytes, $safe)? else {
                        return Ok(RowResult::Null);
                    };
                    writer.append(hll)?;
                    Ok(RowResult::Value(()))
                });
                add($op, $errors, Row(RowKernelFactory::new($name)))?;
            }};
        }
        extract_hll!(ExtractHll, SetDigestToHll, MayRaise, false);
        extract_hll!(TryExtractHll, TrySetDigestToHll, NoRowError, true);
        register_sketch!(QDigestBigint);
        register_sketch!(QDigestReal);
        register_sketch!(QDigestDouble);

        macro_rules! tdigest_input {
            ($name:ident, $op:ident, $errors:ident, $safe:literal) => {{
                unary!($name, BorrowedBytes => TDigest, (), |_contract| Ok(()),
                |bytes, _state, writer, work| {
                    let Some(prefix) = work.tdigest_prefix(bytes, $safe)? else {
                        return Ok(RowResult::Null);
                    };
                    writer.append(prefix)?;
                    Ok(RowResult::Value(()))
                });
                add($op(SketchDomain::TDigest), $errors, Row(RowKernelFactory::new($name)))?;
            }};
        }
        tdigest_input!(ReadTDigest, BinaryToSketch, MayRaise, false);
        tdigest_input!(TryReadTDigest, TryBinaryToSketch, NoRowError, true);
        sketch_cast!(WriteTDigest, TDigest => Bytes);
        for op in [
            SketchToBinary(SketchDomain::TDigest),
            TrySketchToBinary(SketchDomain::TDigest),
        ] {
            add(op, NoRowError, Row(RowKernelFactory::new(WriteTDigest)))?;
        }
        for op in [TryTemporal, TryTemporalZone, TryTemporalClock] {
            add(op, NoRowError, Row(temporal::factory(true)))?;
        }
        add(
            ArrayCommon,
            MayRaise,
            Row(RowKernelFactory::recursive_conversion(
                array_common::ArrayCommon,
            )),
        )?;
        add(
            TemporalWriteAssignment,
            MayRaise,
            Row(RowKernelFactory::recursive_conversion(
                temporal_assignment::TemporalWriteAssignment,
            )),
        )?;
        add(
            OperatorDecimalFloat,
            NoRowError,
            Row(decimal_float::factory()),
        )?;
        builder.register_partial_scalar(
            "conversion-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: VALUE_CONVERSION_NAME,
                    visibility: FunctionVisibility::Hidden,
                    description: "",
                },
                overloads,
            },
        )
    }
}
