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

//! Scalar operations on the three declared QDigest domains.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionPublicSignature, FunctionVisibility, FunctionVolatility,
    KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl, ScalarFunctionFacts, ScalarPartialDefinition, ScalarResultType,
        Signature, TypeSpec,
        row::{
            Array, BigInt, Double, NestedWriter, QDigestBigint, QDigestDouble, QDigestReal, Real,
            RowFailure, RowFunction, RowInputs, RowResult, RowWork,
        },
    },
    public_qdigest::{
        double_from_sortable, double_to_sortable, real_from_sortable, real_to_sortable,
    },
};

use super::overload;

const INVERSE_DESCRIPTION: &str = "Given an input x between min/max values of qdigest, find which quantile is represented by that value";

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let mut point = Vec::new();
    let mut array = Vec::new();
    let mut inverse = Vec::new();
    macro_rules! domain {
        ($digest:ident, $value:ident, $name:literal) => {{
            let digest = TypeSpec::$digest;
            let value = TypeSpec::$value;
            point.push(overload(
                "value_at_quantile",
                "qdigest",
                Signature::new(vec![digest.clone(), TypeSpec::Float64], value.clone()),
                FunctionIntrinsicRowError::MayRaise,
                AtQuantile($digest),
            )?);
            array.push(overload(
                "values_at_quantiles",
                "qdigest",
                Signature::new(
                    vec![digest.clone(), TypeSpec::List(Box::new(TypeSpec::Float64))],
                    TypeSpec::List(Box::new(value.clone())),
                ),
                FunctionIntrinsicRowError::MayRaise,
                AtQuantiles($digest),
            )?);

            // The declared function is deterministic in Trino's SHOW output.
            // Reading an imported decay landmark still requires a fresh host
            // clock at execution, including for identical consecutive rows.
            let mut signature = Signature::new(vec![digest, value], TypeSpec::Float64);
            let mut form = FunctionPublicSignature::new(
                concat!("qdigest(", $name, "), ", $name),
                "double",
                INVERSE_DESCRIPTION,
            );
            form.deterministic = Some(true);
            signature.set_public_forms(vec![form]);
            let mut rank = overload(
                "quantile_at_value",
                "qdigest",
                signature,
                FunctionIntrinsicRowError::MayRaise,
                AtValue($digest),
            )?;
            rank.effects.value_stability = FunctionVolatility::Volatile;
            rank.result_type = Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true }));
            inverse.push(rank);
        }};
    }
    domain!(QDigestBigint, Int64, "bigint");
    domain!(QDigestReal, Float32, "real");
    domain!(QDigestDouble, Float64, "double");
    for (name, description, overloads) in [
        (
            "value_at_quantile",
            "Given an input q between [0, 1], find the value whose rank in the sorted sequence of the n values represented by the qdigest is qn.",
            point,
        ),
        (
            "values_at_quantiles",
            "For each input q between [0, 1], find the value whose rank in the sorted sequence of the n values represented by the qdigest is qn.",
            array,
        ),
        ("quantile_at_value", INVERSE_DESCRIPTION, inverse),
    ] {
        builder.register_partial_scalar(
            "digest-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: FunctionVisibility::Public,
                    description,
                },
                overloads,
            },
        )?;
    }
    Ok(())
}

struct AtQuantile<D>(D);
struct AtQuantiles<D>(D);
struct AtValue<D>(D);

macro_rules! reader {
    () => {
        type State = ();
        const REQUIRES_SCRATCH_HOST: bool = true;

        fn prepare(
            &self,
            _: &ScalarCallContract,
            _: FunctionBindingRequest<'_>,
            _: &dyn PureCompileControl,
        ) -> Result<(), KernelFailure> {
            Ok(())
        }
    };
}

macro_rules! queries {
    ($digest:ident, $value:ident, $native:ty, $decode:path, $encode:path) => {
        impl RowFunction for AtQuantile<$digest> {
            type Inputs = ($digest, Double);
            type Output = $value;
            reader!();

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                (digest, q): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<$native>, RowFailure> {
                let Some((bytes, q)) = digest.zip(q) else {
                    return Ok(RowResult::Null);
                };
                Ok(RowResult::Value($decode(
                    work.read_qdigest(bytes)?.value_at(q)?,
                )))
            }
        }

        impl RowFunction for AtQuantiles<$digest> {
            type Inputs = ($digest, Array<Double>);
            type Output = Array<$value>;
            reader!();

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                (digest, qs): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                out: &mut NestedWriter<'row, 'control, Self::Output>,
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<()>, RowFailure> {
                let Some((bytes, qs)) = digest.zip(qs) else {
                    return Ok(RowResult::Null);
                };
                let digest = work.read_qdigest(bytes)?;
                // Preserve order and duplicates. Trino reads an absent entry
                // as q=0. A later error rolls back this row's child writes.
                for q in qs.iter() {
                    let value = $decode(digest.value_at(q?.unwrap_or(0.0))?);
                    out.element(|child| child.write(value))?;
                }
                Ok(RowResult::Value(()))
            }
        }

        impl RowFunction for AtValue<$digest> {
            type Inputs = ($digest, $value);
            type Output = Double;
            reader!();

            fn permits_selected_row_reuse(&self, _: &()) -> bool {
                false
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                (digest, value): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<f64>, RowFailure> {
                let Some((bytes, value)) = digest.zip(value) else {
                    return Ok(RowResult::Null);
                };
                Ok(
                    match work.read_qdigest(bytes)?.quantile_at($encode(value))? {
                        Some(q) => RowResult::Value(q),
                        None => RowResult::Null,
                    },
                )
            }
        }
    };
}

queries!(
    QDigestBigint,
    BigInt,
    i64,
    std::convert::identity,
    std::convert::identity
);
queries!(QDigestReal, Real, f32, real_from_sortable, real_to_sortable);
queries!(
    QDigestDouble,
    Double,
    f64,
    double_from_sortable,
    double_to_sortable
);
