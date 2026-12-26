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

//! Each TDigest batch query shares a forward interpolation cursor within one row.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl, ScalarFunctionFacts, ScalarPartialDefinition, Signature, TypeSpec,
        row::{
            Array, Double, NestedWriter, RowFailure, RowFunction, RowInputs, RowResult, RowWork,
            TDigest,
        },
    },
};

use super::overload;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let point = "value_at_quantile";
    let array = "values_at_quantiles";
    let quantiles = TypeSpec::List(Box::new(TypeSpec::Float64));
    for (name, description, implementation) in [
        (
            point,
            "Given an input q between [0, 1], find the value whose rank in the sorted sequence of the n values represented by the tdigest is qn.",
            overload(
                point,
                "tdigest",
                Signature::new(
                    vec![TypeSpec::TDigest, TypeSpec::Float64],
                    TypeSpec::Float64,
                ),
                FunctionIntrinsicRowError::MayRaise,
                AtQuantile,
            )?,
        ),
        (
            array,
            "For each input q between [0, 1], find the value whose rank in the sorted sequence of the n values represented by the tdigest is qn.",
            overload(
                array,
                "tdigest",
                Signature::new(vec![TypeSpec::TDigest, quantiles.clone()], quantiles),
                FunctionIntrinsicRowError::MayRaise,
                AtQuantiles,
            )?,
        ),
    ] {
        builder.register_partial_scalar(
            "digest-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: FunctionVisibility::Public,
                    description,
                },
                overloads: vec![implementation],
            },
        )?;
    }
    Ok(())
}

struct AtQuantile;

impl RowFunction for AtQuantile {
    type Inputs = (TDigest, Double);
    type Output = Double;
    digest_reader!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (digest, q): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let Some((bytes, q)) = digest.zip(q) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(work.tdigest_value_at(bytes, q)?))
    }
}

struct AtQuantiles;

impl RowFunction for AtQuantiles {
    type Inputs = (TDigest, Array<Double>);
    type Output = Array<Double>;
    digest_reader!();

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
        // Trino reads missing elements as zero. Keep the entire row together
        // for the ordering check, range check and shared interpolation pass.
        work.tdigest_values_at(bytes, qs.iter().map(|q| q.map(|v| v.unwrap_or(0.0))), |v| {
            out.element(|child| child.write(v))
        })?;
        Ok(RowResult::Value(()))
    }
}
