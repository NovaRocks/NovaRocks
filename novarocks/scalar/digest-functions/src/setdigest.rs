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

//! Scalar reads of the public SetDigest sample and embedded HyperLogLog.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl, ScalarFunctionFacts, ScalarPartialDefinition, Signature, TypeSpec,
        row::{
            BigInt, Double, Map, NestedWriter, RowFailure, RowFunction, RowInputs, RowResult,
            RowWork, SetDigest, SmallInt,
        },
    },
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Float64, Int16, Int64, SetDigest as Digest};

    add(
        builder,
        "cardinality",
        Signature::new(vec![Digest], Int64),
        Cardinality,
    )?;
    add(
        builder,
        "intersection_cardinality",
        Signature::new(vec![Digest, Digest], Int64),
        Intersection,
    )?;
    add(
        builder,
        "jaccard_index",
        Signature::new(vec![Digest, Digest], Float64),
        Jaccard,
    )?;
    add(
        builder,
        "hash_counts",
        Signature::new(
            vec![Digest],
            TypeSpec::Map(Box::new(Int64), Box::new(Int16)),
        ),
        HashCounts,
    )
}

fn add(
    builder: &mut EngineFunctionCatalogBuilder,
    name: &'static str,
    signature: Signature,
    body: impl RowFunction,
) -> Result<(), FunctionCatalogError> {
    builder.register_partial_scalar(
        "digest-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name,
                visibility: FunctionVisibility::Public,
                description: "",
            },
            overloads: vec![super::overload(
                name,
                "setdigest",
                signature,
                FunctionIntrinsicRowError::MayRaise,
                body,
            )?],
        },
    )
}

struct Cardinality;

impl RowFunction for Cardinality {
    type Inputs = SetDigest;
    type Output = BigInt;
    digest_reader!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        digest: Option<&'batch [u8]>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(bytes) = digest else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(work.setdigest_cardinality(bytes)?))
    }
}

struct Intersection;

impl RowFunction for Intersection {
    type Inputs = (SetDigest, SetDigest);
    type Output = BigInt;
    digest_reader!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some((a, b)) = left.zip(right) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(work.setdigest_intersection(a, b)?))
    }
}

struct Jaccard;

impl RowFunction for Jaccard {
    type Inputs = (SetDigest, SetDigest);
    type Output = Double;
    digest_reader!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let Some((a, b)) = left.zip(right) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(work.setdigest_jaccard(a, b)?))
    }
}

struct HashCounts;

impl RowFunction for HashCounts {
    type Inputs = SetDigest;
    type Output = Map<BigInt, SmallInt>;
    digest_reader!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        digest: Option<&'batch [u8]>,
        out: &mut NestedWriter<'row, 'control, Self::Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(bytes) = digest else {
            return Ok(RowResult::Null);
        };
        work.setdigest_hash_counts(bytes, |hash, count| {
            out.entry(|key, value| {
                key.write(hash)?;
                value.write(count)
            })
        })?;
        Ok(RowResult::Value(()))
    }
}
