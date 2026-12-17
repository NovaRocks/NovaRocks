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

use super::Profile;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl, ScalarResultType, TypeSpec,
        row::{
            Array, Double, FailureClass, FailureFact, FailureProjection, RowFailure, RowFunction,
            RowInputs, RowKernelFactory, RowResult, RowWork,
            kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};
use std::fmt;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, operation) in [
        ("euclidean_distance", Vector::Euclidean),
        ("dot_product", Vector::DotProduct),
        ("cosine_similarity", Vector::CosineSimilarity),
        ("cosine_distance", Vector::CosineDistance),
    ] {
        let profile = Profile::new(name)?;
        let mut overload = profile.overload(
            vec![TypeSpec::List(Box::new(TypeSpec::Float64)); 2],
            TypeSpec::Float64,
            FunctionIntrinsicRowError::MayRaise,
            RowKernelFactory::new(operation),
        );
        if matches!(operation, Vector::CosineSimilarity | Vector::CosineDistance) {
            // A NULL coordinate makes cosine NULL even for two required arrays.
            overload.result_type =
                Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true }));
        }
        profile.register(builder, FunctionVisibility::Public, vec![overload])?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Vector {
    Euclidean,
    DotProduct,
    CosineSimilarity,
    CosineDistance,
}

impl RowFunction for Vector {
    type Inputs = (Array<Double>, Array<Double>);
    type Output = Double;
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
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let Some((left, right)) = left.zip(right) else {
            return Ok(RowResult::Null);
        };
        if left.len() != right.len() {
            return Err(RowFailure::data(VectorError::Length));
        }
        let (mut sum, mut left_norm, mut right_norm) = (0.0, 0.0, 0.0);
        for (x, y) in left.iter().zip(right.iter()) {
            let (x, y) = (x?, y?);
            match self {
                Self::Euclidean => {
                    let diff = x.unwrap_or(0.0) - y.unwrap_or(0.0);
                    sum += diff * diff;
                }
                Self::DotProduct => {
                    // A missing coordinate still multiplies the other value, including infinity.
                    sum += x.unwrap_or(0.0) * y.unwrap_or(0.0);
                }
                Self::CosineSimilarity | Self::CosineDistance => {
                    let Some((x, y)) = x.zip(y) else {
                        return Ok(RowResult::Null);
                    };
                    sum += x * y;
                    left_norm += x * x;
                    right_norm += y * y;
                }
            }
        }
        match self {
            Self::Euclidean => Ok(RowResult::Value(sum.sqrt())),
            Self::DotProduct => Ok(RowResult::Value(sum)),
            Self::CosineSimilarity | Self::CosineDistance => {
                if left_norm == 0.0 || right_norm == 0.0 {
                    return Err(RowFailure::data(VectorError::ZeroMagnitude));
                }
                let similarity = sum / (left_norm * right_norm).sqrt();
                Ok(RowResult::Value(if matches!(self, Self::CosineDistance) {
                    1.0 - similarity
                } else {
                    similarity
                }))
            }
        }
    }
}

#[derive(Debug)]
enum VectorError {
    Length,
    ZeroMagnitude,
}
impl fmt::Display for VectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Length => "The arguments must have the same length",
            Self::ZeroMagnitude => "Vector magnitude cannot be zero",
        })
    }
}

impl std::error::Error for VectorError {}
impl FailureProjection for VectorError {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, INVALID_FUNCTION_ARGUMENT)
    }
}
