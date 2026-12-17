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

use super::*;
use novarocks_functions::authoring::row::{BigInt, Boolean, Decimal128, Number, Real, RowInputs};
use novarocks_scalar_types::{NumberClass, NumberRef};

#[derive(Clone, Copy)]
enum Predicate {
    Nan,
    Finite,
    Infinite,
}

impl Predicate {
    fn matches(self, class: NumberClass) -> bool {
        match self {
            Self::Nan => class == NumberClass::NaN,
            Self::Finite => class == NumberClass::Finite,
            Self::Infinite => matches!(
                class,
                NumberClass::NegativeInfinity | NumberClass::PositiveInfinity
            ),
        }
    }
}

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, predicate) in [
        ("is_nan", Predicate::Nan),
        ("is_finite", Predicate::Finite),
        ("is_infinite", Predicate::Infinite),
    ] {
        let profile = Profile::new(name)?;
        let overload = |ty, body| {
            profile.overload(
                vec![ty],
                TypeSpec::Boolean,
                FunctionIntrinsicRowError::NoRowError,
                body,
            )
        };
        let mut specializations = [
            overload(
                TypeSpec::Int64,
                RowKernelFactory::new(Classify::<BigInt>::new(predicate)),
            ),
            overload(
                TypeSpec::SqlDecimal,
                RowKernelFactory::new(Classify::<Decimal128>::new(predicate)),
            ),
        ];
        for item in &mut specializations {
            item.signature.omit_public_signature();
        }
        let mut overloads = Vec::from(specializations);
        if !matches!(predicate, Predicate::Infinite) {
            overloads.push(overload(
                TypeSpec::Float32,
                RowKernelFactory::new(Classify::<Real>::new(predicate)),
            ));
        }
        overloads.push(overload(
            TypeSpec::Float64,
            RowKernelFactory::new(Classify::<Double>::new(predicate)),
        ));
        overloads.push(overload(
            TypeSpec::Number,
            RowKernelFactory::new(Classify::<Number>::new(predicate)),
        ));
        profile.register(builder, FunctionVisibility::Public, overloads)?;
    }
    Ok(())
}

struct Classify<T>(Predicate, std::marker::PhantomData<fn() -> T>);
impl<T> Classify<T> {
    fn new(predicate: Predicate) -> Self {
        Self(predicate, std::marker::PhantomData)
    }
}

macro_rules! classify {
    ($input:ty, $class:expr) => {
        impl RowFunction for Classify<$input> {
            type Inputs = $input;
            type Output = Boolean;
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
                value: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<bool>, RowFailure> {
                Ok(match value {
                    None => RowResult::Null,
                    Some(value) => RowResult::Value(self.0.matches(($class)(value))),
                })
            }
        }
    };
}

fn float_class(x: f64) -> NumberClass {
    if x.is_nan() {
        NumberClass::NaN
    } else if x == f64::INFINITY {
        NumberClass::PositiveInfinity
    } else if x == f64::NEG_INFINITY {
        NumberClass::NegativeInfinity
    } else {
        NumberClass::Finite
    }
}

classify!(Number, NumberRef::class);
classify!(BigInt, |_| NumberClass::Finite);
classify!(Decimal128, |_| NumberClass::Finite);
classify!(Double, float_class);
classify!(Real, |v| float_class(f64::from(v)));
