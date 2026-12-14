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

use std::marker::PhantomData;

use crate::Profile;
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    FunctionVolatility, KernelDiagnostic, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        FunctionInstanceState, PureCompileControl,
        TypeSpec::{Float64, Int8, Int16, Int32, Int64},
        row::{
            Double, Primitive, RowFailure, RowKernelFactory, RowResult, RowWork, ScalarPrimitive,
            StatefulRowFunction, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};
use rand::{
    Rng, SeedableRng,
    rngs::{OsRng, StdRng},
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for name in ["rand", "random"] {
        let profile = Profile::new(name, "rand-profile-v1")?;
        macro_rules! bounded {
            ($ty:ident,$arrow:ty) => {
                profile.overload(
                    vec![$ty],
                    $ty,
                    MayRaise,
                    RowKernelFactory::stateful(Bounded::<$arrow>(PhantomData)),
                )
            };
        }
        let mut overloads = vec![
            profile.overload(
                vec![],
                Float64,
                NoRowError,
                RowKernelFactory::stateful(UnitInterval),
            ),
            bounded!(Int8, Int8Type),
            bounded!(Int16, Int16Type),
            bounded!(Int32, Int32Type),
            bounded!(Int64, Int64Type),
        ];
        for overload in &mut overloads {
            overload.effects.value_stability = FunctionVolatility::Volatile;
            overload.effects.instance_state = FunctionInstanceState::ScalarInstance;
            overload.effects.observable_effects.rng_sampling = true;
        }
        profile.register(builder, Public, overloads)?;
    }
    Ok(())
}

fn sequence(state: &mut Option<StdRng>) -> Result<&mut StdRng, KernelFailure> {
    match state {
        Some(sequence) => Ok(sequence),
        None => Ok(state.insert(StdRng::from_rng(OsRng).map_err(|_| {
            KernelFailure::Operational(KernelDiagnostic::new(
                "RAND entropy source could not initialize its instance",
            ))
        })?)),
    }
}

struct UnitInterval;
impl StatefulRowFunction for UnitInterval {
    type Inputs = ();
    type Output = Double;
    type State = ();
    type Instance = Option<StdRng>;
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
        instance: &mut Self::Instance,
        _: (),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        Ok(RowResult::Value(sequence(instance)?.r#gen()))
    }
}

struct Bounded<T>(PhantomData<fn() -> T>);
impl<T: ScalarPrimitive> StatefulRowFunction for Bounded<T>
where
    T::Native: Into<i64> + TryFrom<i64>,
{
    type Inputs = Primitive<T>;
    type Output = Primitive<T>;
    type State = ();
    type Instance = Option<StdRng>;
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
        instance: &mut Self::Instance,
        bound: Option<T::Native>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<T::Native>, RowFailure> {
        let Some(upper) = bound.map(Into::<i64>::into) else {
            return Ok(RowResult::Null);
        };
        if upper <= 0 {
            return Err(RowFailure::Data(RowDataError::with_reason(
                0,
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                "Bound must be positive",
            )));
        }
        let sample = sequence(instance)?.gen_range(0..upper);
        Ok(RowResult::Value(T::Native::try_from(sample).map_err(
            |_| {
                KernelFailure::Internal(KernelDiagnostic::new(
                    "RAND sample is outside its checked result width",
                ))
            },
        )?))
    }
}
