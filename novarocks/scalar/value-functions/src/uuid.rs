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

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, KernelDiagnostic,
    KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
        PureCompileControl, ScalarImplementation, ScalarOverload, ScalarResultType, Signature,
        TypeSpec,
        row::{RowFailure, RowKernelFactory, RowResult, RowWork, StatefulRowFunction, Uuid},
    },
};
use rand::{
    RngCore, SeedableRng,
    rngs::{OsRng, StdRng},
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    super::register(
        builder,
        "uuid",
        FunctionVisibility::Public,
        vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(vec![], TypeSpec::Uuid),
            effects: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Volatile,
                instance_state: FunctionInstanceState::ScalarInstance,
                observable_effects: ObservableEffects {
                    rng_sampling: true,
                    ..ObservableEffects::NONE
                },
                ..super::effects(
                    FunctionNullBehavior::CalledOnNull,
                    FunctionIntrinsicRowError::NoRowError,
                )
            },
            implementation_id: PureImplementationId::try_new("builtin.scalar/uuid/selected-v2")?,
            support_version: "scalar-rows-profile-v1",
            // Keep the catalogue's nullable UUID declaration even though every
            // successful sample supplies all sixteen bytes.
            result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::stateful(Generate)),
        }],
    )
}

struct Generate;

impl StatefulRowFunction for Generate {
    type Inputs = ();
    type Output = Uuid;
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
    ) -> Result<RowResult<[u8; 16]>, RowFailure> {
        let rng = match instance {
            Some(rng) => rng,
            None => instance.insert(StdRng::from_rng(OsRng).map_err(|_| {
                KernelFailure::Operational(KernelDiagnostic::new(
                    "UUID entropy source could not initialize its instance",
                ))
            })?),
        };
        let mut bytes = [0; 16];
        rng.fill_bytes(&mut bytes);
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        Ok(RowResult::Value(bytes))
    }
}
