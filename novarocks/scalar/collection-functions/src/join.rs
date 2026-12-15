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

use crate::Profile;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::MayRaise,
    FunctionVisibility::Public,
    KernelFailure, ScalarCallContract,
    authoring::{
        NestedOperation, PureCompileControl, Signature, TypePath, TypeSpec, TypeStep,
        row::{
            Array, Nested, NestedArguments, RowFailure, RowFunction, RowInputs, RowOutput,
            RowResult, RowWork, Text,
        },
    },
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let profile = Profile::new("array_join", "array-join-profile-v1")?;
    let signature = |replacement| {
        let mut arguments = vec![TypeSpec::List(Box::new(TypeSpec::Any("T"))), TypeSpec::Utf8];
        if replacement {
            arguments.push(TypeSpec::Utf8);
        }
        Signature::new(arguments, TypeSpec::Utf8)
            .with_direct_array_input(0)
            .with_operation(
                TypePath::new(0, &[TypeStep::Element]),
                NestedOperation::CastToVarchar,
            )
    };
    profile.install(
        builder,
        Public,
        vec![
            profile.row(signature(false), MayRaise, Join),
            profile.row(signature(true), MayRaise, Join),
        ],
    )
}

struct Join;

impl RowFunction for Join {
    type Inputs = NestedArguments;
    type Output = Text;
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
        args: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(array), Some(delimiter)) = (
            args.get(0)?.read::<Array<Nested>>()?,
            args.get(1)?.read::<Text>()?,
        ) else {
            return Ok(RowResult::Null);
        };
        let replacement = if args.len() == 3 {
            let Some(value) = args.get(2)?.read::<Text>()? else {
                return Ok(RowResult::Null);
            };
            Some(value.as_str()?)
        } else {
            None
        };
        let delimiter = delimiter.as_str()?;
        let mut emitted = false;
        let mut emit = |part: &str| {
            if emitted {
                out.append(delimiter)?;
            }
            out.append(part)?;
            emitted = true;
            Ok(())
        };
        for item in array.iter() {
            if item?.with_text(&mut emit)?.is_none()
                && let Some(part) = replacement
            {
                emit(part)?;
            }
        }
        Ok(RowResult::Value(()))
    }
}
