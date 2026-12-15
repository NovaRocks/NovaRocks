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

use super::{Hidden, MayRaise, NoRowError, Profile, total};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelFailure,
    ScalarCallContract,
    authoring::{
        PureCompileControl, TypeSpec,
        row::{Boolean, LikePattern, RowFailure, RowFunction, RowResult, RowWork, Text, TextValue},
    },
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let not = Profile::new("__operator_not", "like-escape-profile-v1")?;
    not.install(
        builder,
        Hidden,
        vec![total(not.row(
            vec![TypeSpec::Boolean],
            TypeSpec::Boolean,
            NoRowError,
            Not,
        ))],
    )?;
    let like = Profile::new("__operator_like", "like-escape-profile-v1")?;
    like.install(
        builder,
        Hidden,
        vec![
            total(like.row(vec![TypeSpec::Utf8; 2], TypeSpec::Boolean, NoRowError, Like)),
            total(like.row(
                vec![TypeSpec::Utf8; 3],
                TypeSpec::Boolean,
                MayRaise,
                LikeEscape,
            )),
        ],
    )
}

struct Not;
impl RowFunction for Not {
    type Inputs = Boolean;
    type Output = Boolean;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<bool>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        Ok(RowResult::Value(!value.expect("strict input")))
    }
}

struct Like;
impl RowFunction for Like {
    type Inputs = (Text, LikePattern);
    type Output = Boolean;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, pattern): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let (Some(value), Some(pattern)) = (value, pattern) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(work.like_match(
            value.as_str()?,
            pattern.as_str()?,
            None,
        )?))
    }
}

struct LikeEscape;
impl RowFunction for LikeEscape {
    type Inputs = (Text, (LikePattern, Text));
    type Output = Boolean;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, (pattern, escape)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                Option<TextValue<'batch, 'row, 'control>>,
            ),
        ),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let (Some(value), Some(pattern), Some(escape)) = (value, pattern, escape) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(work.like_match(
            value.as_str()?,
            pattern.as_str()?,
            Some(escape.as_str()?),
        )?))
    }
}
