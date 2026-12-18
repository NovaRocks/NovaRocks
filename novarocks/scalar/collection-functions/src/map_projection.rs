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
    FunctionIntrinsicRowError::MayRaise,
    FunctionVisibility::Public,
    KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl, Signature, TypeSpec, TypeStep,
        row::{
            Array, Map, MapView, Nested, NestedWriter, RowFailure, RowFunction, RowResult, RowWork,
        },
    },
};

use crate::Profile;

#[derive(Clone, Copy)]
enum Projection {
    Keys,
    Values,
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, part, step, variable) in [
        ("map_keys", Projection::Keys, TypeStep::Key, "K"),
        ("map_values", Projection::Values, TypeStep::Value, "V"),
    ] {
        let profile = Profile::new(name)?;
        let signature = Signature::new(
            vec![TypeSpec::Map(
                Box::new(TypeSpec::Any("K")),
                Box::new(TypeSpec::Any("V")),
            )],
            TypeSpec::List(Box::new(TypeSpec::Any(variable))),
        )
        .with_map_projection(step);
        profile.install(
            builder,
            Public,
            vec![profile.row(signature, MayRaise, part)],
        )?;
    }
    Ok(())
}

impl RowFunction for Projection {
    type Inputs = Map<Nested, Nested>;
    type Output = Array<Nested>;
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
        input: Option<MapView<'row, 'control, Nested, Nested>>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(map) = input else {
            return Ok(RowResult::Null);
        };
        out.check_append(map.len())?;
        let mut write = |position| {
            let (key, value) = map.get(position)?;
            out.element(|slot| {
                slot.copy_from(match self {
                    Self::Keys => key,
                    Self::Values => value,
                })
            })
        };
        if map.len() == 1 || map.project_in_input_order()? {
            for i in 0..map.len() {
                write(i)?;
            }
        } else if map.len() > 1 {
            work.with_scratch(
                map.len(),
                |index| index,
                |positions| {
                    // Unordered comparisons never swapped adjacent entries. A NaN
                    // therefore stays in place and no other key can cross it.
                    let mut start = 0;
                    for end in 0..=positions.len() {
                        if end == positions.len() || map.unordered_key(end)? {
                            if end - start > 1 {
                                work.stable_positions(
                                    &mut positions[start..end],
                                    |left, right| map.compare_keys(left, right),
                                )?;
                            }
                            start = end + 1;
                        }
                    }
                    for &position in positions.iter() {
                        write(position)?;
                    }
                    Ok(())
                },
            )?;
        }
        Ok(RowResult::Value(()))
    }
}
