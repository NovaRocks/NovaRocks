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

use std::cmp::Ordering;

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::NoRowError,
    FunctionVisibility::Public,
    KernelFailure, ScalarCallContract,
    authoring::{
        NestedOperation, PureCompileControl, ScalarResultType, Signature, TypePath, TypeSpec,
        TypeStep,
        row::{
            Array, ArrayView, ExtremaDirection, Nested, NestedWriter, RowFailure, RowFunction,
            RowResult, RowWork,
        },
    },
    builtin::collection_lambda,
};

use crate::Profile;

const ITEM: TypePath = TypePath::new(0, &[TypeStep::Element]);

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let element = TypeSpec::Any("T");
    let array = TypeSpec::List(Box::new(element.clone()));
    let signature = |result| {
        Signature::new(vec![array.clone()], result)
            .with_direct_array_input(0)
            .with_operation(ITEM, NestedOperation::NaturalOrder)
    };

    for (name, direction) in [
        ("array_min", ExtremaDirection::Minimum),
        ("array_max", ExtremaDirection::Maximum),
    ] {
        let profile = Profile::new(name, "array-order-profile-v1")?;
        let mut overload = profile.row(signature(element.clone()), NoRowError, Extreme(direction));
        overload.result_type = Some(|_, _, _| {
            Ok(ScalarResultType::Child {
                path: ITEM,
                nullable: true,
            })
        });
        profile.install(builder, Public, vec![overload])?;
    }

    let sort = Profile::new("array_sort", "array-order-profile-v1")?;
    let mut ordinary = sort.row(signature(array.clone()), NoRowError, Sort);
    ordinary.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    sort.install(builder, Public, vec![ordinary])?;
    let lambda = collection_lambda::signature("array_sort").ok_or_else(|| {
        FunctionCatalogError::EmptySignatureSet {
            name: "array_sort".into(),
        }
    })?;
    builder.register_partial_collection_lambda(
        "collection-functions",
        lambda,
        Some(collection_lambda::prepare_kernel),
    )
}

struct Sort;

impl RowFunction for Sort {
    type Inputs = Array<Nested>;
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
        input: Option<ArrayView<'row, 'control, Nested>>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(values) = input else {
            return Ok(RowResult::Null);
        };
        out.check_append(values.len())?;
        let mut write = |i| out.element(|slot| slot.copy_layout_from(values.get(i)?));
        if values.len() == 1 {
            write(0)?;
        } else if !values.is_empty() {
            work.with_scratch(
                values.len(),
                |i| i,
                |positions| {
                    work.stable_positions(positions, |left, right| {
                        Ok(values.compare(left, right, ExtremaDirection::Minimum)?)
                    })?;
                    for &i in positions.iter() {
                        write(i)?;
                    }
                    Ok(())
                },
            )?;
        }
        Ok(RowResult::Value(()))
    }
}

struct Extreme(ExtremaDirection);

impl RowFunction for Extreme {
    type Inputs = Array<Nested>;
    type Output = Nested;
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
        input: Option<ArrayView<'row, 'control, Nested>>,
        out: &mut NestedWriter<'row, 'control, Nested>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(values) = input else {
            return Ok(RowResult::Null);
        };
        if values.is_empty() {
            return Ok(RowResult::Null);
        }
        let better = match self.0 {
            ExtremaDirection::Minimum => Ordering::Less,
            ExtremaDirection::Maximum => Ordering::Greater,
        };
        let mut winner = 0;
        for (i, value) in values.iter().enumerate() {
            if value?.is_null() {
                return Ok(RowResult::Null);
            }
            // Direction also decides the order of NaN and nested NULLs.
            if i != 0 && values.compare(i, winner, self.0)? == better {
                winner = i;
            }
        }
        out.copy_layout_from(values.get(winner)?)?;
        Ok(RowResult::Value(()))
    }
}
