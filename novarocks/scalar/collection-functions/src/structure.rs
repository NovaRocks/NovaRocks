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
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    KernelFailure, PureImplementationId, RowDataError, ScalarCallContract,
    authoring::{
        FunctionNullBehavior, PureCompileControl, ScalarResultType, Signature, TypePath, TypeSpec,
        TypeStep,
        row::{
            ArgumentValues, Array, ArrayPreflight, ArrayView, BigInt, Nested, NestedArguments,
            NestedWriter, Row, RowFailure, RowFunction, RowInputs, RowResult, RowWork,
            kernel_reason,
        },
    },
};

const ZIP_FIELDS: [&str; 5] = ["T1", "T2", "T3", "T4", "T5"];

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let literal = Profile::new("__array_literal", "array-literal-profile-v1")?;
    let mut constructor = literal.row(Signature::array_constructor(), NoRowError, Literal);
    constructor.effects.null_behavior = FunctionNullBehavior::CalledOnNull;
    // The constructor rule already produced the complete, non-null array.
    constructor.result_type = None;
    literal.install(builder, Public, vec![constructor])?;

    let array = TypeSpec::List(Box::new(TypeSpec::Any("T")));
    let slice = Profile::new("slice", "array-slice-profile-v1")?;
    let mut range = slice.row(
        Signature::new(
            vec![array.clone(), TypeSpec::Int64, TypeSpec::Int64],
            array.clone(),
        )
        .with_direct_array_input(0),
        MayRaise,
        Slice,
    );
    range.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    slice.install(builder, Public, vec![range])?;

    let reverse = Profile::new("reverse", "string-reverse-profile-v1")?;
    let mut reversed = reverse.row(
        Signature::new(vec![array.clone()], array.clone()).with_direct_array_input(0),
        NoRowError,
        Reverse,
    );
    reversed.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    reversed.implementation_id =
        PureImplementationId::try_new("builtin.scalar/reverse/array-selected-v1")?;
    reverse.install(builder, Public, vec![reversed])?;

    let flatten = Profile::new("flatten", "array-structure-profile-v1")?;
    let mut flattened = flatten.row(
        Signature::new(vec![TypeSpec::List(Box::new(array.clone()))], array)
            .with_direct_array_input(0),
        NoRowError,
        Flatten,
    );
    flattened.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Array {
            element: TypePath::new(0, &[TypeStep::Element, TypeStep::Element]),
            nullable: true,
        })
    });
    flatten.install(builder, Public, vec![flattened])?;

    let zip = Profile::new("zip", "array-structure-profile-v1")?;
    let overloads = (2..=ZIP_FIELDS.len())
        .map(|arity| {
            zip.row(
                Signature::array_of_rows(&ZIP_FIELDS[..arity]),
                NoRowError,
                Zip,
            )
        })
        .collect();
    zip.install(builder, Public, overloads)
}

struct Literal;
impl RowFunction for Literal {
    type Inputs = NestedArguments;
    type Output = Array<Nested>;
    type State = ();
    const ARRAY_PREFLIGHT: ArrayPreflight = ArrayPreflight::Arguments;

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
        args: ArgumentValues<'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        for i in 0..args.len() {
            out.element(|slot| slot.copy_from(args.get(i)?))?;
        }
        Ok(RowResult::Value(()))
    }
}

fn invalid_argument(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT),
        message,
    ))
}

// A single input declaration applies to every row of a slice or flatten.
// Same-layout runs can stay as spans. A changed byte layout needs a writer.
fn append_range(
    out: &mut NestedWriter<'_, '_, Array<Nested>>,
    array: &ArrayView<'_, '_, Nested>,
    range: std::ops::Range<usize>,
    work: &RowWork<'_>,
) -> Result<(), RowFailure> {
    if range.is_empty() {
        return Ok(());
    }
    let item = array.get(range.start)?;
    let target = out.binding().child_at(0).expect("array result element");
    if item
        .binding()
        .same_physical_binding_ignoring_root_nullability_observed(target, || work.charge(1))?
    {
        return out.span(array, range);
    }
    out.check_append(range.len())?;
    for i in range {
        out.element(|slot| slot.copy_layout_from(array.get(i)?))?;
    }
    Ok(())
}

struct Slice;
impl RowFunction for Slice {
    type Inputs = (Array<Nested>, (BigInt, BigInt));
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
        (array, (start, length)): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(array), Some(start), Some(length)) = (array, start, length) else {
            return Ok(RowResult::Null);
        };
        if start == 0 {
            return Err(invalid_argument("SQL array indices start at 1"));
        }
        if length < 0 {
            return Err(invalid_argument(
                "length must be greater than or equal to 0",
            ));
        }
        let size = array.len() as i128;
        let begin = if start < 0 {
            size + i128::from(start)
        } else {
            i128::from(start) - 1
        };
        if (0..size).contains(&begin) {
            let end = (begin + i128::from(length)).min(size);
            append_range(out, &array, begin as usize..end as usize, work)?;
        }
        Ok(RowResult::Value(()))
    }
}

struct Reverse;
impl RowFunction for Reverse {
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
        array: Option<ArrayView<'row, 'control, Nested>>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(array) = array else {
            return Ok(RowResult::Null);
        };
        out.check_append(array.len())?;
        for i in (0..array.len()).rev() {
            out.element(|slot| slot.copy_layout_from(array.get(i)?))?;
        }
        Ok(RowResult::Value(()))
    }
}

struct Flatten;
impl RowFunction for Flatten {
    type Inputs = Array<Array<Nested>>;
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
        array: Option<ArrayView<'row, 'control, Array<Nested>>>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(array) = array else {
            return Ok(RowResult::Null);
        };
        for inner in array.iter() {
            if let Some(inner) = inner? {
                append_range(out, &inner, 0..inner.len(), work)?;
            }
        }
        Ok(RowResult::Value(()))
    }
}

struct Zip;
impl RowFunction for Zip {
    type Inputs = NestedArguments;
    type Output = Array<Row>;
    type State = ();
    const ARRAY_PREFLIGHT: ArrayPreflight = ArrayPreflight::Measure;

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        args: ArgumentValues<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let mut longest = 0;
        for i in 0..args.len() {
            let Some(array) = args.get(i)?.read::<Array<Nested>>()? else {
                return Ok(RowResult::Null);
            };
            longest = longest.max(array.len());
        }
        Ok(RowResult::Value(longest))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        args: ArgumentValues<'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Row>>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut inputs = [const { None }; ZIP_FIELDS.len()];
        let mut longest = 0;
        for (i, slot) in inputs.iter_mut().take(args.len()).enumerate() {
            let Some(array) = args.get(i)?.read::<Array<Nested>>()? else {
                return Ok(RowResult::Null);
            };
            longest = longest.max(array.len());
            *slot = Some(array);
        }
        for i in 0..longest {
            out.element(|row| {
                for array in inputs.iter().flatten() {
                    row.field::<Nested>(|field| {
                        if i < array.len() {
                            field.copy_layout_from(array.get(i)?)
                        } else {
                            field.null()
                        }
                    })?;
                }
                Ok(())
            })?;
        }
        Ok(RowResult::Value(()))
    }
}
