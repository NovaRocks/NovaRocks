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
    FunctionVolatility, KernelDiagnostic, KernelFailure, PureImplementationId, RowDataError,
    ScalarCallContract,
    authoring::{
        FunctionInstanceState, FunctionNullBehavior, PureCompileControl, ScalarResultType,
        Signature, TypePath, TypeSpec, TypeStep,
        row::{
            ArgumentValues, Array, ArrayPreflight, ArrayView, BigInt, Nested, NestedArguments,
            NestedWriter, Row, RowFailure, RowFunction, RowInputs, RowKernelFactory, RowResult,
            RowWork, StatefulRowFunction, kernel_reason,
        },
    },
};

use rand::{
    Rng, SeedableRng,
    rngs::{OsRng, StdRng},
};

const ZIP_FIELDS: [&str; 5] = ["T1", "T2", "T3", "T4", "T5"];

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let literal = Profile::new("__array_literal")?;
    let mut constructor = literal.row(Signature::array_constructor(), NoRowError, Literal);
    constructor.effects.null_behavior = FunctionNullBehavior::CalledOnNull;
    // The constructor rule already produced the complete, non-null array.
    constructor.result_type = None;
    literal.install(builder, Public, vec![constructor])?;

    let array = TypeSpec::List(Box::new(TypeSpec::Any("T")));
    let elements = TypeSpec::List(Box::new(TypeSpec::Any("E")));
    let trim = Profile::new("trim_array")?;
    let mut trimmed = trim.row(
        Signature::new(vec![elements.clone(), TypeSpec::Int64], elements.clone())
            .with_direct_array_input(0),
        MayRaise,
        Trim,
    );
    trimmed.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    trim.install(builder, Public, vec![trimmed])?;

    let shuffle = Profile::new("shuffle")?;
    let mut shuffled = shuffle.overload(
        Signature::new(vec![elements.clone()], elements).with_direct_array_input(0),
        NoRowError,
        RowKernelFactory::stateful(Shuffle),
    );
    shuffled.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    shuffled.effects.value_stability = FunctionVolatility::Volatile;
    shuffled.effects.instance_state = FunctionInstanceState::ScalarInstance;
    shuffled.effects.observable_effects.rng_sampling = true;
    shuffle.install(builder, Public, vec![shuffled])?;

    let slice = Profile::new("slice")?;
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

    let reverse = Profile::new("reverse")?;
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

    let flatten = Profile::new("flatten")?;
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

    let zip = Profile::new("zip")?;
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
pub(super) fn append_range(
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

struct Trim;

impl RowFunction for Trim {
    type Inputs = (Array<Nested>, BigInt);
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
        (array, size): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(array), Some(size)) = (array, size) else {
            return Ok(RowResult::Null);
        };
        let invalid = DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT);
        if size < 0 {
            return Err(work.diagnostic(invalid, format_args!("size must not be negative: {size}")));
        }
        let Some(end) = usize::try_from(size)
            .ok()
            .and_then(|n| array.len().checked_sub(n))
        else {
            return Err(work.diagnostic(
                invalid,
                format_args!(
                    "size must not exceed array cardinality {}: {size}",
                    array.len()
                ),
            ));
        };
        append_range(out, &array, 0..end, work)?;
        Ok(RowResult::Value(()))
    }
}

struct Shuffle;

impl StatefulRowFunction for Shuffle {
    type Inputs = Array<Nested>;
    type Output = Array<Nested>;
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
        input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(array) = input else {
            return Ok(RowResult::Null);
        };
        if array.len() < 2 {
            if !array.is_empty() {
                out.element(|slot| slot.copy_layout_from(array.get(0)?))?;
            }
            return Ok(RowResult::Value(()));
        }
        out.check_append(array.len())?;
        work.with_scratch(
            array.len(),
            |i| i,
            |positions| {
                let rng = match instance {
                    Some(rng) => rng,
                    None => instance.insert(StdRng::from_rng(OsRng).map_err(|_| {
                        KernelFailure::Operational(KernelDiagnostic::new(
                            "shuffle entropy source could not initialize its instance",
                        ))
                    })?),
                };
                for i in (1..positions.len()).rev() {
                    work.charge(1)?;
                    positions.swap(i, rng.gen_range(0..=i));
                }
                for &i in positions.iter() {
                    out.element(|slot| slot.copy_layout_from(array.get(i)?))?;
                }
                Ok(())
            },
        )?;
        Ok(RowResult::Value(()))
    }
}
