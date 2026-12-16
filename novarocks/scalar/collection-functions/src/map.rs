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
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    KernelDiagnostic, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        NestedOperation, PureCompileControl, ScalarResultType, Signature, TypePath, TypeSpec,
        TypeStep,
        row::{
            ArgumentValues, Array, ArrayView, KeyColumn, KeyComparison, Map, MapView, Nested,
            NestedArguments, NestedWriter, RowBuffer, RowFailure, RowFunction, RowInputs, RowKeys,
            RowResult, RowWork, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};

use crate::Profile;

const ELEMENT: TypePath = TypePath::new(0, &[TypeStep::Element]);
const KEY: TypePath = TypePath::new(0, &[TypeStep::Key]);

fn indexed(signature: Signature, path: TypePath) -> Signature {
    signature
        .with_operation(path, NestedOperation::MapHash)
        .with_operation(path, NestedOperation::MapIdentical)
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let map = Profile::new("map", "array-literal-profile-v1")?;
    let key = Box::new(TypeSpec::Any("K"));
    let value = Box::new(TypeSpec::Any("V"));
    let signature = Signature::new(
        vec![TypeSpec::List(key.clone()), TypeSpec::List(value.clone())],
        TypeSpec::Map(key, value),
    );
    let mut pairs = map.row(indexed(signature, ELEMENT), MayRaise, Pairs);
    pairs.result_type = Some(|args, _, _| {
        Ok(ScalarResultType::Map {
            key: ELEMENT,
            value: TypePath::new(1, &[TypeStep::Element]),
            nullable: args[0].nullable() || args[1].nullable(),
        })
    });
    let mut empty = map.row(
        Signature::new(
            vec![],
            TypeSpec::Map(Box::new(TypeSpec::Unknown), Box::new(TypeSpec::Unknown)),
        ),
        MayRaise,
        Empty,
    );
    empty.result_type = Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: false }));
    map.install(builder, Public, vec![pairs, empty])?;

    let concat = Profile::new("map_concat", "map-concat-profile-v1")?;
    let mut merge = concat.row(indexed(Signature::common_maps(), KEY), NoRowError, Concat);
    // The common type already carries the exact root nullability.
    merge.result_type = None;
    concat.install(builder, Public, vec![merge])
}

fn invalid(message: &'static str) -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(message))
}

fn argument_error(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    ))
}

fn identical(comparison: KeyComparison) -> Result<bool, RowFailure> {
    match comparison {
        KeyComparison::True => Ok(true),
        KeyComparison::False => Ok(false),
        _ => Err(invalid("map key identity must be total").into()),
    }
}

type Output = Map<Nested, Nested>;

struct Empty;
impl RowFunction for Empty {
    type Inputs = ();
    type Output = Output;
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
        _: (),
        _: &mut NestedWriter<'row, 'control, Output>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        Ok(RowResult::Value(()))
    }
}

struct Pairs;
impl RowFunction for Pairs {
    type Inputs = (Array<Nested>, Array<Nested>);
    type Output = Output;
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
        input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(keys), Some(values)) = input else {
            return Ok(RowResult::Null);
        };
        if keys.len() != values.len() {
            return Err(argument_error(
                "Key and value arrays must be the same length",
            ));
        }
        validate_keys(&keys, work)?;
        out.check_append(keys.len())?;
        for position in 0..keys.len() {
            out.entry(|key, value| {
                key.copy_from(keys.get(position)?)?;
                value.copy_from(values.get(position)?)
            })?;
        }
        Ok(RowResult::Value(()))
    }
}

fn validate_keys(input: &ArrayView<'_, '_, Nested>, work: &RowWork<'_>) -> Result<(), RowFailure> {
    work.with_keys(|keys| {
        let column = keys.array(ELEMENT, input)?;
        work.with_index(|seen| {
            for position in 0..input.len() {
                if input.get(position)?.is_null() {
                    return Err(argument_error("map key cannot be null"));
                }
                if !keys.determinate(&column, position)? {
                    return Err(argument_error("map key cannot be indeterminate"));
                }
                let hash = keys.hash(&column, position)?;
                if seen
                    .find(hash, |prior| {
                        identical(keys.compare(&column, prior, &column, position)?)
                    })?
                    .is_some()
                {
                    return Err(argument_error("Duplicate map keys are not allowed"));
                }
                seen.insert(hash, position)?;
            }
            Ok(())
        })
    })
}

struct Concat;
impl RowFunction for Concat {
    type Inputs = NestedArguments;
    type Output = Output;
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
        args: ArgumentValues<'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        work.with_keys(|keys| {
            work.with_scratch(
                args.len(),
                |_| None,
                |sources| {
                    for (ordinal, slot) in sources.iter_mut().enumerate() {
                        let Some(map) = args.get(ordinal)?.read::<Output>()? else {
                            return Ok(RowResult::Null);
                        };
                        *slot = Some(Source {
                            keys: keys.map(KEY, &map)?,
                            map,
                        });
                    }
                    work.with_buffer(|winners| merge(sources, keys, winners, work, out))?;
                    Ok(RowResult::Value(()))
                },
            )
        })
    }
}

struct Source<'row, 'control> {
    map: MapView<'row, 'control, Nested, Nested>,
    keys: KeyColumn<'row>,
}

fn merge(
    sources: &[Option<Source<'_, '_>>],
    keys: &mut RowKeys<'_, '_>,
    winners: &mut RowBuffer<'_, '_, (usize, usize)>,
    work: &RowWork<'_>,
    out: &mut NestedWriter<'_, '_, Output>,
) -> Result<(), RowFailure> {
    let source = |ordinal: usize| {
        sources[ordinal]
            .as_ref()
            .ok_or_else(|| invalid("missing map_concat input"))
    };
    work.with_index(|index| {
        for ordinal in 0..sources.len() {
            let current = source(ordinal)?;
            for entry in 0..current.map.len() {
                let hash = keys.hash(&current.keys, entry)?;
                let found = index.find(hash, |position: usize| {
                    let (previous, prior) = winners.as_slice()[position];
                    identical(keys.compare(&source(previous)?.keys, prior, &current.keys, entry)?)
                })?;
                // Index the first position but replace the entire representative pair.
                if let Some(position) = found {
                    winners.as_mut_slice()[position] = (ordinal, entry);
                } else {
                    index.insert(hash, winners.as_slice().len())?;
                    winners.push((ordinal, entry))?;
                }
            }
        }
        Ok(())
    })?;
    out.check_append(winners.as_slice().len())?;
    for &(ordinal, entry) in winners.as_slice() {
        let (key, value) = source(ordinal)?.map.get(entry)?;
        out.entry(|k, v| {
            k.copy_from(key)?;
            v.copy_from(value)
        })?;
    }
    Ok(())
}
