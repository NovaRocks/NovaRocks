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
    KernelDiagnostic, KernelFailure, ScalarCallContract,
    authoring::{
        NestedOperation as Op, PureCompileControl, ScalarResultType, Signature, TypePath, TypeSpec,
        TypeStep,
        row::{
            Array, ArrayView, BigInt, Boolean, KeyColumn, KeyComparison, Map, Nested, NestedValue,
            NestedWriter, RowBuffer, RowFailure, RowFunction, RowIndex, RowInputs, RowKeys,
            RowResult, RowWork, kernel_reason,
        },
    },
};

use crate::Profile;

const LEFT: TypePath = TypePath::new(0, &[TypeStep::Element]);
const RIGHT: TypePath = TypePath::new(1, &[TypeStep::Element]);
const PROBE: TypePath = TypePath::new(1, &[]);

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let profile = |name| Profile::new(name);
    let element = TypeSpec::Any("T");
    let array = TypeSpec::List(Box::new(element.clone()));
    let lookup = |result| {
        Signature::new(vec![array.clone(), element.clone()], result)
            .with_operation(LEFT, Op::Equal)
            .with_operation(PROBE, Op::Equal)
    };
    let contains = profile("contains")?;
    contains.install(
        builder,
        Public,
        vec![contains.row(lookup(TypeSpec::Boolean), MayRaise, Contains)],
    )?;
    let position = profile("array_position")?;
    position.install(
        builder,
        Public,
        vec![position.row(lookup(TypeSpec::Int64), MayRaise, Position)],
    )?;
    let remove = profile("array_remove")?;
    remove.install(
        builder,
        Public,
        vec![remove.row(lookup(array.clone()), MayRaise, Remove)],
    )?;

    let pair = |result| {
        Signature::new(vec![array.clone(), array.clone()], result)
            .with_operation(LEFT, Op::Identical)
            .with_operation(RIGHT, Op::Identical)
    };
    let sequence = profile("contains_sequence")?;
    sequence.install(
        builder,
        Public,
        vec![sequence.row(pair(TypeSpec::Boolean), NoRowError, Sequence)],
    )?;

    let indexed = |result| {
        pair(result)
            .with_operation(LEFT, Op::Hash)
            .with_operation(RIGHT, Op::Hash)
    };
    let overlap = profile("arrays_overlap")?;
    overlap.install(
        builder,
        Public,
        vec![overlap.row(indexed(TypeSpec::Boolean), NoRowError, Overlap)],
    )?;
    let intersect = profile("array_intersect")?;
    intersect.install(
        builder,
        Public,
        vec![intersect.row(indexed(array.clone()), NoRowError, Intersect)],
    )?;

    for (name, operation) in [
        ("array_except", SetOperation::Except),
        ("array_union", SetOperation::Union),
    ] {
        let entry = profile(name)?;
        let input = TypeSpec::List(Box::new(TypeSpec::Any("E")));
        let signature = Signature::new(vec![input.clone(), input.clone()], input)
            .with_operation(LEFT, Op::CollectionIndex)
            .with_operation(RIGHT, Op::CollectionIndex);
        entry.install(
            builder,
            Public,
            vec![entry.row(signature, NoRowError, operation)],
        )?;
    }

    let histogram = profile("array_histogram")?;
    let counts = Signature::new(
        vec![array.clone()],
        TypeSpec::Map(Box::new(element.clone()), Box::new(TypeSpec::Int64)),
    )
    .with_direct_array_input(0)
    .with_operation(LEFT, Op::CollectionIndex);
    histogram.install(
        builder,
        Public,
        vec![histogram.row(counts, NoRowError, Histogram)],
    )?;

    let distinct = profile("array_distinct")?;
    let signature = Signature::new(vec![array.clone()], array)
        .with_direct_array_input(0)
        .with_operation(LEFT, Op::Identical)
        .with_operation(LEFT, Op::Hash);
    let mut overload = distinct.row(signature, NoRowError, Distinct);
    overload.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    distinct.install(builder, Public, vec![overload])
}

// The framework prepares both sides of the relation from the selected signature.
macro_rules! stateless {
    () => {
        type State = ();
        fn prepare(
            &self,
            _: &ScalarCallContract,
            _: FunctionBindingRequest<'_>,
            _: &dyn PureCompileControl,
        ) -> Result<(), KernelFailure> {
            Ok(())
        }
    };
}

fn equal(result: KeyComparison, name: &str, work: &RowWork<'_>) -> Result<bool, RowFailure> {
    match result {
        KeyComparison::True => Ok(true),
        KeyComparison::False => Ok(false),
        KeyComparison::Unknown | KeyComparison::Indeterminate => Err(work.diagnostic(
            DataFailureReason::Domain(kernel_reason::ARRAY_ELEMENT_COMPARISON_INDETERMINATE),
            format_args!("{name} does not support indeterminate element comparisons"),
        )),
    }
}

enum Lookup {
    Found(usize),
    Missing { saw_null: bool },
}

fn find(
    array: &ArrayView<'_, '_, Nested>,
    value: NestedValue<'_, '_>,
    name: &str,
    work: &RowWork<'_>,
) -> Result<Lookup, RowFailure> {
    work.with_keys(|keys| {
        let elements = keys.array(LEFT, array)?;
        let probe = keys.scalar(PROBE, value)?;
        let mut saw_null = false;
        for (i, item) in array.iter().enumerate() {
            if item?.is_null() {
                saw_null = true;
            } else if equal(keys.compare(&elements, i, &probe, 0)?, name, work)? {
                return Ok(Lookup::Found(i));
            }
        }
        Ok(Lookup::Missing { saw_null })
    })
}

struct Contains;
impl RowFunction for Contains {
    type Inputs = (Array<Nested>, Nested);
    type Output = Boolean;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (array, value): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let Some(array) = array else {
            return Ok(RowResult::Null);
        };
        Ok(match find(&array, value, "contains", work)? {
            Lookup::Found(_) => RowResult::Value(true),
            Lookup::Missing { saw_null: false } => RowResult::Value(false),
            Lookup::Missing { saw_null: true } => RowResult::Null,
        })
    }
}

struct Position;
impl RowFunction for Position {
    type Inputs = (Array<Nested>, Nested);
    type Output = BigInt;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (array, value): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(array) = array else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            match find(&array, value, "array_position", work)? {
                Lookup::Found(i) => (i + 1) as i64,
                Lookup::Missing { .. } => 0,
            },
        ))
    }
}

struct Remove;
impl RowFunction for Remove {
    type Inputs = (Array<Nested>, Nested);
    type Output = Array<Nested>;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (array, value): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(array) = array else {
            return Ok(RowResult::Null);
        };
        work.with_keys(|keys| {
            let elements = keys.array(LEFT, &array)?;
            let probe = keys.scalar(PROBE, value)?;
            for (i, item) in array.iter().enumerate() {
                if item?.is_null()
                    || !equal(keys.compare(&elements, i, &probe, 0)?, "array_remove", work)?
                {
                    out.span(&array, i..i + 1)?;
                }
            }
            Ok(RowResult::Value(()))
        })
    }
}

fn identical(comparison: KeyComparison) -> Result<bool, RowFailure> {
    match comparison {
        KeyComparison::True => Ok(true),
        KeyComparison::False => Ok(false),
        KeyComparison::Unknown | KeyComparison::Indeterminate => Err(KernelFailure::Internal(
            KernelDiagnostic::new("array element identity must be a total relation"),
        )
        .into()),
    }
}

struct Sequence;
impl RowFunction for Sequence {
    type Inputs = (Array<Nested>, Array<Nested>);
    type Output = Boolean;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        if right.is_empty() {
            return Ok(RowResult::Value(true));
        }
        let Some(last) = left.len().checked_sub(right.len()) else {
            return Ok(RowResult::Value(false));
        };
        work.with_keys(|keys| {
            let source = keys.array(LEFT, &left)?;
            let pattern = keys.array(RIGHT, &right)?;
            'starts: for start in 0..=last {
                work.charge(1)?;
                for j in 0..right.len() {
                    if !identical(keys.compare(&source, start + j, &pattern, j)?)? {
                        continue 'starts;
                    }
                }
                return Ok(RowResult::Value(true));
            }
            Ok(RowResult::Value(false))
        })
    }
}

type Index<'row, 'control> = RowIndex<'row, 'control, usize>;

fn insert(
    index: &mut Index<'_, '_>,
    keys: &mut RowKeys<'_, '_>,
    values: &KeyColumn<'_>,
    i: usize,
) -> Result<bool, RowFailure> {
    let hash = keys.hash(values, i)?;
    if index
        .find(hash, |j| identical(keys.compare(values, i, values, j)?))?
        .is_some()
    {
        return Ok(false);
    }
    index.insert(hash, i)?;
    Ok(true)
}

struct Distinct;
impl RowFunction for Distinct {
    type Inputs = Array<Nested>;
    type Output = Array<Nested>;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<ArrayView<'row, 'control, Nested>>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(array) = input else {
            return Ok(RowResult::Null);
        };
        let mut write = |i| out.element(|slot| slot.copy_layout_from(array.get(i)?));
        if array.len() == 1 {
            write(0)?;
        } else if !array.is_empty() {
            work.with_keys(|keys| {
                let values = keys.array(LEFT, &array)?;
                work.with_index(|index| {
                    for i in 0..array.len() {
                        if insert(index, keys, &values, i)? {
                            write(i)?;
                        }
                    }
                    Ok(())
                })
            })?;
        }
        Ok(RowResult::Value(()))
    }
}

struct Sides<'row, 'control> {
    scan: ArrayView<'row, 'control, Nested>,
    build: ArrayView<'row, 'control, Nested>,
    scan_path: TypePath,
    build_path: TypePath,
}

impl<'row, 'control> Sides<'row, 'control> {
    fn new(
        left: ArrayView<'row, 'control, Nested>,
        right: ArrayView<'row, 'control, Nested>,
    ) -> Self {
        if left.len() < right.len() {
            Self {
                scan: right,
                build: left,
                scan_path: RIGHT,
                build_path: LEFT,
            }
        } else {
            Self {
                scan: left,
                build: right,
                scan_path: LEFT,
                build_path: RIGHT,
            }
        }
    }

    // Store one position per identity. The first hit may end an overlap
    // immediately or identify the bit to mark in an intersection.
    fn visit(
        &self,
        skip_nulls: bool,
        work: &RowWork<'_>,
        mut hit: impl FnMut(usize, usize) -> Result<bool, RowFailure>,
    ) -> Result<RowResult<bool>, RowFailure> {
        if self.build.is_empty() {
            return Ok(RowResult::Value(false));
        }
        work.with_keys(|keys| {
            let build = keys.array(self.build_path, &self.build)?;
            let scan = keys.array(self.scan_path, &self.scan)?;
            work.with_index(|index| {
                let mut saw_null = false;
                for i in 0..self.build.len() {
                    if skip_nulls && self.build.get(i)?.is_null() {
                        saw_null = true;
                        continue;
                    }
                    insert(index, keys, &build, i)?;
                }
                for i in 0..self.scan.len() {
                    if skip_nulls && self.scan.get(i)?.is_null() {
                        saw_null = true;
                        continue;
                    }
                    let hash = keys.hash(&scan, i)?;
                    if let Some(j) =
                        index.find(hash, |j| identical(keys.compare(&scan, i, &build, j)?))?
                        && hit(i, j)?
                    {
                        return Ok(RowResult::Value(true));
                    }
                }
                Ok(if saw_null {
                    RowResult::Null
                } else {
                    RowResult::Value(false)
                })
            })
        })
    }
}

struct Overlap;
impl RowFunction for Overlap {
    type Inputs = (Array<Nested>, Array<Nested>);
    type Output = Boolean;
    stateless!();
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        Sides::new(left, right).visit(true, work, |_, _| Ok(true))
    }
}

struct Intersect;
impl RowFunction for Intersect {
    type Inputs = (Array<Nested>, Array<Nested>);
    type Output = Array<Nested>;
    stateless!();
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Nested>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        let sides = Sides::new(left, right);
        if !sides.build.is_empty() {
            work.with_scratch(
                sides.build.len(),
                |_| false,
                |matched| {
                    sides.visit(false, work, |i, j| {
                        if !matched[j] {
                            out.span(&sides.scan, i..i + 1)?;
                            matched[j] = true;
                        }
                        Ok(false)
                    })?;
                    Ok(())
                },
            )?;
        }
        Ok(RowResult::Value(()))
    }
}

// Design: ADR-0347 (docs/adr/ADR-0347-use-typed-collection-keys-and-host-admission.md)
enum SetOperation {
    Except,
    Union,
}

impl RowFunction for SetOperation {
    type Inputs = (Array<Nested>, Array<Nested>);
    type Output = Array<Nested>;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Self::Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        let except = matches!(self, Self::Except);
        // Trino returns the original left side, including duplicates, for either empty input.
        if except && (left.is_empty() || right.is_empty()) {
            out.check_append(left.len())?;
            for i in 0..left.len() {
                out.element(|slot| slot.copy_layout_from(left.get(i)?))?;
            }
            return Ok(RowResult::Value(()));
        }
        work.with_keys(|keys| {
            let columns = [keys.array(LEFT, &left)?, keys.array(RIGHT, &right)?];
            let inputs = [left, right];
            // Seed EXCEPT with the right side. UNION emits first occurrences from both sides.
            work.with_index(|index| {
                for side in if except { [1, 0] } else { [0, 1] } {
                    for i in 0..inputs[side].len() {
                        let hash = keys.hash(&columns[side], i)?;
                        if index
                            .find(hash, |(prior, j): (usize, usize)| {
                                identical(keys.compare(&columns[prior], j, &columns[side], i)?)
                            })?
                            .is_some()
                        {
                            continue;
                        }
                        index.insert(hash, (side, i))?;
                        if !except || side == 0 {
                            out.element(|slot| slot.copy_layout_from(inputs[side].get(i)?))?;
                        }
                    }
                }
                Ok(())
            })
        })?;
        Ok(RowResult::Value(()))
    }
}

struct Histogram;
impl RowFunction for Histogram {
    type Inputs = Array<Nested>;
    type Output = Map<Nested, BigInt>;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<ArrayView<'row, 'control, Nested>>,
        out: &mut NestedWriter<'row, 'control, Self::Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        work.with_keys(|keys| {
            let column = keys.array(LEFT, &input)?;
            work.with_buffer(|counts: &mut RowBuffer<'_, '_, (usize, i64)>| {
                work.with_index(|index| {
                    for i in 0..input.len() {
                        if input.get(i)?.is_null() {
                            continue;
                        }
                        let hash = keys.hash(&column, i)?;
                        if let Some(j) = index.find(hash, |j: usize| {
                            identical(keys.compare(&column, counts.as_slice()[j].0, &column, i)?)
                        })? {
                            counts.as_mut_slice()[j].1 += 1;
                        } else {
                            index.insert(hash, counts.as_slice().len())?;
                            counts.push((i, 1))?;
                        }
                    }
                    Ok(())
                })?;
                out.check_append(counts.as_slice().len())?;
                for &(i, count) in counts.as_slice() {
                    out.entry(|key, value| {
                        key.copy_layout_from(input.get(i)?)?;
                        value.write(count)
                    })?;
                }
                Ok(())
            })
        })?;
        Ok(RowResult::Value(()))
    }
}
