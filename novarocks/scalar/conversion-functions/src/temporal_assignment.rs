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

//! Visit reachable columns within one root in declaration order. A column
//! is converted once, then read by its parent while its storage is live.
use novarocks_functions::{
    authoring::row::{
        Array, ConversionNode, ConversionStep, Map, Nested, NestedValue, NestedWriter,
        RecursiveConversion, Row, RowFailure, RowWork, TemporaryColumn,
    },
    value_conversion::Conversion,
};

pub(super) struct TemporalWriteAssignment;

type ResultSlot = Result<(), RowFailure>;
type WriteSlot<'a> = dyn FnMut(usize, &mut NestedWriter<'_, '_, Nested>) -> ResultSlot + 'a;
type Emit<'a> = dyn FnMut(&mut WriteSlot<'_>) -> ResultSlot + 'a;

impl RecursiveConversion for TemporalWriteAssignment {
    const PURPOSE: Conversion = Conversion::TemporalWriteAssignment;

    fn convert(
        &self,
        plan: &ConversionNode,
        source: NestedValue<'_, '_>,
        target: &mut NestedWriter<'_, '_, Nested>,
        work: &RowWork<'_>,
    ) -> ResultSlot {
        // The root writes directly to the selected output.
        convert_group(plan, &[source], work, &mut |write| write(0, target))
    }
}

fn column<'control>(
    plan: &ConversionNode,
    input: &[NestedValue<'_, '_>],
    work: &RowWork<'control>,
    consume: &mut dyn FnMut(&TemporaryColumn<'_, 'control>) -> ResultSlot,
) -> ResultSlot {
    convert_group(plan, input, work, &mut |write| {
        work.with_temporary_column::<Nested, _>(plan.target(), input.len(), write, &mut *consume)
    })
}

fn convert_group(
    plan: &ConversionNode,
    input: &[NestedValue<'_, '_>],
    work: &RowWork<'_>,
    emit: &mut Emit<'_>,
) -> ResultSlot {
    // Unreachable columns have no descendants to visit. In particular an
    // empty MAP does not require any key operations.
    for source in input {
        work.charge(1)?;
        if !source.is_null() {
            return match plan.step() {
                ConversionStep::Copy | ConversionStep::Leaf => {
                    emit(&mut |i, slot| plan.write_leaf(input[i], slot))
                }
                ConversionStep::Array => arrays(plan, input, work, emit),
                ConversionStep::Row => rows(plan, input, work, emit),
                ConversionStep::Map => maps(plan, input, work, emit),
            };
        }
    }
    emit(&mut |_, slot| slot.null())
}

fn arrays(
    plan: &ConversionNode,
    input: &[NestedValue<'_, '_>],
    work: &RowWork<'_>,
    emit: &mut Emit<'_>,
) -> ResultSlot {
    work.with_buffer(|items| {
        for source in input {
            if let Some(list) = source.read::<Array<Nested>>()? {
                for item in list.iter() {
                    items.push(item?)?;
                }
            }
        }
        column(plan.child(0)?, items.as_slice(), work, &mut |converted| {
            let mut offset = 0;
            emit(&mut |i, slot| {
                let Some(list) = input[i].read::<Array<Nested>>()? else {
                    return slot.null();
                };
                slot.convert_array(list.len(), |out| {
                    for _ in 0..list.len() {
                        out.element(|item| item.copy_from(converted.get(offset)?))?;
                        offset += 1;
                    }
                    Ok(())
                })
            })
        })
    })
}

fn rows(
    plan: &ConversionNode,
    input: &[NestedValue<'_, '_>],
    work: &RowWork<'_>,
    emit: &mut Emit<'_>,
) -> ResultSlot {
    let mut count = 0;
    for source in input {
        work.charge(1)?;
        count += usize::from(!source.is_null());
    }
    plan.with_temporary_fields(
        work,
        count,
        |ordinal, retain| {
            work.with_buffer(|field| {
                for source in input {
                    if let Some(row) = source.read::<Row>()? {
                        field.push(row.field(ordinal)?)?;
                    }
                }
                column(plan.child(ordinal)?, field.as_slice(), work, retain)
            })
        },
        |fields| {
            let mut position = 0;
            emit(&mut |i, slot| {
                if input[i].is_null() {
                    return slot.null();
                }
                slot.typed::<Row>(|out| {
                    for field in fields {
                        out.field::<Nested>(|item| item.copy_from(field.get(position)?))?;
                    }
                    Ok(())
                })?;
                position += 1;
                Ok(())
            })
        },
    )
}

fn maps(
    plan: &ConversionNode,
    input: &[NestedValue<'_, '_>],
    work: &RowWork<'_>,
    emit: &mut Emit<'_>,
) -> ResultSlot {
    work.with_buffer(|keys| {
        work.with_buffer(|values| {
            for source in input {
                if let Some(map) = source.read::<Map<Nested, Nested>>()? {
                    for entry in map.iter() {
                        let (key, value) = entry?;
                        keys.push(key)?;
                        values.push(value)?;
                    }
                }
            }
            column(plan.child(0)?, keys.as_slice(), work, &mut |keys| {
                column(plan.child(1)?, values.as_slice(), work, &mut |values| {
                    // Even a duplicate in the first MAP must wait for the
                    // entire reachable value column to finish.
                    let mut offset = 0;
                    emit(&mut |i, slot| {
                        let Some(map) = input[i].read::<Map<Nested, Nested>>()? else {
                            return slot.null();
                        };
                        let range = offset..offset + map.len();
                        offset = range.end;
                        plan.check_keys(keys, range.clone())?;
                        slot.typed::<Map<Nested, Nested>>(|out| {
                            for index in range {
                                out.entry(|key, value| {
                                    key.copy_from(keys.get(index)?)?;
                                    value.copy_from(values.get(index)?)
                                })?;
                            }
                            Ok(())
                        })
                    })
                })
            })
        })
    })
}
