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

use std::hash::{DefaultHasher, Hash, Hasher};

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelFailure,
    ScalarCallContract,
    authoring::{
        PureCompileControl, TypeSpec,
        row::{
            Array, Map, NestedWriter, RowFailure, RowFunction, RowInputs, RowResult, RowWork, Text,
            TextValue,
        },
    },
    string_split_part_core::find_subslice_observed,
};

use super::{MayRaise, Profile, Public, invalid_argument, total};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let profile = Profile::new("split_to_map")?;
    let split = profile.row(
        vec![TypeSpec::Utf8; 3],
        TypeSpec::Map(Box::new(TypeSpec::Utf8), Box::new(TypeSpec::Utf8)),
        MayRaise,
        SplitToMap,
    );
    profile.install(builder, Public, vec![split])?;
    let multi = Profile::new("split_to_multimap")?;
    let values = TypeSpec::List(Box::new(TypeSpec::Utf8));
    let grouped = total(multi.row(
        vec![TypeSpec::Utf8; 3],
        TypeSpec::Map(Box::new(TypeSpec::Utf8), Box::new(values)),
        MayRaise,
        SplitToMultimap,
    ));
    multi.install(builder, Public, vec![grouped])
}

struct SplitToMap;

#[derive(Clone, Copy)]
struct Pair {
    start: usize,
    key_end: usize,
    value_start: usize,
    end: usize,
}

fn find(text: &str, delimiter: &str, work: &RowWork<'_>) -> Result<Option<usize>, KernelFailure> {
    find_subslice_observed(text.as_bytes(), delimiter.as_bytes(), || work.charge(1))
}

const INVALID_ENTRY: &str = "Key-value delimiter must appear exactly once in each entry";

fn delimiters<'batch>(
    entry: TextValue<'batch, '_, '_>,
    pair: TextValue<'batch, '_, '_>,
    work: &RowWork<'_>,
) -> Result<(&'batch str, &'batch str), RowFailure> {
    if entry.byte_len() == 0 {
        return Err(invalid_argument("entryDelimiter is empty"));
    }
    if pair.byte_len() == 0 {
        return Err(invalid_argument("keyValueDelimiter is empty"));
    }
    let entry = entry.as_str()?;
    let pair = pair.as_str()?;
    if entry.len() == pair.len() && find(entry, pair, work)?.is_some() {
        return Err(invalid_argument(
            "entryDelimiter and keyValueDelimiter must not be the same",
        ));
    }
    Ok((entry, pair))
}

fn scan_pairs<'batch>(
    text: &'batch str,
    entry: &str,
    pair: &str,
    work: &RowWork<'_>,
    mut visit: impl FnMut(Pair, &'batch str, u64) -> Result<(), RowFailure>,
) -> Result<(), RowFailure> {
    let mut start = 0;
    while start < text.len() {
        work.charge(1)?;
        let end = find(&text[start..], entry, work)?.map_or(text.len(), |offset| start + offset);
        let key_end = start
            + find(&text[start..end], pair, work)?
                .ok_or_else(|| invalid_argument(INVALID_ENTRY))?;
        let value_start = key_end + pair.len();
        if find(&text[value_start..end], pair, work)?.is_some() {
            return Err(invalid_argument(INVALID_ENTRY));
        }
        let key = &text[start..key_end];
        let hash = work.opaque(|| {
            let mut hasher = DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish()
        })?;
        visit(
            Pair {
                start,
                key_end,
                value_start,
                end,
            },
            key,
            hash,
        )?;
        if end == text.len() {
            break;
        }
        start = end + entry.len();
    }
    Ok(())
}

impl RowFunction for SplitToMap {
    type Inputs = (Text, (Text, Text));
    type Output = Map<Text, Text>;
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
        (source, (entry, pair)): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Self::Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(source), Some(entry), Some(pair)) = (source, entry, pair) else {
            return Ok(RowResult::Null);
        };
        let (entry, pair) = delimiters(entry, pair, work)?;
        let text = source.as_str()?;
        work.with_buffer(|pairs| {
            work.with_index(|keys| {
                scan_pairs(text, entry, pair, work, |item, key, hash| {
                    if keys
                        .find(hash, |other| Ok(work.opaque(|| key == other)?))?
                        .is_some()
                    {
                        return Err(invalid_argument("Duplicate keys are not allowed"));
                    }
                    keys.insert(hash, key)?;
                    pairs.push(item)?;
                    Ok(())
                })
            })?;
            // Validation is complete. Only now can this row acquire output storage.
            let pairs = pairs.as_slice();
            out.check_append(pairs.len())?;
            for pair in pairs {
                out.entry(|key, value| {
                    key.borrow(source.region(pair.start..pair.key_end)?)?;
                    value.borrow(source.region(pair.value_start..pair.end)?)
                })?;
            }
            Ok(RowResult::Value(()))
        })
    }
}

struct SplitToMultimap;

#[derive(Clone, Copy)]
struct Group {
    start: usize,
    key_end: usize,
    first: usize,
    last: usize,
}

#[derive(Clone, Copy)]
struct Value {
    start: usize,
    end: usize,
    next: Option<usize>,
}

impl RowFunction for SplitToMultimap {
    type Inputs = (Text, (Text, Text));
    type Output = Map<Text, Array<Text>>;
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
        (source, (entry, pair)): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Self::Output>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(source), Some(entry), Some(pair)) = (source, entry, pair) else {
            return Ok(RowResult::Null);
        };

        let (entry, pair) = delimiters(entry, pair, work)?;
        let text = source.as_str()?;
        work.with_buffer::<Group, _>(|groups| {
            work.with_buffer::<Value, _>(|values| {
                work.with_index::<(&str, usize), _>(|keys| {
                    scan_pairs(text, entry, pair, work, |item, key, hash| {
                        let index = values.as_slice().len();
                        values.push(Value {
                            start: item.value_start,
                            end: item.end,
                            next: None,
                        })?;
                        // Link values by index so growing either buffer cannot invalidate a group.
                        if let Some((_, group)) =
                            keys.find(hash, |(other, _)| Ok(work.opaque(|| key == other)?))?
                        {
                            let group = &mut groups.as_mut_slice()[group];
                            values.as_mut_slice()[group.last].next = Some(index);
                            group.last = index;
                        } else {
                            keys.insert(hash, (key, groups.as_slice().len()))?;
                            groups.push(Group {
                                start: item.start,
                                key_end: item.key_end,
                                first: index,
                                last: index,
                            })?;
                        }
                        Ok(())
                    })
                })?;
                out.check_append(groups.as_slice().len())?;
                for group in groups.as_slice() {
                    out.entry(|key, array| {
                        key.borrow(source.region(group.start..group.key_end)?)?;
                        let mut current = Some(group.first);
                        while let Some(i) = current {
                            let value = values.as_slice()[i];
                            array.element(|slot| {
                                slot.borrow(source.region(value.start..value.end)?)
                            })?;
                            current = value.next;
                        }
                        Ok(())
                    })?;
                }
                Ok(RowResult::Value(()))
            })
        })
    }
}
