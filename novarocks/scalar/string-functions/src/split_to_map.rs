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
        row::{Map, NestedWriter, RowFailure, RowFunction, RowInputs, RowResult, RowWork, Text},
    },
    string_split_part_core::find_subslice_observed,
};

use super::{MayRaise, Profile, Public, invalid_argument};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let profile = Profile::new("split_to_map", "scalar-rows-profile-v1")?;
    let split = profile.row(
        vec![TypeSpec::Utf8; 3],
        TypeSpec::Map(Box::new(TypeSpec::Utf8), Box::new(TypeSpec::Utf8)),
        MayRaise,
        SplitToMap,
    );
    profile.install(builder, Public, vec![split])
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

        let text = source.as_str()?;
        work.with_buffer(|pairs| {
            work.with_index(|keys| {
                let mut start = 0;
                while start < text.len() {
                    work.charge(1)?;
                    let end = find(&text[start..], entry, work)?
                        .map_or(text.len(), |offset| start + offset);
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
                    if keys
                        .find(hash, |other| Ok(work.opaque(|| key == other)?))?
                        .is_some()
                    {
                        return Err(invalid_argument("Duplicate keys are not allowed"));
                    }
                    keys.insert(hash, key)?;
                    pairs.push(Pair {
                        start,
                        key_end,
                        value_start,
                        end,
                    })?;
                    if end == text.len() {
                        break;
                    }
                    start = end + entry.len();
                }
                Ok(())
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
