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

use super::*;
use json_value::{Entries, Kind};
use kernel_reason::INVALID_FUNCTION_ARGUMENT;

pub(super) struct Array {
    pub null_on_null: bool,
}

pub(super) struct Object {
    pub null_on_null: bool,
    pub unique: bool,
}

impl RowFunction for Array {
    type Inputs = JsonArray;
    type Output = Json;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut JsonWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut guard = work.json()?;
        let frame = construct(values, false, self.null_on_null, &mut guard)?;
        writer.append(&frame)?;
        Ok(RowResult::Value(()))
    }
}

impl RowFunction for Object {
    type Inputs = JsonPairs;
    type Output = Json;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut JsonWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut guard = work.json()?;
        let frame = construct(values, true, self.null_on_null, &mut guard)?;
        if self.unique {
            validate_unique(Node::from_root(&frame).map_err(corrupt)?, &mut guard)?;
        }
        writer.append(&frame)?;
        Ok(RowResult::Value(()))
    }
}

fn construct(
    values: JsonValues<'_, '_>,
    object: bool,
    null_on_null: bool,
    work: &mut impl JsonWork,
) -> Result<Vec<u8>, RowFailure> {
    // Check each key before its value and all members before depth or size.
    // Subsequent passes revisit immutable slots without a per-row member Vec.
    for index in 0..values.len() {
        if object && values.key(index)?.is_none() {
            return Err(data(
                INVALID_FUNCTION_ARGUMENT,
                "Null key is not valid in JSON_OBJECT",
            ));
        }
        if let Some(frame) = values.value(index)? {
            Node::from_root(frame).map_err(corrupt)?;
        }
    }
    json_value::encode_members(object, work, || {
        (0..values.len()).filter_map(|index| {
            let member = || -> Result<_, JsonError> {
                let key = if object { values.key(index)? } else { None };
                let value = values.value(index)?.map(Node::from_root).transpose()?;
                Ok((value.is_some() || null_on_null).then_some((key, value)))
            };
            member().transpose()
        })
    })
    .map_err(|error| item_failure(error, INVALID_FUNCTION_ARGUMENT))
}

fn validate_unique(root: Node<'_>, work: &mut impl JsonWork) -> Result<(), RowFailure> {
    let mut grant = None;
    let mut stack = Vec::<Entries<'_>>::new();
    let mut node = Some(root);
    loop {
        if let Some(value) = node.take() {
            work.step()?;
            let container = match value.kind().map_err(corrupt)? {
                Kind::Object(container) => {
                    let unique = container
                        .has_unique_keys_observed(&mut || work.step())
                        .map_err(|error| match error {
                            ObservedError::Value(cause) => corrupt(cause),
                            ObservedError::Control(cause) => cause.into(),
                        })?;
                    if !unique {
                        return Err(data(
                            INVALID_FUNCTION_ARGUMENT,
                            "Duplicate key is not valid in JSON_OBJECT WITH UNIQUE KEYS",
                        ));
                    }
                    Some(container)
                }
                Kind::Array(container) => Some(container),
                _ => None,
            };
            if let Some(container) = container {
                if stack.len() == stack.capacity() {
                    let capacity = stack
                        .capacity()
                        .checked_mul(2)
                        .ok_or(KernelFailure::ResourceExhausted)?
                        .max(1);
                    let bytes = capacity
                        .checked_mul(size_of::<Entries<'_>>())
                        .ok_or(KernelFailure::ResourceExhausted)?;
                    let next_grant = work.reserve(bytes)?;
                    stack
                        .try_reserve_exact(capacity - stack.len())
                        .map_err(|_| KernelFailure::ResourceExhausted)?;
                    grant = Some(next_grant);
                }
                stack.push(container.entries());
            }
        }
        while let Some(entries) = stack.last_mut() {
            work.step()?;
            if let Some(entry) = entries.next() {
                node = Some(entry.map_err(corrupt)?.value);
                break;
            }
            stack.pop();
        }
        if node.is_none() {
            break;
        }
    }
    drop(stack);
    drop(grant);
    Ok(())
}
