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

//! The groups that an Aggregate node starts without input rows.

use super::*;

type Group = Box<[Option<i64>]>;

/// Add the items of the groups and return the backing that their source owns.
pub(super) fn count_encode(
    groups: &[Group],
    model: &mut Model,
    w: &mut CompileCheckpoints<'_>,
) -> Result<usize, Error> {
    model.items = add(model.items, groups.len())?;
    let mut known = bytes::<Group>(groups.len())?;
    for group in groups {
        model.items = add(model.items, group.len())?;
        known = add(known, bytes::<Option<i64>>(group.len())?)?;
        w.step()?;
    }
    Ok(known)
}

pub(super) fn request_encode(
    groups: &[Group],
    model: &mut Model,
    w: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    model.request::<wire::EmptyGroup>(groups.len(), 1)?;
    for group in groups {
        model.request::<wire::EmptyGroupKey>(group.len(), 1)?;
        w.step()?;
    }
    Ok(())
}

pub(super) fn encode(
    groups: &[Group],
    w: &mut CompileCheckpoints<'_>,
) -> Result<Vec<wire::EmptyGroup>, Error> {
    if groups.is_empty() {
        return Ok(Vec::new());
    }
    let mut output = reserve(groups.len(), w)?;
    for group in groups {
        let mut keys = reserve(group.len(), w)?;
        for constant in group {
            keys.push(wire::EmptyGroupKey {
                constant: *constant,
            });
            w.step()?;
        }
        output.push(wire::EmptyGroup { keys });
    }
    Ok(output)
}

/// Add the items of the groups and return the backing that their source owns.
pub(super) fn count_decode(
    groups: &[wire::EmptyGroup],
    capacity: usize,
    model: &mut Model,
    w: &mut CompileCheckpoints<'_>,
) -> Result<usize, Error> {
    model.items = add(model.items, groups.len())?;
    let mut known = bytes::<wire::EmptyGroup>(capacity)?;
    for group in groups {
        model.items = add(model.items, group.keys.len())?;
        known = add(known, bytes::<wire::EmptyGroupKey>(group.keys.capacity())?)?;
        w.step()?;
    }
    Ok(known)
}

pub(super) fn request_decode(
    groups: &[wire::EmptyGroup],
    model: &mut Model,
    w: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    model.request::<Group>(groups.len(), 2)?;
    for group in groups {
        model.request::<Option<i64>>(group.keys.len(), 2)?;
        w.step()?;
    }
    Ok(())
}

pub(super) fn decode(
    groups: &[wire::EmptyGroup],
    w: &mut CompileCheckpoints<'_>,
) -> Result<Box<[Group]>, Error> {
    if groups.is_empty() {
        return Ok(Box::default());
    }
    let mut output = reserve(groups.len(), w)?;
    for group in groups {
        let mut keys = reserve(group.keys.len(), w)?;
        for key in &group.keys {
            keys.push(key.constant);
            w.step()?;
        }
        output.push(boxed(keys, w)?);
    }
    boxed(output, w)
}
