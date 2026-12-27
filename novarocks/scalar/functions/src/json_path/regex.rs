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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Installed SQL/JSON regular expressions.

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::ScalarStateAllocator;
use crate::json_value::JsonWork;
use crate::{AggregateStateAllocator, KernelFailure};
use allocator_api2::vec::Vec as HostVec;
use novarocks_function_types::json_path::JsonPathRegexFlags;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use std::sync::Arc;

mod class;
mod parse;
mod program;
mod search;
use crate::joni_unicode as unicode;

#[cfg(test)]
mod tests;

/// A user's invalid pattern stays in analysis. A refusal retains its original
/// compile-control or memory cause.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JsonRegexCompileError {
    Invalid(&'static str),
    Control(CompileControlError),
    Host(KernelFailure),
}

impl From<CompileControlError> for JsonRegexCompileError {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}

impl From<KernelFailure> for JsonRegexCompileError {
    fn from(cause: KernelFailure) -> Self {
        Self::Host(cause)
    }
}

type Stored<T> = HostVec<T, HostAggregateAllocator>;

/// The installed program owns its bytes under the allocator that authored
/// preparation. Each match uses the original row work for its own scratch.
pub struct PreparedJsonRegex {
    program: program::Program,
}

impl PreparedJsonRegex {
    pub fn compile(
        pattern: &str,
        flags: JsonPathRegexFlags,
        work: &mut CompileCheckpoints<'_>,
        host: Arc<dyn AggregateStateAllocator>,
    ) -> Result<Self, JsonRegexCompileError> {
        work.flush()?;
        let allocator = HostAggregateAllocator::try_new(host)?;
        let parsed = parse::parse(pattern, flags.extended, &allocator, work)?;
        let program = program::Program::compile(parsed, flags, &allocator, work)?;
        work.flush()?;
        Ok(Self { program })
    }

    pub fn is_match(&self, text: &str, work: &mut impl JsonWork) -> Result<bool, KernelFailure> {
        search::search(&self.program, text, work)
    }
}

fn next_capacity(capacity: usize) -> Result<usize, KernelFailure> {
    capacity
        .checked_mul(2)
        .map(|size| size.max(4))
        .ok_or(KernelFailure::ResourceExhausted)
}

fn append<T: Copy>(
    values: &mut Stored<T>,
    value: T,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, JsonRegexCompileError> {
    work.step()?;
    let index = values.len();
    if index == values.capacity() {
        let allocator = values.allocator();
        let mut replacement = HostVec::new_in(allocator.clone());
        let capacity = next_capacity(index)?;
        allocator.try_reserve_operation("SQL/JSON regular expression", || {
            replacement.try_reserve_exact(capacity)
        })?;
        for &old in values.iter() {
            work.step()?;
            replacement.push(old);
        }
        *values = replacement;
    }
    values.push(value);
    Ok(index)
}
