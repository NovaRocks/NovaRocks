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

//! Controlled compilation and ordered matching for the two installed Trino pattern domains.

use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::pattern_memo::{ControlledPatternMemo, DeterministicPatternFailure};
use novarocks_functions::{AggregateStateAllocator, KernelFailure};
use std::sync::Arc;

mod batch;
mod parse;
mod program;
mod rows;
mod search;
#[cfg(test)]
mod tests;

use parse::PatternRejection;
use program::{Program, joni::JoniProgram};
use search::RegexpSearch;

pub(super) use batch::RegexpOperation;

// Design: ADR-0422 (docs/adr/ADR-0422-select-regexp-programs-by-bound-operation.md)
#[derive(Clone, Copy, PartialEq, Eq)]
enum PatternDomain {
    F10,
    Joni484,
}

enum CompiledPattern<'p> {
    Linear(Program<'p>),
    Joni(JoniProgram),
}

impl PatternDomain {
    fn compile<'p>(
        self,
        pattern: &'p str,
        width: Option<usize>,
        host: Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Result<CompiledPattern<'p>, PatternRejection>, KernelFailure> {
        if self == Self::F10 {
            return Ok(Program::compile(pattern, width, host, work)?.map(CompiledPattern::Linear));
        }
        // Only syntax with identical lexical rules can use the Thompson graph.
        // Its parser additionally proves consumption of every loop body and
        // excludes possessive and stacked quantifiers. Never cache a subset
        // diagnostic for the broader domain or recover a host refusal.
        if linear_candidate(pattern, work)? {
            match Program::compile(pattern, width, Arc::clone(&host), work)? {
                Ok(program) => return Ok(Ok(CompiledPattern::Linear(program))),
                Err(PatternRejection::Data(reason)) => {
                    return Ok(Err(PatternRejection::Data(reason)));
                }
                Err(PatternRejection::Capability(_)) => (),
            }
        }
        Ok(JoniProgram::compile(pattern, width, host, work)?.map(CompiledPattern::Joni))
    }
}

fn linear_candidate(
    pattern: &str,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    let mut bytes = pattern.bytes().peekable();
    let mut noncapturing = false;
    while let Some(byte) = bytes.next() {
        work.step()?;
        match byte {
            b'\\' | b'[' | b'{' | b'$' | b'^' => return Ok(false),
            b'(' if bytes.peek() == Some(&b'?') => {
                bytes.next();
                if bytes.next() != Some(b':') {
                    return Ok(false);
                }
                noncapturing = true;
            }
            // A plain group can expose a lazy repetition to reduction
            // by its enclosing quantifier, changing the first span.
            b'+' | b'*' | b'?' if noncapturing && bytes.peek() == Some(&b'?') => return Ok(false),
            _ => (),
        }
    }
    Ok(true)
}

struct PatternPrograms<'p> {
    // Fixed for the entire call, so the stored text alone keys the memo.
    domain: PatternDomain,
    pattern_width: Option<usize>,
    host: Arc<dyn AggregateStateAllocator>,
    memo: ControlledPatternMemo<'p, CompiledPattern<'p>, &'static str, &'static str>,
}

impl<'p> PatternPrograms<'p> {
    #[cfg(test)]
    fn try_new(host: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        Self::new(host, None, PatternDomain::F10)
    }

    fn new(
        host: Arc<dyn AggregateStateAllocator>,
        pattern_width: Option<usize>,
        domain: PatternDomain,
    ) -> Result<Self, KernelFailure> {
        Ok(Self {
            domain,
            pattern_width,
            memo: ControlledPatternMemo::try_new(Arc::clone(&host))?,
            host,
        })
    }

    fn get(
        &mut self,
        pattern: &'p str,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Result<&CompiledPattern<'p>, PatternRejection>, KernelFailure> {
        let host = &self.host;
        let outcome = self.memo.get_or_compile(pattern, work, |pattern, work| {
            self.domain
                .compile(pattern, self.pattern_width, Arc::clone(host), work)
                .map(|outcome| {
                    outcome.map_err(|rejection| match rejection {
                        PatternRejection::Data(message) => {
                            DeterministicPatternFailure::Data(message)
                        }
                        PatternRejection::Capability(message) => {
                            DeterministicPatternFailure::Capability(message)
                        }
                    })
                })
        })?;
        Ok(outcome.map_err(|rejection| match rejection {
            DeterministicPatternFailure::Data(message) => PatternRejection::Data(message),
            DeterministicPatternFailure::Capability(message) => {
                PatternRejection::Capability(message)
            }
        }))
    }
}

type Slots = [usize];
const NO_CAPTURE: usize = usize::MAX;

fn reserve<T>(
    capacity: usize,
    allocator: &HostAggregateAllocator,
) -> Result<HostVec<T, HostAggregateAllocator>, KernelFailure> {
    let mut values = HostVec::new_in(allocator.clone());
    values
        .try_reserve_exact(capacity)
        .map_err(|_| allocator.take_failure())?;
    Ok(values)
}

fn init<T: Copy>(
    len: usize,
    value: T,
    allocator: &HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<HostVec<T, HostAggregateAllocator>, KernelFailure> {
    let mut values = reserve(len, allocator)?;
    for _ in 0..len {
        work.step()?;
        values.push(value);
    }
    Ok(values)
}

fn copy_slots(
    from: &Slots,
    to: &mut Slots,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    for (slot, offset) in to.iter_mut().zip(from) {
        work.step()?;
        *slot = *offset;
    }
    Ok(())
}

/// Admit both buffers before growth and observe the copy while they coexist.
fn push_observed<T: Copy>(
    values: &mut HostVec<T, HostAggregateAllocator>,
    value: T,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    work.step()?;
    if values.len() == values.capacity() {
        let capacity = values
            .capacity()
            .checked_mul(2)
            .ok_or(KernelFailure::ResourceExhausted)?
            .max(4);
        let mut next = reserve(capacity, values.allocator())?;
        for stored in values.iter().copied() {
            work.step()?;
            next.push(stored);
        }
        *values = next;
    }
    values.push(value);
    Ok(())
}
