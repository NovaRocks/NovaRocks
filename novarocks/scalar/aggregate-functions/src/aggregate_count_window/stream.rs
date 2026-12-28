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

//! Logical NULL is inspected once per reachable position. Closed partitions
//! may move either edge backwards. For growing windows, retire prefix entries
//! as soon as the lower bound advances.

use super::{CountObservation, CountValue, PreparedCountWindow, core};
use crate::aggregate_window_adapter::stream::{Retention, reserve_body};
use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::opaque_memory::OpaqueReservation;
use novarocks_functions::*;
use std::sync::Arc;

struct Counts {
    star: bool,
    retention: Retention,
    seen: usize,
    total: i64,
    // Inclusive prefix sums from base through seen-1, in a ring. The
    // boundary immediately preceding the first live slot is kept separately.
    base: usize,
    before: i64,
    head: usize,
    sums: HostVec<i64, HostAggregateAllocator>,
    advancing: bool,
    _body: OpaqueReservation,
}

pub(super) fn start(
    kernel: &PreparedCountWindow,
    class: WindowClass,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    control.checkpoint(0)?;
    let sums = HostVec::new_in(HostAggregateAllocator::try_new(host.clone())?);
    let body = reserve_body::<Counts>(host)?;
    Ok(Box::new(Counts {
        star: kernel.contract.logical_argument_types().len() == 0,
        retention: Retention::new(&kernel.contract, class),
        seen: 0,
        total: 0,
        base: 0,
        before: 0,
        head: 0,
        sums,
        advancing: false,
        _body: body,
    }))
}

impl Counts {
    fn prefix(&self, end: usize) -> i64 {
        if end == self.base {
            self.before
        } else if end == self.seen {
            self.total
        } else {
            self.sums[(self.head + (end - self.base) - 1) % self.sums.len()]
        }
    }
    fn retire(&mut self, start: usize) {
        if start >= self.seen {
            self.base = start;
            self.seen = start;
            self.before = self.total;
            self.head = 0;
        } else if start > self.base {
            self.before = self.prefix(start);
            self.head = (self.head + start - self.base) % self.sums.len();
            self.base = start;
        }
    }
    fn append(&mut self, contributes: bool) -> Result<(), KernelFailure> {
        self.total += i64::from(contributes);
        if !matches!(self.retention, Retention::Prefix) {
            let used = self.seen - self.base;
            if used == self.sums.len() {
                self.sums
                    .try_reserve(1)
                    .map_err(|_| self.sums.allocator().take_failure())?;
                if self.head != 0 {
                    self.sums.rotate_left(self.head);
                    self.head = 0;
                }
                self.sums.push(self.total);
            } else {
                let index = (self.head + used) % self.sums.len();
                self.sums[index] = self.total;
            }
        }
        self.seen += 1;
        Ok(())
    }
}
impl WindowRowCursor for Counts {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        let raw = row.frame.raw();
        i64::try_from(raw.end).map_err(|_| KernelFailure::ResourceExhausted)?;
        let count = if self.star {
            row.frame.segments().map(|r| (r.end - r.start) as i64).sum()
        } else {
            if matches!(self.retention, Retention::Sliding) {
                self.retire(raw.start);
            }
            while self.seen < raw.end {
                if self.advancing && !work.visit() {
                    return Ok(WindowProgress::Pending);
                }
                self.advancing = true;
                let contributes = work.with_contribution(self.seen, || {
                    let (array, index) = input.value(WindowArgument::Logical(0), self.seen)?;
                    let mut checks = EvaluationCheckpoints::new(control);
                    let value = core::contributes_observed(
                        CountValue {
                            array: array.as_ref(),
                            row: index,
                        },
                        &mut |observation| match observation {
                            CountObservation::Step => checks.step(),
                            CountObservation::OpaqueBoundary => checks.flush(),
                        },
                    )
                    .map_err(|err| match err {
                        core::CountVisitError::Control(cause) => cause,
                        core::CountVisitError::Invalid(source) => {
                            KernelFailure::from_domain(source)
                        }
                    });
                    checks.finish_result(value)
                })?;
                self.append(contributes)?;
            }
            self.advancing = false;
            row.frame
                .segments()
                .map(|r| self.prefix(r.end) - self.prefix(r.start))
                .sum()
        };
        Ok(WindowProgress::Complete(WindowRowResult::Int64(count)))
    }
    fn history(&self, _: WindowArgument) -> WindowHistory {
        WindowHistory {
            from: (!self.star).then_some(self.seen),
            selected: None,
        }
    }
}
