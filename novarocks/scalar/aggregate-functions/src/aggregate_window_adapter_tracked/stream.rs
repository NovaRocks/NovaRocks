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
//! Frame modifiers first form an ordered sequence of partition positions.
//! A duplicate still consumes an input visit. Scratch initialization, merge,
//! copy-back and the actual updates resume independently of that scan.

use super::*;
use crate::aggregate_window_adapter::stream::{Fold, reserve_body};
use novarocks_functions::position_order::PositionMerge;

pub(super) fn start<S: Strategy, A: WindowAccumulator + Send + 'static>(
    prepared: Arc<PreparedTrackedWindow<S>>,
    class: WindowClass,
    host: Arc<dyn AggregateStateAllocator>,
    state: A,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    if !prepared.owner.contract().distinct() && prepared.ordering.is_empty() {
        return Ok(Fold::boxed(state, prepared.as_ref(), class, host)?);
    }
    let allocator = HostAggregateAllocator::try_new(host.clone())?;
    let body = reserve_body::<Modified<S, A>>(host)?;
    let rows = FrameScratch::new(&allocator)?;
    let json = prepared
        .json_distinct
        .then(|| WindowJsonKeys::new(&allocator));
    Ok(Box::new(Modified {
        state,
        prepared,
        allocator,
        rows,
        json,
        scan: None,
        update: None,
        last: None,
        _body: body,
    }))
}

struct Scan {
    segment: usize,
    next: usize,
    merge: PositionMerge,
}
struct Modified<S: Strategy, A> {
    state: A,
    prepared: Arc<PreparedTrackedWindow<S>>,
    allocator: HostAggregateAllocator,
    rows: FrameScratch,
    json: Option<WindowJsonKeys>,
    scan: Option<Scan>,
    update: Option<usize>,
    last: Option<(usize, WindowRowResult)>,
    _body: OpaqueReservation,
}

impl<S: Strategy, A: WindowAccumulator + Send> WindowRowCursor for Modified<S, A> {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        if self.update.is_none() {
            let ordered = !self.prepared.ordering.is_empty();
            let change = WindowFrameUpdate::between(self.rows.last, row.frame, ordered);
            if let Some((position, value)) = &mut self.last
                && (*position == row.position || change.reuse_result(self.prepared.finalization()))
            {
                *position = row.position;
                return Ok(WindowProgress::Complete(value.clone()));
            }
            self.last = None;
            self.rows.last = None;
            let scan_start = match change {
                WindowFrameUpdate::Rebuild => {
                    self.state.reset(control)?;
                    self.rows.rows.clear();
                    self.rows.index.clear();
                    if let Some(keys) = &mut self.json {
                        keys.keys.clear();
                        keys.backing_bytes = 0;
                    }
                    self.rows.temporary.clear();
                    Some(row.frame.raw().start)
                }
                WindowFrameUpdate::Append(range) => Some(range.start),
                WindowFrameUpdate::Unchanged => None,
            };
            self.update = Some(self.rows.rows.len());
            self.scan = scan_start.map(|next| Scan {
                segment: 0,
                next,
                merge: PositionMerge::default(),
            });
        }
        if let Some(scan) = &mut self.scan {
            let selector = Selector {
                input,
                allocator: &self.allocator,
                prepared: &self.prepared,
            };
            let progress = observed(control, |work, _| {
                selector.fill(
                    &mut self.rows,
                    self.json.as_mut(),
                    scan,
                    row.frame,
                    visits,
                    work,
                )
            })?;
            if progress == WindowProgress::Pending {
                return Ok(WindowProgress::Pending);
            }
            self.scan = None;
        }
        let offset = self.update.as_mut().expect("started aggregate update");
        while let Some(&position) = self.rows.rows.get(*offset) {
            if !visits.visit() {
                return Ok(WindowProgress::Pending);
            }
            visits.with_contribution(position, || self.state.add(input, position, control))?;
            *offset += 1;
        }
        let value = self.state.finish(input, row, control)?;
        self.update = None;
        self.rows.last = Some(row.frame);
        self.last = Some((row.position, value.clone()));
        Ok(WindowProgress::Complete(value))
    }
    fn history(&self, _: WindowArgument) -> WindowHistory {
        // Modifiers can revisit any retained representative or ordering key.
        WindowHistory {
            from: Some(0),
            selected: None,
        }
    }
}

struct Selector<'a, S> {
    input: &'a dyn WindowInputView,
    allocator: &'a HostAggregateAllocator,
    prepared: &'a PreparedTrackedWindow<S>,
}

impl<S: Strategy> Selector<'_, S> {
    fn fill(
        &self,
        scratch: &mut FrameScratch,
        mut json: Option<&mut WindowJsonKeys>,
        scan: &mut Scan,
        frame: WindowFrameRows,
        visits: &mut WindowWork<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<WindowProgress<()>, KernelFailure> {
        for segment in frame.segments().skip(scan.segment) {
            scan.next = scan.next.max(segment.start);
            while scan.next < segment.end {
                if !visits.visit() {
                    return Ok(WindowProgress::Pending);
                }
                let position = scan.next;
                work.step()?;
                if !self.prepared.owner.contract().distinct()
                    || visits.with_contribution(position, || {
                        self.insert(&mut scratch.index, json.as_deref_mut(), position, work)
                    })?
                {
                    scratch
                        .rows
                        .try_reserve(1)
                        .map_err(|_| self.allocator.take_failure())?;
                    scratch.rows.push(position);
                }
                scan.next += 1;
            }
            scan.segment += 1;
        }
        if self.prepared.ordering.is_empty() {
            return Ok(WindowProgress::Complete(()));
        }
        while scratch.temporary.len() < scratch.rows.len() {
            let granted = visits.take(scratch.rows.len() - scratch.temporary.len());
            if granted == 0 {
                return Ok(WindowProgress::Pending);
            }
            work.advance(granted)?;
            scratch
                .temporary
                .try_reserve(granted)
                .map_err(|_| self.allocator.take_failure())?;
            scratch
                .temporary
                .resize(scratch.temporary.len() + granted, 0);
        }
        scan.merge.advance(
            &mut scratch.rows,
            &mut scratch.temporary,
            visits,
            work,
            |left, right, work| self.compare(left, right, work),
        )
    }

    fn compare(
        &self,
        left: usize,
        right: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Ordering, KernelFailure> {
        for (i, (recipe, order)) in self.prepared.ordering.iter().enumerate() {
            work.step()?;
            let channel = WindowArgument::Order(i);
            let (a, x) = self.input.value(channel, left)?;
            let (b, y) = self.input.value(channel, right)?;
            let a = recipe
                .bind(a, KeyRows::Range(x..x + 1), &mut |n| work.advance(n))
                .map_err(key_failure)?;
            let b = recipe
                .bind(b, KeyRows::Range(y..y + 1), &mut |n| work.advance(n))
                .map_err(key_failure)?;
            let ord = a
                .compare(x, &b, y, *order, &mut |n| work.advance(n))
                .map_err(key_failure)?;
            if ord != Ordering::Equal {
                return Ok(ord);
            }
        }
        Ok(left.cmp(&right))
    }

    fn key(
        &self,
        i: usize,
        position: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(BoundKeyArray<'_>, usize), KernelFailure> {
        let n = self.prepared.contract.logical_argument_types().len();
        let channel = if i < n {
            WindowArgument::Logical(i)
        } else {
            WindowArgument::Order(i - n)
        };
        let (array, index) = self.input.value(channel, position)?;
        let value = self.prepared.keys[i]
            .bind_observed(array, KeyRows::Range(index..index + 1), &mut |n| {
                observe_eval(n, work)
            })
            .map_err(key_failure)?;
        Ok((value, index))
    }
    fn insert(
        &self,
        index: &mut RawTable<KeyEntry, HostAggregateAllocator>,
        mut json: Option<&mut WindowJsonKeys>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let hash = if let Some(keys) = json.as_deref_mut() {
            let (array, i) = self.input.value(WindowArgument::Logical(0), row)?;
            let array = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    internal("ARRAY_AGG DISTINCT window JSON channel is not LargeBinary")
                })?;
            keys.prepare_value(array, i, row, self.allocator, work)?
        } else {
            let mut hash = std::hash::DefaultHasher::new();
            for (i, recipe) in self.prepared.keys.iter().enumerate() {
                let (values, physical) = self.key(i, row, work)?;
                let key = recipe
                    .hash_collection_key(
                        &values,
                        physical,
                        Some(
                            &mut novarocks_functions::json_canonical::JsonPreparedKeys::new(
                                self.allocator,
                                work.control(),
                            ),
                        ),
                        &mut |n| observe_eval(n, work),
                        &mut |v, w| {
                            novarocks_functions::variant_value::relation::hash_in(
                                v,
                                KEY_HASH,
                                self.allocator,
                                w,
                            )
                        },
                    )
                    .map_err(key_failure)?;
                hash.write_u64(key.hash);
            }
            hash.finish()
        };
        let mut failure = None;
        let existing = index
            .get(hash, |entry| {
                if entry.hash != hash || failure.is_some() {
                    return false;
                }
                match self.same(json.as_deref(), row, entry.row, work) {
                    Ok(same) => same,
                    Err(cause) => {
                        failure = Some(cause);
                        false
                    }
                }
            })
            .is_some();
        if let Some(cause) = failure {
            return Err(cause);
        }
        if existing {
            if let Some(keys) = json
                && let Some(key) = keys.keys.remove(&row)
            {
                keys.backing_bytes -= key.retained_bytes();
            }
            return Ok(false);
        }
        index
            .try_reserve(1, |entry| entry.hash)
            .map_err(|_| self.allocator.take_failure())?;
        index.insert(hash, KeyEntry { hash, row }, |entry| entry.hash);
        Ok(true)
    }
    fn same(
        &self,
        json: Option<&WindowJsonKeys>,
        left: usize,
        right: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        if let Some(keys) = json {
            // Only actual SQL NULLs have no prepared key after insertion.
            return match (keys.keys.get(&left), keys.keys.get(&right)) {
                (Some(a), Some(b)) => {
                    work.flush()?;
                    a.equals(b, work.control())
                }
                (None, None) => Ok(true),
                _ => Ok(false),
            };
        }
        for (i, recipe) in self.prepared.keys.iter().enumerate() {
            let (a, x) = self.key(i, left, work)?;
            let (b, y) = self.key(i, right, work)?;
            let comparison = recipe
                .compare_collection_keys(
                    &a,
                    &b,
                    (x, y),
                    self.allocator,
                    Some(
                        &mut novarocks_functions::json_canonical::JsonPreparedKeys::new(
                            self.allocator,
                            work.control(),
                        ),
                    ),
                    &mut |n| observe_eval(n, work),
                    &mut |a, b, w| {
                        novarocks_functions::variant_value::relation::equal_in(
                            a,
                            b,
                            self.allocator,
                            w,
                        )
                    },
                    &mut |v, w| {
                        novarocks_functions::variant_value::relation::hash_in(
                            v,
                            KEY_HASH,
                            self.allocator,
                            w,
                        )
                    },
                )
                .map_err(key_failure)?;
            match comparison {
                KeyComparison::True => {}
                KeyComparison::False => return Ok(false),
                _ => return Err(internal("IDENTICAL aggregate window key was indeterminate")),
            }
        }
        Ok(true)
    }
}
