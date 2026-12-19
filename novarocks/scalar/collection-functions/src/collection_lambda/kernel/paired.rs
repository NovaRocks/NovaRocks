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

//! Two independently selected inputs. Only the current parent needs an index.
//! A map probe cannot cross an outstanding callback, even for a pure body.
// Design: ADR-0349 (docs/adr/ADR-0349-order-collection-inputs-and-map-probes.md)
use super::*;
use novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE;
use novarocks_functions::authoring::row::CollectionKeyWork;
use novarocks_value_arrays::hash_eq::KeyLookup;

struct RightIndex {
    slots: Scratch<Option<usize>>,
    matched: Scratch<bool>,
}

impl RightIndex {
    fn new(
        len: usize,
        storage: &Storage,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        // Like SqlMap, keep a vacant slot at the end of every probe chain.
        let size = len.checked_mul(2).ok_or(KernelFailure::ResourceExhausted)?;
        let mut slots = storage.vec(size)?;
        let mut matched = storage.vec(len)?;
        for _ in 0..len {
            work.step()?;
            slots.push(None);
            slots.push(None);
            matched.push(false);
        }
        Ok(Self { slots, matched })
    }
    fn start(&self, hash: u64) -> usize {
        novarocks_value_arrays::hash_eq::trino_map_slot(hash, self.slots.len())
    }
    fn insert(
        &mut self,
        hash: u64,
        position: usize,
        observe: &mut impl FnMut(usize) -> Result<(), KernelFailure>,
    ) -> Result<(), KernelFailure> {
        let mut slot = self.start(hash);
        while self.slots[slot].is_some() {
            observe(1)?;
            slot = (slot + 1) % self.slots.len();
        }
        self.slots[slot] = Some(position);
        Ok(())
    }
    fn probe(
        slots: &[Option<usize>],
        hash: u64,
        mut compare: impl FnMut(usize) -> Result<KeyComparison, KernelFailure>,
    ) -> Result<KeyLookup, KernelFailure> {
        let mut slot = novarocks_value_arrays::hash_eq::trino_map_slot(hash, slots.len());
        while let Some(position) = slots[slot] {
            match compare(position)? {
                KeyComparison::True => return Ok(KeyLookup::Found(position)),
                KeyComparison::False => slot = (slot + 1) % slots.len(),
                KeyComparison::Unknown | KeyComparison::Indeterminate => {
                    return Ok(KeyLookup::Indeterminate);
                }
            }
        }
        Ok(KeyLookup::Missing)
    }
}

struct Inputs {
    columns: Columns,
    ranges: Scratch<Option<Range<usize>>>,
    padding: Option<ArrayRef>,
}
impl Inputs {
    fn values(&self) -> &ArrayRef {
        match &self.columns {
            Columns::List(values) => values,
            Columns::Map([_, values]) => values,
        }
    }
    fn argument(
        &mut self,
        present: bool,
        storage: &Storage,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        if present {
            return Ok(Arc::clone(self.values()));
        }
        if let Some(array) = &self.padding {
            return Ok(Arc::clone(array));
        }
        let array = array_from_segments_in(
            std::slice::from_ref(self.values()),
            &[ExtendSegment {
                source: 0,
                start: 0,
                len: 0,
                repeats: 1,
                nulls: 1,
            }],
            1,
            &storage.host,
            &storage.allocator,
            work,
        )?;
        self.padding = Some(Arc::clone(&array));
        Ok(array)
    }
}

pub(super) struct Paired<'input> {
    selection: Selection<'input>,
    contract: Arc<HigherOrderCallContract>,
    recipe: Recipe,
    left: Inputs,
    right: Inputs,
    parents: Scratch<Parent<'input>>,
    parent: usize,
    index: Option<RightIndex>,
    storage: Storage,
    _invocation: OpaqueReservation,
}

impl<'input> Paired<'input> {
    pub(super) fn new(
        input: HigherOrderCallInput<'_, 'input>,
        contract: Arc<HigherOrderCallContract>,
        recipe: Recipe,
        storage: Storage,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        let _invocation = storage.reserve(size_of::<Self>())?;
        let selection = input.selection();
        let [left, right] = input.arguments() else {
            return Err(invalid("zip requires two selected collections"));
        };
        let mut read = |arg: &novarocks_functions::EvaluatedArgument<'_>| {
            let array = arg.array();
            let offsets = source_ranges(array)?;
            let mut ranges = storage.vec(selection.len())?;
            for (parent, row) in selection.iter().enumerate() {
                ranges.push(parent_range(
                    array,
                    offsets,
                    arg.value_row(parent, row),
                    work,
                )?);
            }
            Ok::<_, KernelFailure>(Inputs {
                columns: Columns::from_input(array)?,
                ranges,
                padding: None,
            })
        };
        let left = read(left)?;
        let right = read(right)?;
        let mut parents = storage.vec(selection.len())?;
        for (l, r) in left.ranges.iter().zip(&right.ranges) {
            work.step()?;
            let range = match (l, r) {
                (Some(a), Some(b)) => Some(
                    0..if recipe.operation == Operation::MapZip {
                        a.len()
                            .checked_add(b.len())
                            .ok_or(KernelFailure::ResourceExhausted)?
                    } else {
                        a.len().max(b.len())
                    },
                ),
                _ => None,
            };
            parents.push(Parent::new(range, &storage)?);
        }
        Ok(Self {
            selection,
            contract,
            recipe,
            left,
            right,
            parents,
            parent: 0,
            index: None,
            storage,
            _invocation,
        })
    }

    fn lookup(
        &mut self,
        left: usize,
        right: Range<usize>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<KeyLookup, KernelFailure> {
        if right.is_empty() {
            return Ok(KeyLookup::Missing);
        }
        let keys = self
            .recipe
            .keys
            .as_ref()
            .ok_or_else(|| invalid("nonempty map has no key equality"))?;
        let mut scratch = CollectionKeyWork::new(
            &self.storage.allocator,
            work.control(),
            keys.has_json_leaves(),
        );
        let mut observe = |units| {
            if units == 0 {
                work.flush()
            } else {
                work.advance(units)
            }
        };
        let r = keys
            .bind_observed(
                &self.right.columns.batch_sources()[0],
                KeyRows::Range(right.clone()),
                &mut observe,
            )
            .map_err(key_failure)?;
        if self.index.is_none() {
            let mut index = RightIndex::new(right.len(), &self.storage, work)?;
            let mut observe = |units| {
                if units == 0 {
                    work.flush()
                } else {
                    work.advance(units)
                }
            };
            for position in right.clone() {
                observe(1)?;
                let hash = scratch.probe_hash(keys, &r, position, &mut observe)?;
                index.insert(hash, position, &mut observe)?;
            }
            self.index = Some(index);
        }
        let index = self.index.as_mut().expect("right index initialized");
        let mut observe = |units| {
            if units == 0 {
                work.flush()
            } else {
                work.advance(units)
            }
        };
        let l = keys
            .bind_observed(
                &self.left.columns.batch_sources()[0],
                KeyRows::Range(left..left + 1),
                &mut observe,
            )
            .map_err(key_failure)?;
        let hash = scratch.probe_hash(keys, &l, left, &mut observe)?;
        let found = RightIndex::probe(&index.slots, hash, |other| {
            observe(1)?;
            scratch.compare_probe(keys, &r, &l, (other, left), &mut observe)
        })?;
        if let KeyLookup::Found(other) = found {
            index.matched[other - right.start] = true;
        }
        Ok(found)
    }

    fn request(
        &mut self,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<LambdaBodyBatch>, KernelFailure> {
        while self.parent < self.parents.len() {
            work.step()?;
            let parent = self.parent;
            let row = &self.parents[parent];
            if !row.active() {
                self.index = None;
                self.parent += 1;
                continue;
            }
            let i = row.next;
            let a = self.left.ranges[parent].clone().expect("active left input");
            let b = self.right.ranges[parent]
                .clone()
                .expect("active right input");
            if self.recipe.operation == Operation::Zip {
                let left = self.left.argument(i < a.len(), &self.storage, work)?;
                let right = self.right.argument(i < b.len(), &self.storage, work)?;
                // A batch may share a single typed NULL source after one side runs out.
                let boundary = if i < a.len().min(b.len()) {
                    a.len().min(b.len())
                } else {
                    row.end
                };
                let count = if self.recipe.certain_range {
                    (boundary - i).min(BATCH_ROWS)
                } else {
                    1
                };
                let mut batch =
                    LambdaBodyBatchBuilder::try_new(&self.storage.host, &[left, right], count)?;
                for pos in i..i + count {
                    work.step()?;
                    batch.push(
                        parent,
                        &[
                            if pos < a.len() { a.start + pos } else { 0 },
                            if pos < b.len() { b.start + pos } else { 0 },
                        ],
                    )?;
                }
                return Ok(Some(batch.finish()));
            }
            let (key, position, left, right) = if i < a.len() {
                let position = a.start + i;
                let other = match self.lookup(position, b, work)? {
                    KeyLookup::Found(pos) => Some(pos),
                    KeyLookup::Missing => None,
                    KeyLookup::Indeterminate => {
                        self.parents[parent].fail(ParentError::Own(
                            RowDataError::with_static_reason(
                                parent,
                                DataFailureReason::Domain(MAP_KEY_INDETERMINATE),
                                "Map key comparison is indeterminate",
                            ),
                        ));
                        continue;
                    }
                };
                (
                    Arc::clone(&self.left.columns.batch_sources()[0]),
                    position,
                    Some(position),
                    other,
                )
            } else {
                let offset = i - a.len();
                if self
                    .index
                    .as_ref()
                    .is_some_and(|index| index.matched[offset])
                {
                    self.parents[parent].next += 1;
                    continue;
                }
                let position = b.start + offset;
                (
                    Arc::clone(&self.right.columns.batch_sources()[0]),
                    position,
                    None,
                    Some(position),
                )
            };
            let args = [
                key,
                self.left.argument(left.is_some(), &self.storage, work)?,
                self.right.argument(right.is_some(), &self.storage, work)?,
            ];
            let mut batch = LambdaBodyBatchBuilder::try_new(&self.storage.host, &args, 1)?;
            batch.push(parent, &[position, left.unwrap_or(0), right.unwrap_or(0)])?;
            return Ok(Some(batch.finish()));
        }
        Ok(None)
    }

    fn consume(
        &mut self,
        output: &LambdaBodyBatchOutput<'input>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let row = &mut self.parents[self.parent];
        if !output.errors().is_empty() {
            row.fail(required_error(output, 0)?);
            return Ok(());
        }
        let map = self.recipe.operation == Operation::MapZip;
        if map {
            let key = output
                .batch()
                .parameter_position(0, 0)
                .ok_or_else(|| internal("missing map callback key"))?;
            emit(
                &mut row.pieces[0],
                &output.batch().parameter_sources()[0],
                key,
                &self.storage,
            )?;
        }
        for pos in 0..output.values().len() {
            work.step()?;
            emit(
                &mut row.pieces[usize::from(map)],
                output.values(),
                pos,
                &self.storage,
            )?;
            row.length += 1;
            row.next += 1;
        }
        Ok(())
    }
}
impl<'input> HigherOrderCall<'input> for Paired<'input> {
    fn advance(
        &mut self,
        completed: Option<LambdaBodyBatchOutput<'input>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<HigherOrderStep<'input>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        if let Some(output) = completed {
            self.consume(&output, &mut work)?;
        }
        let step = if let Some(batch) = self.request(&mut work)? {
            HigherOrderStep::Request {
                ordinal: 2,
                batch: batch,
            }
        } else {
            let ty = self.contract.result_type().data_type();
            let result = collection_output(ty, &self.parents, &self.storage, &mut work)?;
            HigherOrderStep::Complete(finish_output(
                self.selection,
                ty,
                result,
                self.parents.iter_mut().filter_map(|row| row.error.take()),
                &self.storage,
                &mut work,
            )?)
        };
        work.finish()?;
        Ok(step)
    }
    fn instance_retained_bytes(&self) -> usize {
        size_of::<Instance>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn occupied_slots_are_visited_in_order_across_wraparound() {
        let slots = [Some(1), None, None, Some(0)];
        let mut visited = vec![];
        let found = RightIndex::probe(&slots, 0xffff_ffff, |pos| {
            visited.push(pos);
            Ok(if pos == 0 {
                KeyComparison::False
            } else {
                KeyComparison::True
            })
        })
        .unwrap();
        assert_eq!(found, KeyLookup::Found(1));
        assert_eq!(visited, [0, 1]);
        let mut calls = 0;
        assert_eq!(
            RightIndex::probe(&slots, 0xffff_ffff, |_| {
                calls += 1;
                Ok(KeyComparison::Unknown)
            })
            .unwrap(),
            KeyLookup::Indeterminate
        );
        assert_eq!(calls, 1);
        assert_eq!(
            RightIndex::probe(&slots, 0x4000_0000, |_| panic!("empty slot")).unwrap(),
            KeyLookup::Missing
        );
    }
}
