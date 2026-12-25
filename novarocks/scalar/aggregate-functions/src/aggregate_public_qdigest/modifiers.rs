// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Grouped DISTINCT and ORDER BY have Single lifetime across update batches.
//! FrameFold already supplies deduplicated, ordered positions for windows.

use super::*;
use allocator_api2::{boxed::Box as HostBox, vec::Vec as HostVec};
use hashbrown::{HashSet, hash_map::DefaultHashBuilder};
use novarocks_functions::aggregate_scalar::{
    ExtremaDirection, ScalarWork, StateRows, TrackedAggScalarValue,
    tracked_scalar_from_typed_array, tracked_scalar_heap_capacity,
};
use novarocks_functions::position_order::stable_positions;
use novarocks_functions::public_qdigest::{double_from_sortable, real_from_sortable};
use std::cmp::Ordering;

type Saved = Contribution<PublicQDigestBytes>;
pub(super) type Owned = HostBox<Modifiers, Allocator>;

pub(super) struct Modifiers {
    keys: HashSet<[i64; 3], DefaultHashBuilder, Allocator>,
    rows: StateRows<Option<TrackedAggScalarValue<Allocator>>, Allocator>,
    samples: HostVec<Saved, Allocator>,
    backing: usize,
}

impl Modifiers {
    pub(super) fn allocate(
        host: &Arc<dyn AggregateStateAllocator>,
    ) -> Result<Owned, KernelFailure> {
        let allocator = Allocator::try_new(Arc::clone(host))?;
        HostBox::try_new_in(
            Self {
                keys: HashSet::with_hasher_in(DefaultHashBuilder::default(), allocator.clone()),
                rows: StateRows::new(allocator.clone()),
                samples: HostVec::new_in(allocator.clone()),
                backing: 0,
            },
            allocator.clone(),
        )
        .map_err(|_| allocator.take_failure())
    }

    pub(super) fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.keys.allocator().metadata_bytes()
            + self.keys.raw_table().allocation_info().1.size()
            + self.rows.retained_bytes()
            + self.samples.capacity() * size_of::<Saved>()
            + self.backing
    }

    pub(super) fn admit(
        &mut self,
        domain: Domain,
        sample: &Contribution<&[u8]>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let Contribution::Sample {
            value,
            weight,
            accuracy,
        } = *sample
        else {
            return Err(invalid("merge does not accept DISTINCT digest keys"));
        };
        // The sortable value already canonicalizes NaNs. SQL groups signed
        // zeros together, but the first representative keeps its original bits.
        let key = match domain {
            Domain::Real if real_from_sortable(value) == 0.0 => 0,
            Domain::Double if double_from_sortable(value) == 0.0 => 0,
            _ => value,
        };
        let key = [key, weight, double_to_sortable(accuracy)];
        if self.keys.contains(&key) {
            return Ok(false);
        }
        if self.keys.len() == self.keys.capacity() {
            work.flush()?;
            self.keys
                .try_reserve(1)
                .map_err(|_| self.keys.allocator().take_failure())?;
            work.flush()?;
        }
        Ok(self.keys.insert(key))
    }

    pub(super) fn append<'a, 'b>(
        &mut self,
        sample: Contribution<&[u8]>,
        order: impl ExactSizeIterator<Item = (Input<'a>, &'b FunctionValueType)>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let allocator = self.samples.allocator().clone();
        let mut row = scratch(order.len(), &allocator)?;
        for ((array, position), ty) in order {
            work.step()?;
            let mut scalar = ScalarWork::new(Some(work));
            let value = tracked_scalar_from_typed_array(
                array,
                position,
                Some(ty.value_type()),
                &allocator,
                &mut scalar,
            )?;
            if let Some(key) = &value {
                self.backing += tracked_scalar_heap_capacity(key, &mut scalar)?;
            }
            row.push(value);
        }
        let saved = match sample {
            Contribution::Sample {
                value,
                weight,
                accuracy,
            } => Contribution::Sample {
                value,
                weight,
                accuracy,
            },
            Contribution::Digest(bytes) => {
                // Decode in the sorted order to preserve the first failing input.
                let mut copy = scratch(bytes.len(), &allocator)?;
                for chunk in bytes.chunks(MAX_UNOBSERVED_KERNEL_WORK as usize) {
                    work.advance(chunk.len())?;
                    copy.extend_from_slice(chunk);
                }
                self.backing += copy.capacity();
                Contribution::Digest(copy)
            }
        };
        work.flush()?;
        self.samples
            .try_reserve(1)
            .map_err(|_| allocator.take_failure())?;
        self.rows.append(row.into_iter())?;
        self.samples.push(saved);
        Ok(())
    }

    pub(super) fn fold_in_order(
        &self,
        kernel: &Kernel,
        host: &Arc<dyn AggregateStateAllocator>,
        allocator: &Allocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<PublicQDigest>, KernelFailure> {
        let mut positions = scratch(self.samples.len(), allocator)?;
        let mut temp = scratch(self.samples.len(), allocator)?;
        for i in 0..self.samples.len() {
            work.step()?;
            positions.push(i);
            temp.push(0);
        }
        // The group owns all order keys. Rebuilding Arrow columns here would
        // duplicate every variable-length key during finalization.
        stable_positions(&mut positions, &mut temp, work, |l, r, w| {
            let (left, right) = (self.rows.row(l), self.rows.row(r));
            for (index, (order, key)) in kernel.ordering.iter().enumerate() {
                w.step()?;
                let compared = match (left[index].as_ref(), right[index].as_ref()) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => {
                        if key.nulls_first {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (Some(_), None) => {
                        if key.nulls_first {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (a, b) => {
                        let ord = order.compare_retained(a, b, ExtremaDirection::Minimum, w)?;
                        if key.ascending { ord } else { ord.reverse() }
                    }
                };
                if compared != Ordering::Equal {
                    return Ok(compared);
                }
            }
            Ok(l.cmp(&r))
        })?;
        work.flush()?;
        let mut value = None;
        for &position in &positions {
            work.step()?;
            self.samples[position].apply(&mut value, host, work.control())?;
        }
        Ok(value)
    }
}
