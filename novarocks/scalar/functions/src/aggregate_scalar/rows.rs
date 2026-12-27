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

//! A group records stable positions in its column's shared blocks. A row is
//! contiguous, even if a single wide row exceeds the normal block target.
use super::*;

#[derive(Debug)]
pub struct StateRows<T, A: ScalarStateAllocator> {
    runs: ScalarVec<Run<T, A>, A>,
    width: usize,
    rows: usize,
    payload_capacity: usize,
}

#[derive(Debug)]
struct Run<T, A: ScalarStateAllocator> {
    first: usize,
    cells: ScalarVec<T, A>,
}

impl<T, A: ScalarStateAllocator> StateRows<T, A> {
    pub fn new(allocator: A) -> Self {
        Self {
            runs: ScalarVec::new_in(allocator),
            width: 0,
            rows: 0,
            payload_capacity: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.rows
    }
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }
    pub fn retained_bytes(&self) -> usize {
        self.runs.capacity() * size_of::<Run<T, A>>() + self.payload_capacity
    }

    pub fn append(&mut self, row: impl ExactSizeIterator<Item = T>) -> Result<(), KernelFailure> {
        let width = row.len();
        if width == 0 || (self.width != 0 && width != self.width) {
            return Err(crate::kernel_control::invalid(
                "aggregate row width changed within a group",
            ));
        }
        let allocator = self.runs.allocator();
        if self
            .runs
            .last()
            .is_none_or(|r| r.cells.capacity() - r.cells.len() < width)
        {
            let limit = (64 * 1024 / size_of::<T>().max(1) / width).max(1);
            let rows = self
                .runs
                .last()
                .map_or(1, |r| ((self.rows - r.first) * 2).min(limit));
            let mut cells = ScalarVec::new_in(allocator.clone());
            allocator.try_reserve_operation("reserve aggregate run", || {
                cells.try_reserve_exact(rows * width)
            })?;
            let allocator = allocator.clone();
            allocator.try_reserve_operation("reserve aggregate run directory", || {
                if self.runs.is_empty() {
                    self.runs.try_reserve_exact(1)
                } else {
                    self.runs.try_reserve(1)
                }
            })?;
            self.payload_capacity += cells.capacity() * size_of::<T>();
            self.runs.push(Run {
                first: self.rows,
                cells,
            });
        }
        let cells = &mut self.runs.last_mut().expect("reserved run").cells;
        cells.extend(row);
        self.width = width;
        self.rows += 1;
        Ok(())
    }

    pub fn row(&self, index: usize) -> &[T] {
        let run = &self.runs[self.runs.partition_point(|run| run.first <= index) - 1];
        let start = (index - run.first) * self.width;
        &run.cells[start..start + self.width]
    }

    pub fn iter(&self) -> impl Iterator<Item = &[T]> {
        self.runs
            .iter()
            .flat_map(|run| run.cells.chunks_exact(self.width))
    }
}

/// An initialized, immutable range. Construction uses an exact fallible
/// reservation, so publishing the range cannot shrink or allocate.
#[derive(Debug)]
pub struct ScalarSlice<T, A: ScalarStateAllocator>(allocator_api2::boxed::Box<[T], A>);

impl<T, A: ScalarStateAllocator> ScalarSlice<T, A> {
    pub fn from_exact(values: ScalarVec<T, A>) -> Self {
        assert_eq!(values.capacity(), values.len());
        Self(values.into_boxed_slice())
    }

    pub fn as_slice(&self) -> &[T] {
        &self.0
    }
}
impl<T, A: ScalarStateAllocator> std::ops::Deref for ScalarSlice<T, A> {
    type Target = [T];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}
impl<'a, T, A: ScalarStateAllocator> IntoIterator for &'a ScalarSlice<T, A> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
impl<T: std::hash::Hash, A: ScalarStateAllocator> std::hash::Hash for ScalarSlice<T, A> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state)
    }
}
impl<T: PartialEq, A: ScalarStateAllocator> PartialEq for ScalarSlice<T, A> {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl<T: Eq, A: ScalarStateAllocator> Eq for ScalarSlice<T, A> {}
