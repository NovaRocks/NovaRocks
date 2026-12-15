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

//! Hashes locate candidates only. SQL equality and output order remain the
//! caller's responsibility. Entries are positions or borrowed row values.
use super::{RowFailure, RowWork};
use crate::{
    KernelFailure, aggregate_host_allocator::HostAggregateAllocator, kernel_control::invalid,
};
use allocator_api2::vec::Vec as HostVec;
use hashbrown::HashTable;
use std::sync::Arc;

pub struct RowIndex<'row, 'control, T> {
    table: HashTable<(u64, T), HostAggregateAllocator>,
    allocator: HostAggregateAllocator,
    work: &'row RowWork<'control>,
}

impl RowWork<'_> {
    fn row_allocator(&self) -> Result<HostAggregateAllocator, KernelFailure> {
        let host = self
            .host
            .ok_or_else(|| invalid("row scratch requires an allocation host"))?;
        self.checkpoints.borrow_mut().flush()?;
        let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
        self.checkpoints.borrow_mut().flush()?;
        Ok(allocator)
    }

    /// Collect borrowed ranges or positions when only the successful entries
    /// need storage and the count is unknown until traversal finishes.
    pub fn with_buffer<T: Copy, O>(
        &self,
        run: impl FnOnce(&mut RowBuffer<'_, '_, T>) -> Result<O, RowFailure>,
    ) -> Result<O, RowFailure> {
        let mut buffer = RowBuffer {
            values: HostVec::new_in(self.row_allocator()?),
            work: self,
        };
        run(&mut buffer)
    }

    pub fn with_index<T: Copy, O>(
        &self,
        run: impl FnOnce(&mut RowIndex<'_, '_, T>) -> Result<O, RowFailure>,
    ) -> Result<O, RowFailure> {
        let allocator = self.row_allocator()?;
        let mut index = RowIndex {
            table: HashTable::new_in(allocator.clone()),
            allocator,
            work: self,
        };
        let result = run(&mut index)?;
        self.charge(index.table.len())?;
        Ok(result)
    }
}

impl<T: Copy> RowIndex<'_, '_, T> {
    pub fn find(
        &self,
        hash: u64,
        mut equal: impl FnMut(T) -> Result<bool, RowFailure>,
    ) -> Result<Option<T>, RowFailure> {
        self.work.charge(1)?;
        let mut error = None;
        let result = self.table.find(hash, |&(candidate, value)| {
            match self
                .work
                .charge(1)
                .map_err(RowFailure::from)
                .and_then(|()| {
                    if candidate == hash {
                        equal(value)
                    } else {
                        Ok(false)
                    }
                }) {
                Ok(matched) => matched,
                Err(cause) => {
                    error = Some(cause);
                    true
                }
            }
        });
        match error {
            Some(cause) => Err(cause),
            None => Ok(result.map(|&(_, value)| value)),
        }
    }
    pub fn insert(&mut self, hash: u64, value: T) -> Result<(), KernelFailure> {
        self.work.charge(1)?;
        if self.table.len() == self.table.capacity() {
            self.work.charge(self.table.len())?;
            self.work.checkpoints.borrow_mut().flush()?;
            self.table
                .try_reserve(1, |&(key, _)| key)
                .map_err(|_| self.allocator.take_failure())?;
            self.work.checkpoints.borrow_mut().flush()?;
        }
        self.table
            .insert_unique(hash, (hash, value), |&(key, _)| key);
        Ok(())
    }
}

pub struct RowBuffer<'row, 'control, T> {
    values: HostVec<T, HostAggregateAllocator>,
    work: &'row RowWork<'control>,
}

impl<T: Copy> RowBuffer<'_, '_, T> {
    pub fn push(&mut self, value: T) -> Result<(), KernelFailure> {
        self.work.charge(1)?;
        if self.values.len() == self.values.capacity() {
            self.work.charge(self.values.len())?;
            self.work.checkpoints.borrow_mut().flush()?;
            self.values
                .try_reserve(1)
                .map_err(|_| self.values.allocator().take_failure())?;
            self.work.checkpoints.borrow_mut().flush()?;
        }
        self.values.push(value);
        Ok(())
    }

    pub fn as_slice(&self) -> &[T] {
        &self.values
    }

    pub fn as_mut_slice(&mut self) -> &mut [T] {
        &mut self.values
    }
}
