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

//! Real allocation for the original child-reference table constructors.
//! The allocator receives each actual allocate/grow/deallocate Layout. No
//! source stock, row estimate or separate memory wallet authorizes these tables.
use super::CopyError;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use allocator_api2::vec::Vec as HostVec;
use std::ops::{Deref, DerefMut};

pub(super) enum ChildScratchVec<T> {
    Original(Vec<T>),
    Hosted(HostVec<T, HostAggregateAllocator>),
}
impl<T> From<Vec<T>> for ChildScratchVec<T> {
    fn from(values: Vec<T>) -> Self {
        Self::Original(values)
    }
}
impl<T> FromIterator<T> for ChildScratchVec<T> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        Self::Original(values.into_iter().collect())
    }
}
impl<T> ChildScratchVec<T> {
    pub(super) fn try_with_capacity_observed<E: From<CopyError>>(
        capacity: usize,
        allocator: Option<&HostAggregateAllocator>,
        request: &mut Option<&mut dyn FnMut(std::alloc::Layout) -> Result<(), E>>,
    ) -> Result<Self, E> {
        if allocator.is_none()
            && capacity != 0
            && size_of::<T>() != 0
            && let Some(request) = request
        {
            request(
                std::alloc::Layout::array::<T>(capacity)
                    .map_err(|source| CopyError::layout::<T>(capacity, source))?,
            )?;
        }
        Self::try_with_capacity(capacity, allocator).map_err(Into::into)
    }
    pub(super) fn try_push_observed<E: From<CopyError>>(
        &mut self,
        value: T,
        request: &mut Option<&mut dyn FnMut(std::alloc::Layout) -> Result<(), E>>,
    ) -> Result<(), E> {
        if let Self::Original(values) = self {
            return Self::push_original(values, value, request);
        }
        self.try_push(value).map_err(Into::into)
    }
    fn push_original<E: From<CopyError>>(
        values: &mut Vec<T>,
        value: T,
        request: &mut Option<&mut dyn FnMut(std::alloc::Layout) -> Result<(), E>>,
    ) -> Result<(), E> {
        if values.len() == values.capacity() {
            let growth = novarocks_scalar_types::owned_resources::vec::push_growth(values)
                .map_err(|cause| CopyError::Control(crate::KernelFailure::from_domain(cause)))?;
            if let Some(layout) = growth.requested_backing {
                if let Some(request) = request {
                    request(layout)?;
                }
                values
                    .try_reserve_exact(growth.requested_capacity - values.len())
                    .map_err(|source| {
                        CopyError::Control(crate::KernelFailure::from_domain(
                            crate::allocation_failure::AllocationRefusal::new(
                                "copy child scratch growth",
                                source,
                            ),
                        ))
                    })?;
            }
        }
        values.push(value);
        Ok(())
    }

    pub(super) fn try_with_capacity(
        capacity: usize,
        allocator: Option<&HostAggregateAllocator>,
    ) -> Result<Self, CopyError> {
        match allocator {
            None => {
                std::alloc::Layout::array::<T>(capacity)
                    .map_err(|source| CopyError::layout::<T>(capacity, source))?;
                let mut values = Vec::new();
                values.try_reserve_exact(capacity).map_err(|source| {
                    CopyError::Control(crate::KernelFailure::from_domain(
                        crate::allocation_failure::AllocationRefusal::new(
                            "copy child scratch allocation",
                            source,
                        ),
                    ))
                })?;
                Ok(Self::Original(values))
            }
            Some(allocator) => {
                let mut values = HostVec::new_in(allocator.clone());
                if let Err(error) = values.try_reserve_exact(capacity) {
                    return Err(match values.allocator().recorded_failure() {
                        Some(cause) => CopyError::Control(cause),
                        None => CopyError::Control(crate::KernelFailure::from_domain(
                            crate::allocation_failure::AllocationRefusal::new(
                                "copy hosted child scratch allocation",
                                error,
                            ),
                        )),
                    });
                }
                Ok(Self::Hosted(values))
            }
        }
    }
    pub(super) fn remove(&mut self, index: usize) -> T {
        match self {
            Self::Original(values) => values.remove(index),
            Self::Hosted(values) => values.remove(index),
        }
    }

    pub(super) fn new(allocator: Option<&HostAggregateAllocator>) -> Self {
        match allocator {
            None => Self::Original(Vec::new()),
            Some(allocator) => Self::Hosted(HostVec::new_in(allocator.clone())),
        }
    }
    pub(super) fn try_push(&mut self, value: T) -> Result<(), CopyError> {
        match self {
            Self::Original(values) => return Self::push_original(values, value, &mut None),
            Self::Hosted(values) => {
                // Child validation and its first Data have already completed,
                // exactly at the original push site. Admission happens now.
                if let Err(error) = values.try_reserve(1) {
                    return Err(match values.allocator().recorded_failure() {
                        Some(cause) => CopyError::Control(cause),
                        // The real container error remains the source when its
                        // allocator did not publish a nominal host refusal.
                        None => CopyError::Control(crate::KernelFailure::from_domain(
                            crate::allocation_failure::AllocationRefusal::new(
                                "copy hosted child scratch growth",
                                error,
                            ),
                        )),
                    });
                }
                values.push(value);
            }
        }
        Ok(())
    }
}
impl<T> Deref for ChildScratchVec<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        match self {
            Self::Original(values) => values.as_slice(),
            Self::Hosted(values) => values.as_slice(),
        }
    }
}
impl<T> DerefMut for ChildScratchVec<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        match self {
            Self::Original(values) => values.as_mut_slice(),
            Self::Hosted(values) => values.as_mut_slice(),
        }
    }
}
impl<'a, T> IntoIterator for &'a ChildScratchVec<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests;
