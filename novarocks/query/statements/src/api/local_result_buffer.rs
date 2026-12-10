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

//! Local result backing stays with the original budget through replacement
//! and through the last Arrow buffer alias.

use super::LocalResultProducer;
use super::local_owned::local_work_error;
use crate::session_error::QueryServiceError;
use arrow::buffer::Buffer;
use novarocks_workload_control::{ResultPayloadBytes, WorkError};
use std::{alloc::Layout, ptr::NonNull, sync::Arc};

/// A typed collector whose backing is funded before allocation, including
/// both allocations while replacing a live buffer. Arrow slices keep the
/// original backing and receipt together.
pub struct LocalResultBuffer<T> {
    values: Vec<T>,
    backing: Option<ResultPayloadBytes>,
}

impl<T: arrow::datatypes::ArrowNativeType> LocalResultBuffer<T> {
    pub fn new() -> Self {
        Self {
            values: Vec::new(),
            backing: None,
        }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn reserve_exact(
        &mut self,
        producer: &LocalResultProducer,
        additional: usize,
    ) -> Result<(), QueryServiceError> {
        let required = self
            .values
            .len()
            .checked_add(additional)
            .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
        self.replace_capacity(producer, required)
    }

    fn replace_capacity(
        &mut self,
        producer: &LocalResultProducer,
        capacity: usize,
    ) -> Result<(), QueryServiceError> {
        if self
            .backing
            .as_ref()
            .is_some_and(|receipt| !producer.owns_backing(receipt))
        {
            return Err(super::local_owned::local_error(
                "Local buffer belongs to another budget",
            ));
        }
        if capacity <= self.values.capacity() {
            return Ok(());
        }
        let extent = Layout::array::<T>(capacity)
            .map_err(|_| local_work_error(WorkError::ArithmeticOverflow))?;
        let backing = producer.reserve(extent.size())?;
        let mut replacement = Vec::new();
        replacement
            .try_reserve_exact(capacity)
            .map_err(|_| local_work_error(WorkError::Capacity("Local result buffer allocation")))?;
        replacement.extend_from_slice(&self.values);
        self.values = replacement;
        self.backing = Some(backing);
        Ok(())
    }

    pub fn extend(
        &mut self,
        producer: &LocalResultProducer,
        values: &[T],
    ) -> Result<(), QueryServiceError> {
        self.reserve_for_growth(producer, values.len())?;
        self.append_prepared(values);
        Ok(())
    }

    pub(super) fn reserve_for_growth(
        &mut self,
        producer: &LocalResultProducer,
        additional: usize,
    ) -> Result<(), QueryServiceError> {
        producer.check()?;
        if self
            .backing
            .as_ref()
            .is_some_and(|receipt| !producer.owns_backing(receipt))
        {
            return Err(super::local_owned::local_error(
                "Local buffer belongs to another budget",
            ));
        }
        let required = self
            .values
            .len()
            .checked_add(additional)
            .ok_or_else(|| local_work_error(WorkError::ArithmeticOverflow))?;
        if required > self.values.capacity() {
            let target = self
                .values
                .capacity()
                .saturating_mul(2)
                .max(8)
                .max(required);
            if let Err(error) = self.replace_capacity(producer, target) {
                if target == required
                    || !matches!(
                        error
                            .failure_cause()
                            .and_then(|cause| cause.downcast_ref::<WorkError>()),
                        Some(WorkError::Capacity(_))
                    )
                {
                    return Err(error);
                }
                self.replace_capacity(producer, required)?;
            }
        }
        Ok(())
    }

    pub(super) fn append_prepared(&mut self, values: &[T]) {
        assert!(values.len() <= self.values.capacity() - self.values.len());
        self.values.extend_from_slice(values);
    }

    pub fn last_mut(&mut self) -> Option<&mut T> {
        self.values.last_mut()
    }

    pub(super) fn remaining_capacity(&self) -> usize {
        self.values.capacity() - self.values.len()
    }

    pub(super) fn as_slice(&self) -> &[T] {
        &self.values
    }

    pub fn as_mut_slice(&mut self) -> &mut [T] {
        &mut self.values
    }

    pub fn prepare_arrow(
        &self,
        producer: &LocalResultProducer,
    ) -> Result<PreparedLocalArrow<T>, QueryServiceError> {
        if self
            .backing
            .as_ref()
            .is_some_and(|receipt| !producer.owns_backing(receipt))
        {
            return Err(super::local_owned::local_error(
                "Local buffer belongs to another budget",
            ));
        }
        let owner_bytes = if self.values.is_empty() {
            None
        } else {
            let layout =
                novarocks_type_contract::owned_resources::layout::arc_layout(Layout::new::<
                    ArrowBacking<T>,
                >())
                .map_err(|_| local_work_error(WorkError::ArithmeticOverflow))?;
            Some(producer.reserve(layout.size())?)
        };
        Ok(PreparedLocalArrow {
            len: self.values.len(),
            owner_bytes,
            value: std::marker::PhantomData,
        })
    }

    pub fn into_arrow(self, producer: &LocalResultProducer) -> Result<Buffer, QueryServiceError>
    where
        T: std::panic::RefUnwindSafe,
    {
        let prepared = self.prepare_arrow(producer)?;
        self.into_prepared_arrow(producer, prepared)
    }

    pub fn into_prepared_arrow(
        self,
        producer: &LocalResultProducer,
        prepared: PreparedLocalArrow<T>,
    ) -> Result<Buffer, QueryServiceError>
    where
        T: std::panic::RefUnwindSafe,
    {
        if self.values.len() != prepared.len
            || self
                .backing
                .as_ref()
                .is_some_and(|receipt| !producer.owns_backing(receipt))
            || prepared
                .owner_bytes
                .as_ref()
                .is_some_and(|receipt| !producer.owns_backing(receipt))
        {
            return Err(super::local_owned::local_error(
                "Local buffer differs from its prepared Arrow backing",
            ));
        }
        let Some(owner_bytes) = prepared.owner_bytes else {
            return Ok(Buffer::from_vec(Vec::<T>::new()));
        };
        let pointer = NonNull::from(self.values.as_slice()).cast::<u8>();
        let bytes = size_of_val(self.values.as_slice());
        let owner = Arc::new(ArrowBacking {
            _values: self.values,
            _backing: self.backing,
            _owner_bytes: owner_bytes,
        });
        // The initialized range remains immutable and live through the
        // allocation owner. Slices of Buffer retain the same allocation.
        Ok(unsafe { Buffer::from_custom_allocation(pointer, bytes, owner) })
    }
}

impl<T: arrow::datatypes::ArrowNativeType> Default for LocalResultBuffer<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// The original Local bytes for Arrow's ownership wrapper.
pub struct PreparedLocalArrow<T> {
    len: usize,
    owner_bytes: Option<ResultPayloadBytes>,
    value: std::marker::PhantomData<fn() -> T>,
}

struct ArrowBacking<T> {
    _values: Vec<T>,
    _backing: Option<ResultPayloadBytes>,
    _owner_bytes: ResultPayloadBytes,
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_result_types::ClientPresentationFamily;
    use novarocks_workload_control::{
        ResourceConfig, ResultCapacityConfig, ResultWindowClass, WorkClass, WorkRequest,
        WorkloadConfig, WorkloadControl,
    };

    #[test]
    fn funded_growth_requires_both_backings_and_arrow_aliases_share_the_receipt() {
        let host = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024 * 1024,
                control_bytes: 1024,
                per_scope_bytes: 1024 * 1024 - 1024,
            },
        )
        .unwrap();
        let mut capacity = ResultCapacityConfig::V1;
        capacity.all_objects_bytes[1] = 4096;
        host.configure_result_capacity(capacity).unwrap();
        host.mark_ready().unwrap();
        let (root, window) = host
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let window = window.retain_alias();
        let producer = LocalResultProducer::try_new(
            &root.owner.scope(),
            window.clone(),
            ClientPresentationFamily::TrinoJson(Default::default()),
        )
        .unwrap();
        let mut buffer = LocalResultBuffer::<u8>::new();
        buffer.reserve_exact(&producer, 16).unwrap();
        buffer.extend(&producer, b"abcdef").unwrap();
        let extra = window.reserve_payload_bytes(4096 - 39).unwrap();
        assert_eq!(window.retained_payload_bytes(), 4096 - 23);
        let error = buffer.reserve_exact(&producer, 18).unwrap_err();
        assert!(matches!(
            error
                .failure_cause()
                .and_then(|cause| cause.downcast_ref::<WorkError>()),
            Some(WorkError::Capacity(_)),
        ));
        assert_eq!(window.retained_payload_bytes(), 4096 - 23);
        assert_eq!(buffer.values.as_slice(), b"abcdef");
        drop(extra);
        buffer.reserve_exact(&producer, 18).unwrap();
        assert_eq!(window.retained_payload_bytes(), 24);
        let first = buffer.into_arrow(&producer).unwrap();
        let held = window.retained_payload_bytes();
        let a = first.slice_with_length(0, 3);
        let b = first.slice_with_length(3, 3);
        assert_eq!(a.as_slice(), b"abc");
        assert_eq!(b.as_slice(), b"def");
        assert_eq!(window.retained_payload_bytes(), held);
        drop((a, b));
        assert_eq!(window.retained_payload_bytes(), held);
        drop(first);
        assert_eq!(window.retained_payload_bytes(), 0);
        root.owner.complete();
        root.business.release();
    }
}
