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

//! Connector execution resource accounting.

mod allocator;
pub use allocator::ConnectorAllocator;

use std::alloc::Layout;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};

use super::{ConnectorError, ConnectorErrorKind, write_stack::ConnectorWriteEffects};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ConnectorResourceClass {
    Metadata,
    SplitPlanning,
    ReaderState,
    ReaderOutput,
    WriterState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorResourceCheckpoint(u64);

impl ConnectorResourceCheckpoint {
    pub const fn new(sequence: u64) -> Self {
        Self(sequence)
    }

    pub const fn sequence(self) -> u64 {
        self.0
    }
}

pub trait ConnectorReservationBackend: Send {
    fn bytes(&self) -> u64;
    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError>;
    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError>;
}

pub trait ConnectorResourceLedger: Send + Sync {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError>;

    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError>;

    /// Register the whole new block before allocating it. A successful
    /// allocation must be returned through this same ledger.
    fn allocate_required(
        &self,
        _layout: Layout,
        _allocate: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "required connector allocations need an admitted Task owner",
        ))
    }

    /// # Safety
    /// The live block belongs to this ledger and has exactly this layout.
    /// Call the release function once, under its original owner.
    unsafe fn release_required(&self, _layout: Layout, _release: &mut dyn FnMut()) {
        unreachable!("ledger does not support required allocations")
    }

    /// Authorize a physical allocation inside the already-active Task Work.
    fn allocate_layout(
        &self,
        _layout: Layout,
        allocate: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        allocate();
        Ok(())
    }
}

/// Mandatory resource capability for an admitted backend reader or writer.
///
/// A role host obtains this only after the exact task's tracker is installed.
/// The type makes the execution dependency explicit; the host's admission
/// check and real tracker tests establish the provenance of its ledger.
#[derive(Clone)]
pub struct ConnectorExecutionResources {
    write_effects: Option<ConnectorWriteEffects>,
    ledger: Arc<dyn ConnectorResourceLedger>,
}

impl ConnectorExecutionResources {
    pub fn from_admitted_ledger(ledger: Arc<dyn ConnectorResourceLedger>) -> Self {
        Self {
            ledger,
            write_effects: None,
        }
    }

    pub fn with_write_effects(mut self, effects: ConnectorWriteEffects) -> Self {
        self.write_effects = Some(effects);
        self
    }

    /// Only a writer bound to the original Task has an effect recorder.
    pub fn write_effects(&self) -> Option<&ConnectorWriteEffects> {
        self.write_effects.as_ref()
    }

    pub fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        self.ledger.checkpoint()
    }

    pub fn allocate_exact<T>(
        &self,
        layout: Layout,
        step: impl FnOnce() -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        allocate_once(layout, |layout, run| self.run_allocation(layout, run), step)
    }

    /// Admit a known allocation inside the current Task Work.
    pub fn run_allocation(
        &self,
        layout: Layout,
        allocate: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        self.ledger.allocate_layout(layout, allocate)
    }

    pub fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<ConnectorResourceReservation, ConnectorError> {
        reserve(&self.ledger, class, bytes)
    }
}

pub(crate) fn allocate_once<T, E: From<ConnectorError>>(
    layout: Layout,
    authorize: impl FnOnce(Layout, &mut dyn FnMut() -> bool) -> Result<(), ConnectorError>,
    step: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let mut original = Some(step);
    let mut outcome = None;
    let decision = authorize(layout, &mut || {
        let result = original.take().expect("one original allocation")();
        let allocated = result.is_ok();
        outcome = Some(result);
        allocated
    });
    match outcome {
        Some(Err(error)) => Err(error),
        outcome => {
            decision?;
            outcome.expect("successful allocation admission ran its original step")
        }
    }
}

fn reserve(
    ledger: &Arc<dyn ConnectorResourceLedger>,
    class: ConnectorResourceClass,
    bytes: u64,
) -> Result<ConnectorResourceReservation, ConnectorError> {
    if bytes == 0 {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "connector reservation must be non-zero",
        ));
    }
    Ok(ConnectorResourceReservation {
        class,
        backend: ledger.try_reserve(class, bytes)?,
    })
}

#[must_use = "dropping a connector reservation releases its host charge"]
pub struct ConnectorResourceReservation {
    class: ConnectorResourceClass,
    backend: Box<dyn ConnectorReservationBackend>,
}

impl ConnectorResourceReservation {
    pub const fn class(&self) -> ConnectorResourceClass {
        self.class
    }

    pub fn bytes(&self) -> u64 {
        self.backend.bytes()
    }

    pub fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        if additional == 0 {
            return Ok(());
        }
        self.backend.try_grow(additional)
    }

    pub fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        if bytes > self.bytes() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector reservation cannot grow through shrink_to",
            ));
        }
        self.backend.shrink_to(bytes)
    }

    pub fn release(self) {}

    pub fn into_output(
        mut self,
        exact_bytes: u64,
    ) -> Result<ConnectorOutputMemoryToken, ConnectorError> {
        if self.class != ConnectorResourceClass::ReaderOutput {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "only a reader-output reservation may become an output token",
            ));
        }
        self.shrink_to(exact_bytes)?;
        Ok(ConnectorOutputMemoryToken { reservation: self })
    }
}

impl Debug for ConnectorResourceReservation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorResourceReservation")
            .field("class", &self.class)
            .field("bytes", &self.bytes())
            .finish_non_exhaustive()
    }
}

#[must_use = "the output token must move with the Arrow buffers it accounts"]
pub struct ConnectorOutputMemoryToken {
    reservation: ConnectorResourceReservation,
}

impl ConnectorOutputMemoryToken {
    pub fn bytes(&self) -> u64 {
        self.reservation.bytes()
    }

    /// Release bytes that no longer back Arrow buffers while retaining the
    /// same output owner for the remaining buffers.
    pub fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.reservation.shrink_to(bytes)
    }

    pub fn into_reservation(self) -> ConnectorResourceReservation {
        self.reservation
    }

    /// Give the source and all outputs that depend on its storage access to
    /// the lifetime of the original lease.
    pub fn into_shared_source(self) -> SharedSourceHold {
        SharedSourceHold {
            // The backend is Send. The mutex protects custody across threads
            // without granting access to the underlying reservation.
            reservation: Arc::new(Mutex::new(self.reservation)),
        }
    }
}

impl Debug for ConnectorOutputMemoryToken {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorOutputMemoryToken")
            .field("bytes", &self.bytes())
            .finish_non_exhaustive()
    }
}

/// Shared lifetime of an original source reservation. The reservation is
/// released only after the source and the last dependent output drop this hold.
#[must_use = "keep the source hold with the storage that depends on it"]
#[derive(Clone)]
pub struct SharedSourceHold {
    reservation: Arc<Mutex<ConnectorResourceReservation>>,
}

impl SharedSourceHold {
    pub fn same_source(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.reservation, &other.reservation)
    }
}

impl Debug for SharedSourceHold {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedSourceHold")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
