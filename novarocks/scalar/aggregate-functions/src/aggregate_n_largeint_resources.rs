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
//! External admission for reached N decimal codec calls. Library invoices are
//! deliberately uncalibrated policy estimates, not private byte upper bounds.
//! Returned String backing has an independent OWN scope. Caller diagnostics,
//! allocator metadata, invocation Data and escaped output remain caller-owned.

use super::aggregate_n_core::NCodecResources;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarWork;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};

/// Versioned engineering policy over public calls and reached input bytes.
/// No calibration or internal allocation proof is implied by these invoices.
pub(super) struct NCodecBudgetPolicyV1;
impl NCodecBudgetPolicyV1 {
    const FORMAT_INVOICE: usize = 8192;
    const PARSE_BASE: usize = 4096;
    const PARSE_PER_BYTE: usize = 16;

    fn parse_invoice(text_bytes: usize) -> Result<usize, KernelFailure> {
        text_bytes
            .checked_mul(Self::PARSE_PER_BYTE)
            .and_then(|bytes| bytes.checked_add(Self::PARSE_BASE))
            .ok_or(KernelFailure::ResourceExhausted)
    }
}

// The codec requests 77 magnitude digits and one sign byte.
const FORMAT_STRING_BYTES: usize = 78;

pub(super) struct NCodecReservation {
    // Body text is destroyed before this inline lease. Keep the OWN loan until
    // after the library loan; neither field creates new host authority backing.
    _library: OpaqueReservation,
    _returned_string: Option<OpaqueReservation>,
}

pub(super) struct BoundNCodecResources<'a> {
    pub(super) charge: &'a OpaqueRetainedCharge,
    pub(super) allocator: &'a HostAggregateAllocator,
}
impl BoundNCodecResources<'_> {
    fn reserve(&self, bytes: usize) -> Result<OpaqueReservation, KernelFailure> {
        let loan = self.charge.reserve_operation(bytes)?;
        if !loan.belongs_to_allocator(self.allocator) {
            return Err(invalid(
                "min_n/max_n codec reservation uses another host authority",
            ));
        }
        Ok(loan)
    }
}
fn flush(work: &mut ScalarWork<'_, '_>) -> Result<(), KernelFailure> {
    work.flush()
}
impl NCodecResources for BoundNCodecResources<'_> {
    type Reservation = NCodecReservation;

    fn before_decimal256_format(
        &mut self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, KernelFailure> {
        flush(work)?;
        let returned_string = self.reserve(FORMAT_STRING_BYTES)?;
        let library = self.reserve(NCodecBudgetPolicyV1::FORMAT_INVOICE)?;
        Ok(NCodecReservation {
            _library: library,
            _returned_string: Some(returned_string),
        })
    }
    fn after_decimal256_format(
        &mut self,
        text: &str,
        _capacity: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        if text.len() > FORMAT_STRING_BYTES {
            return Err(internal(
                "min_n/max_n decimal256 formatter exceeded its owned String extent",
            ));
        }
        flush(work)
    }
    fn before_decimal256_parse(
        &mut self,
        text_bytes: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, KernelFailure> {
        flush(work)?;
        let bytes = NCodecBudgetPolicyV1::parse_invoice(text_bytes)?;
        let library = self.reserve(bytes)?;
        Ok(NCodecReservation {
            _library: library,
            _returned_string: None,
        })
    }
    fn after_decimal256_parse(
        &mut self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        flush(work)
    }
}

/// Two actual checkpoint/cause diagnostics plus one original error String.
pub(super) fn operation_prefix_bytes() -> Result<usize, KernelFailure> {
    novarocks_functions::MAX_ROW_ERROR_MESSAGE_BYTES
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(768))
        .ok_or(KernelFailure::ResourceExhausted)
}
pub(super) fn add(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_add(b).ok_or(KernelFailure::ResourceExhausted)
}
fn mul(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_mul(b).ok_or(KernelFailure::ResourceExhausted)
}
fn bytes<T>(count: usize) -> Result<usize, KernelFailure> {
    std::alloc::Layout::array::<T>(count)
        .map(|layout| layout.size())
        .map_err(|_| KernelFailure::ResourceExhausted)
}
/// Separate named estimates for the original stable sort and Arrow work unit.
/// They are neither measured rates nor private allocation upper bounds.
pub(super) struct NLibraryBudgetPolicyV1;
impl NLibraryBudgetPolicyV1 {
    fn sort(elements: usize) -> Result<usize, KernelFailure> {
        add(
            4096,
            mul(
                2,
                bytes::<
                    novarocks_functions::aggregate_scalar::TrackedAggScalarValue<
                        HostAggregateAllocator,
                    >,
                >(elements)?,
            )?,
        )
    }
    fn arrow(
        rows: usize,
        values: usize,
        payload: usize,
        nodes: usize,
        buffers: usize,
    ) -> Result<usize, KernelFailure> {
        add(
            add(
                add(add(16384, mul(64, add(rows, values)?)?)?, mul(2, payload)?)?,
                mul(2048, nodes)?,
            )?,
            mul(1024, buffers)?,
        )
    }
}
pub(super) struct BoundNSortResources<'a> {
    pub(super) charge: &'a OpaqueRetainedCharge,
    pub(super) allocator: &'a HostAggregateAllocator,
}
impl super::aggregate_n_core::NSortResources for BoundNSortResources<'_> {
    type Reservation = OpaqueReservation;
    fn before_sort(
        &mut self,
        len: usize,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, KernelFailure> {
        BoundNCodecResources {
            charge: self.charge,
            allocator: self.allocator,
        }
        .reserve(NLibraryBudgetPolicyV1::sort(len)?)
    }
}

#[derive(Default)]
pub(super) struct NEmissionGeometry {
    pub(super) rows: usize,
    pub(super) values: usize,
    utf8: usize,
    encoded: usize,
    has_empty_state: bool,
}
impl NEmissionGeometry {
    pub(super) fn add_state(
        &mut self,
        core: &super::aggregate_n_core::NState<HostAggregateAllocator>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        use novarocks_functions::aggregate_scalar::TrackedAggScalarValue as V;
        self.rows = add(self.rows, 1)?;
        self.values = add(self.values, core.values.len())?;
        self.encoded = add(self.encoded, 8)?;
        self.has_empty_state |= core.values.is_empty();
        for value in &core.values {
            work.step()?;
            let encoded = match value {
                V::Bool(_) => 2,
                V::Int64(_) | V::Float64(_) | V::Timestamp(_) => 9,
                V::Date32(_) => 5,
                V::Decimal128(_) => 17,
                V::Decimal256(_) => 83,
                V::Utf8(bytes) => {
                    self.utf8 = add(self.utf8, bytes.len())?;
                    add(5, bytes.len())?
                }
                // Private state provenance is Fixed16 update or the original
                // eight-leaf decoder; no public legal codec shape is rejected.
                _ => {
                    return Err(internal(
                        "min_n/max_n emission has an invalid private scalar producer",
                    ));
                }
            };
            self.encoded = add(self.encoded, encoded)?;
        }
        Ok(())
    }
    pub(super) fn facts(&self, final_result: bool) -> Result<NEmissionFacts, KernelFailure> {
        use arrow_array::{BinaryArray, FixedSizeBinaryArray, ListArray};
        use novarocks_functions::aggregate_scalar::AggScalarValue;
        use novarocks_functions::arrow_result_custody::custody_node_metadata_upper_bound as node;
        let (own_peak, payload, metadata, bodies, nodes, buffers) = if final_result {
            let offsets = bytes::<i32>(add(self.rows, 1)?)?;
            let values = bytes::<u8>(mul(16, self.values)?)?;
            let validity = if self.has_empty_state {
                mul(self.rows.div_ceil(8).div_ceil(64), 64)?
            } else {
                0
            };
            let flat = bytes::<Option<AggScalarValue>>(self.values)?;
            let mut own = add(
                bytes::<Option<AggScalarValue>>(self.rows)?,
                bytes::<Option<AggScalarValue>>(self.values)?,
            )?;
            for term in [
                self.utf8,
                flat,
                bytes::<Option<i128>>(self.values)?,
                offsets,
                values,
                validity,
                size_of::<ListArray>(),
                size_of::<FixedSizeBinaryArray>(),
            ] {
                own = add(own, term)?;
            }
            (
                own,
                add(add(offsets, values)?, validity)?,
                add(node(1, self.has_empty_state, 1)?, node(1, false, 0)?)?,
                add(size_of::<ListArray>(), size_of::<FixedSizeBinaryArray>())?,
                2,
                2 + usize::from(self.has_empty_state),
            )
        } else {
            let (data_peak, data_capacity) = default_vector::<u8>(1024, self.encoded)?;
            let (offset_peak, offset_capacity) = default_vector::<i32>(1025, add(self.rows, 1)?)?;
            // Finish resets the offsets with one i32 sentinel.
            let own = add(
                add(add(data_peak, offset_peak)?, size_of::<i32>())?,
                size_of::<BinaryArray>(),
            )?;
            (
                own,
                add(data_capacity, offset_capacity)?,
                node(2, false, 0)?,
                size_of::<BinaryArray>(),
                1,
                2,
            )
        };
        let library_invoice =
            NLibraryBudgetPolicyV1::arrow(self.rows, self.values, payload, nodes, buffers)?;
        let settlement = add(add(payload, bodies)?, metadata)?;
        // The SAME reservation passed to custody has enough UNUSED backing for
        // its complete stock/metadata transfer, independently of transient peak.
        Ok(NEmissionFacts {
            operation: add(own_peak, library_invoice)?.max(settlement),
        })
    }
}
// Arrow's default constructor and the estimated payload can coexist.
// Its private capacity and intermediate reallocations belong to the library.
fn default_vector<T>(initial: usize, demand: usize) -> Result<(usize, usize), KernelFailure> {
    let retained = bytes::<T>(initial.max(demand))?;
    let peak = if demand > initial {
        add(bytes::<T>(initial)?, retained)?
    } else {
        retained
    };
    Ok((peak, retained))
}
pub(super) struct NEmissionFacts {
    pub(super) operation: usize,
}

#[cfg(test)]
pub(super) mod tests;
