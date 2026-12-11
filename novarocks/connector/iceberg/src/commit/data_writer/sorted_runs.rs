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

//! Sort one state-table partition page and keep its last key as the run boundary.

use std::{alloc::Layout, cell::RefCell, cmp::Ordering, mem::size_of};

use arrow::array::{ArrayRef, UInt32Array, make_comparator};
use arrow::compute::{SortColumn, SortOptions, lexsort_to_indices, take};
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorResourceClass, ConnectorResourceReservation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_functions::arrow_sort_construction::preflight_lexsort_structure_construction;
use novarocks_functions::selected_copy::{
    CopyConstructionError, CopyIndexView, preflight_take_construction_observed,
};
use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};

use crate::iceberg::spec::{PrimitiveType, Schema, Type};

pub(crate) fn supports_aggregate_state_sort(schema: &Schema, field_id: i32) -> bool {
    schema.as_struct().fields().iter().any(|field| {
        field.id == field_id
            && matches!(
                field.field_type.as_ref(),
                Type::Primitive(value)
                    if !matches!(value, PrimitiveType::Float | PrimitiveType::Double | PrimitiveType::Uuid)
            )
    })
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn bound_error(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, message)
}

const ORDER: SortOptions = SortOptions {
    descending: false,
    nulls_first: false,
};

// Destruction order returns the original grant after the Arrow backing goes away.
pub(super) struct SortTail {
    keys: Vec<ArrayRef>,
    _charge: PageCharge,
}

pub(super) struct SortedPage {
    pub(super) batch: RecordBatch,
    _charge: PageCharge,
}

pub(super) struct AggregateStateFileSort {
    ordinals: Vec<usize>,
    resources: ConnectorExecutionResources,
}

impl AggregateStateFileSort {
    pub(super) fn try_new(
        schema: &Schema,
        field_ids: &[i32],
        resources: ConnectorExecutionResources,
    ) -> Result<Self, ConnectorError> {
        let ordinals = field_ids
            .iter()
            .map(|id| {
                if !supports_aggregate_state_sort(schema, *id) {
                    return Err(invalid("Iceberg state data sort has an unsupported field"));
                }
                schema
                    .as_struct()
                    .fields()
                    .iter()
                    .position(|field| field.id == *id)
                    .ok_or_else(|| invalid("Iceberg state data sort lost an original field"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            ordinals,
            resources,
        })
    }

    pub(super) fn order(&self, batch: &RecordBatch) -> Result<SortedPage, ConnectorError> {
        self.resources.checkpoint()?;
        u32::try_from(batch.num_rows())
            .map_err(|_| bound_error("Iceberg state sort exceeds the Arrow permutation domain"))?;
        let work = PageCharge::new(&self.resources);
        let index_charge = PageCharge::new(&self.resources);
        let charge = PageCharge::new(&self.resources);
        work.reserve_table::<SortColumn>(self.ordinals.len())?;
        let keys = self
            .ordinals
            .iter()
            .map(|ordinal| SortColumn {
                values: batch.column(*ordinal).clone(),
                options: Some(ORDER),
            })
            .collect::<Vec<_>>();
        work.creation(|scratch| {
            index_charge.creation(|retained| {
                preflight_lexsort_structure_construction(
                    &keys,
                    None,
                    scratch,
                    retained,
                    &mut |_boundary| self.resources.checkpoint().map(|_| ()),
                )
            })
        })
        .map_err(copy_error)?;
        let indices =
            lexsort_to_indices(&keys, None).map_err(|cause| invalid(cause.to_string()))?;
        drop((keys, work));
        self.resources.checkpoint()?;

        if indices
            .values()
            .iter()
            .enumerate()
            .all(|(i, row)| i as u32 == *row)
        {
            return Ok(SortedPage {
                batch: batch.clone(),
                _charge: charge,
            });
        }
        charge.reserve_table::<ArrayRef>(batch.num_columns())?;
        let columns = batch
            .columns()
            .iter()
            .map(|column| charge.take(column, &indices))
            .collect::<Result<Vec<_>, _>>()?;
        let batch = RecordBatch::try_new(batch.schema(), columns)
            .map_err(|cause| invalid(cause.to_string()))?;
        Ok(SortedPage {
            batch,
            _charge: charge,
        })
    }

    pub(super) fn begins_before(
        &self,
        page: &SortedPage,
        previous: &SortTail,
    ) -> Result<bool, ConnectorError> {
        for (ordinal, prior) in self.ordinals.iter().zip(&previous.keys) {
            let key = page.batch.column(*ordinal);
            let compare = make_comparator(key.as_ref(), prior.as_ref(), ORDER)
                .map_err(|cause| invalid(cause.to_string()))?;
            match compare(0, 0) {
                Ordering::Less => return Ok(true),
                Ordering::Greater => return Ok(false),
                Ordering::Equal => {}
            }
        }
        Ok(false)
    }

    pub(super) fn tail(&self, page: &SortedPage) -> Result<SortTail, ConnectorError> {
        let work = PageCharge::new(&self.resources);
        let charge = PageCharge::new(&self.resources);
        work.reserve_table::<u32>(1)?;
        charge.reserve_table::<ArrayRef>(self.ordinals.len())?;
        let last = UInt32Array::from(vec![(page.batch.num_rows() - 1) as u32]);
        let keys = self
            .ordinals
            .iter()
            .map(|ordinal| charge.take(page.batch.column(*ordinal), &last))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(SortTail {
            keys,
            _charge: charge,
        })
    }
}

// Copy geometry feeds the existing writer-state ledger before Arrow constructs
// its new buffers. A page and its boundary key have separate lifetimes.
struct PageCharge {
    resources: ConnectorExecutionResources,
    reservation: RefCell<Option<ConnectorResourceReservation>>,
}

impl PageCharge {
    fn new(resources: &ConnectorExecutionResources) -> Self {
        Self {
            resources: resources.clone(),
            reservation: RefCell::new(None),
        }
    }

    fn reserve_table<T>(&self, count: usize) -> Result<(), ConnectorError> {
        let bytes = size_of::<T>()
            .checked_mul(count)
            .ok_or_else(|| bound_error("Iceberg state sort allocation size overflow"))?;
        self.reserve(bytes)
    }

    fn reserve(&self, bytes: usize) -> Result<(), ConnectorError> {
        if bytes == 0 {
            return Ok(());
        }
        let mut reservation = self.reservation.borrow_mut();
        match &mut *reservation {
            Some(charge) => charge.try_grow(bytes as u64),
            None => {
                *reservation = Some(
                    self.resources
                        .try_reserve(ConnectorResourceClass::WriterState, bytes as u64)?,
                );
                Ok(())
            }
        }
    }

    fn take(&self, source: &ArrayRef, indices: &UInt32Array) -> Result<ArrayRef, ConnectorError> {
        let temporary = Self::new(&self.resources);
        temporary
            .creation(|scratch| {
                self.creation(|retained| {
                    preflight_take_construction_observed(
                        source.as_ref(),
                        CopyIndexView::UInt32(indices),
                        scratch,
                        retained,
                        &mut |_boundary| self.resources.checkpoint().map(|_| ()),
                    )
                })
            })
            .map_err(copy_error)?;
        take(source.as_ref(), indices, None).map_err(|cause| invalid(cause.to_string()))
    }

    fn creation<T>(
        &self,
        prepare: impl FnOnce(
            &mut ValueSchemaCreation<'_, ConnectorError>,
        ) -> Result<T, CopyConstructionError<ConnectorError>>,
    ) -> Result<T, CopyConstructionError<ConnectorError>> {
        let mut request = |layout: Layout| self.reserve(layout.size());
        let mut opaque = |bytes| self.reserve(bytes);
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
        prepare(&mut creation)
    }
}

fn copy_error(error: CopyConstructionError<ConnectorError>) -> ConnectorError {
    match error {
        CopyConstructionError::Creator(cause) => cause,
        CopyConstructionError::Resource(cause) => bound_error(cause.to_string()),
        CopyConstructionError::Copy(cause) => invalid(cause.to_string()),
    }
}
