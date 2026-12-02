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

//! Read-ahead evidence for the existing uncompressed flat Arrow decoder.

use super::funding::ExchangeSplitBudget;
use crate::exec::{
    chunk::ChunkSlotSchema,
    pipeline::operator::input_construction::ObservedInputConstructionFactory,
};
use arrow::{
    array::ArrayRef,
    datatypes::{FieldRef, Schema},
    record_batch::RecordBatch,
};
use novarocks_arrow_batch_codec::{
    BatchRecipe,
    construction::{
        FlatFixedRecordBounds, ReaderArrayStructureObserver,
        original_reader_buffer_header_upper_bound,
    },
};
use novarocks_functions::{SourceBackingOwner, custody_type_metadata_upper_bound};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
use novarocks_spi::connector::ScanOutputPolicy;
use novarocks_type_contract::{ValueTypeStorageLifetime, owned_resources::layout::arc_layout};
use novarocks_types::SlotId;
use std::{alloc::Layout, cell::Cell};

#[derive(Clone, Copy)]
pub(super) struct FixedDecodeBound {
    structures: usize,
    geometry: FlatFixedRecordBounds,
}

impl FixedDecodeBound {
    pub(super) fn prepare(recipe: &BatchRecipe) -> Option<Self> {
        let schema = recipe.schema();
        let fields = schema.fields().len();
        // A dictionary declaration or alternative carrier has input-dependent
        // value tables. The reader model below also refuses other layouts.
        if !recipe.dictionaries().is_empty() {
            return None;
        }
        let structures = Cell::new(0usize);
        let add = |bytes| -> Result<(), ()> {
            let amount = with_attribution(bytes).ok_or(())?;
            structures.set(structures.get().checked_add(amount).ok_or(())?);
            Ok(())
        };
        let geometry = ReaderArrayStructureObserver {
            request: &mut |layout, _| add(layout.size()),
            opaque: &mut |bytes, _| add(bytes),
            work: &mut || Ok(()),
        }
        .flat_fixed_record_batch_headers(schema)
        .ok()?;

        // Gate an optional reserve with a complete envelope, never a maximum
        // field count or a per-row price. Four scopes start in decode_chunk:
        // schema, retained, output and temporary. The unit recipe takes an
        // exact Vec of fields and adopts the same fields into the Arrow schema.
        for layout in ObservedInputConstructionFactory::schema_scope_allocation_layouts().ok()? {
            for _ in 0..4 {
                add(layout.size()).ok()?;
            }
        }
        let recipe_fields = Layout::array::<FieldRef>(fields).ok()?;
        for layout in [
            recipe_fields,
            arc_layout(recipe_fields).ok()?,
            arc_layout(Layout::new::<Schema>()).ok()?,
            // The decoded-source Vec and the materialized Chunk Vec can coexist.
            Layout::array::<ArrayRef>(fields).ok()?,
            Layout::array::<ArrayRef>(fields).ok()?,
            Layout::array::<ChunkSlotSchema>(fields).ok()?,
            Layout::array::<SlotId>(fields).ok()?,
            arc_layout(Layout::new::<RecordBatch>()).ok()?,
        ] {
            add(layout.size()).ok()?;
        }
        add(original_reader_buffer_header_upper_bound().ok()?).ok()?;
        // The optional physical custodian owns one more Buffer header and
        // one exact Arc before the original body can leave the decoder.
        add(original_reader_buffer_header_upper_bound().ok()?).ok()?;
        add(super::ipc_body_retirement::retirement_header_layout()
            .ok()?
            .size())
        .ok()?;
        // Existing provenance joins in the two result storage chains and
        // the final merge into Chunk array type storage.
        let join = ValueTypeStorageLifetime::retaining_allocation_layout().ok()?;
        for _ in 0..7 {
            add(join.size()).ok()?;
        }
        let source = SourceBackingOwner::<ValueTypeStorageLifetime>::owned_request_facts().ok()?;
        let array_storage = custody_type_metadata_upper_bound(1).ok()?;
        for _ in 0..fields {
            // The locked source author prices direct source and buffer
            // custody separately. No column payload is copied here.
            add(source.typed_peak_upper()).ok()?;
            add(source.global_peak_upper()).ok()?;
            add(array_storage).ok()?;
        }
        Some(Self {
            structures: structures.into_inner(),
            geometry,
        })
    }

    pub(super) fn for_wire_bytes(self, wire_bytes: u64) -> Option<usize> {
        // Online IPC permits overlapping descriptors, so the repair author
        // may allocate each described extent independently. Its maximum
        // is the aligned whole Unit extent for each original descriptor,
        // plus the normal aligned body copy. The eight-byte lower bound
        // also covers the reader's empty offset repair geometry.
        let rounded = usize::try_from(wire_bytes)
            .ok()?
            .max(8)
            .checked_next_multiple_of(64)?;
        let each = with_attribution(rounded)?;
        self.structures
            .checked_add(each.checked_mul(self.geometry.buffer_descriptors.checked_add(1)?)?)
    }

    pub(super) fn split_budget(
        self,
        wire_bytes: u64,
        policy: ScanOutputPolicy,
    ) -> Option<ExchangeSplitBudget> {
        // The widest validated value vector bounds rows even if descriptors
        // overlap. Count-only and all-Null layouts have no such witness.
        let rows =
            (u128::from(wire_bytes) * 8).checked_div(self.geometry.widest_value_bits as u128)?;
        let row_limit = u128::from(policy.max_rows.get());
        let rows_per_window = u128::from(policy.soft_target_new_column_bytes)
            .checked_div(self.geometry.logical_bytes_per_row as u128)
            .map_or(row_limit, |rows| rows.clamp(1, row_limit));
        if rows <= rows_per_window {
            return Some(ExchangeSplitBudget::default());
        }

        // An empty builder uses the same fixed-width row policy and only
        // slices these flat arrays. The already-priced decoder structures
        // include the same concrete Arrow Arc per column, the column Vec,
        // RecordBatch Arc and observed construction scope. The pinned slice
        // shares the value and validity buffers without allocating either.
        // Price each window, including the suffix, in case all stay live.
        Some(ExchangeSplitBudget {
            peak_bytes: self.structures,
            windows: usize::try_from(rows.div_ceil(rows_per_window)).ok()?,
        })
    }
}

fn with_attribution(bytes: usize) -> Option<usize> {
    // Opaque observations can describe multiple blocks. Only blocks at or
    // above the original allocator band have a footer, so at most this many
    // distinct allocation requests contribute a footer.
    let tagged = bytes / ATTRIBUTION_THRESHOLD_BYTES;
    bytes.checked_add(tagged.checked_mul(ATTRIBUTION_TOKEN_BYTES)?)
}
