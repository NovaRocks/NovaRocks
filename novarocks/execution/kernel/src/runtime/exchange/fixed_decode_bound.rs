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

//! Read-ahead evidence for uncompressed flat Arrow Units and their output windows.

use super::funding::ExchangeSplitBudget;
use crate::exec::{
    chunk::{ChunkSchema, ChunkSlotSchema},
    pipeline::operator::input_construction::ObservedInputConstructionFactory,
};
use arrow::{
    array::{ArrayRef, DictionaryArray, Int64Array, StringViewArray},
    datatypes::{DataType, FieldRef, Int32Type, Schema},
    record_batch::RecordBatch,
};
use novarocks_arrow_batch_codec::{
    BatchRecipe,
    construction::{
        FlatFixedRecordBounds, INT64_UTF8_DICTIONARY_BODY_ALIGNMENT,
        INT64_UTF8_RECORD_BODY_ALIGNMENT, ReaderArrayStructureObserver, flat_view_remap_fits,
        original_reader_buffer_header_upper_bound,
    },
};
use novarocks_functions::{
    SourceBackingOwner, custody_type_metadata_upper_bound, source_custody_prefix_facts,
};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
use novarocks_spi::connector::ScanOutputPolicy;
use novarocks_type_contract::{
    ValueTypeStorageLifetime,
    owned_resources::{
        hashmap::{
            HashMapResourceError, fresh_table_layout,
            original_fresh_insertion_allocation_requests_observed,
        },
        layout::arc_layout,
    },
};
use novarocks_types::SlotId;
use std::{alloc::Layout, cell::Cell};

#[derive(Clone, Copy)]
pub(super) struct ReadAheadBound {
    structures: usize,
    shape: ReadAheadShape,
}

pub(super) struct DecodePeaks {
    pub(super) maximum: usize,
    pub(super) dictionary: Option<usize>,
}

#[derive(Clone, Copy)]
enum ReadAheadShape {
    Flat(FlatFixedRecordBounds),
    Int64Utf8View {
        dictionary_structures: usize,
        slice_peak: usize,
    },
}

impl ReadAheadBound {
    pub(super) fn prepare(recipe: &BatchRecipe, local: &ChunkSchema) -> Option<Self> {
        let schema = recipe.schema();
        let fields = schema.fields().len();
        // Explicit dictionary trees have no static proof here. The flat
        // string shape below prices both of its admitted representations.
        if !recipe.dictionaries().is_empty() {
            return None;
        }
        let structures = Cell::new(0);
        let add = |bytes| add_structure(&structures, bytes);
        let is_string = int64_utf8_view_layout(schema);
        let shape = if is_string {
            ReadAheadShape::Int64Utf8View {
                dictionary_structures: dictionary_structures(schema)?
                    .checked_add(local_dictionary_schema(local)?)?,
                slice_peak: string_slice_peak()?,
            }
        } else {
            let mut reader = ReaderArrayStructureObserver {
                request: &mut |layout, _| add(layout.size()),
                opaque: &mut |bytes, _| add(bytes),
                work: &mut || Ok(()),
            };
            let geometry = if writer_result_layout(schema) {
                reader.flat_record_batch_headers_with_binary(schema)
            } else {
                reader.flat_fixed_record_batch_headers(schema)
            }
            .ok()?;
            ReadAheadShape::Flat(geometry)
        };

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
        add_body_wrappers(&mut |bytes| add(bytes).ok())?;
        // Existing provenance joins in the two result storage chains and
        // the final merge into Chunk array type storage.
        let join = ValueTypeStorageLifetime::retaining_allocation_layout().ok()?;
        for _ in 0..7 {
            add(join.size()).ok()?;
        }
        let source = SourceBackingOwner::<ValueTypeStorageLifetime>::owned_request_facts().ok()?;
        let array_storage = custody_type_metadata_upper_bound(1).ok()?;
        for _ in 0..if is_string { 1 } else { fields } {
            // The locked source author prices direct source and buffer
            // custody separately. No column payload is copied here.
            add(source.typed_peak_upper()).ok()?;
            add(source.global_peak_upper()).ok()?;
            add(array_storage).ok()?;
        }
        Some(Self {
            structures: structures.into_inner(),
            shape,
        })
    }

    pub(super) fn proves_ordered_prefix(self) -> bool {
        matches!(self.shape, ReadAheadShape::Int64Utf8View { .. })
    }

    pub(super) fn aligned_view_peak(self, schema: &Schema, body: usize) -> Option<usize> {
        if !self.proves_ordered_prefix() {
            return None;
        }
        self.structures
            .checked_add(bounded_view_headers(schema)?)?
            .checked_add(aligned_view_body_bytes(body)?)
    }

    pub(super) fn decode_peaks(self, schema: &Schema, wire_bytes: u64) -> Option<DecodePeaks> {
        // Online IPC permits overlapping descriptors, so the repair author
        // may allocate each described extent independently. Its maximum
        // is the aligned whole Unit extent for each original descriptor,
        // plus the normal aligned body copy. The eight-byte lower bound
        // also covers the reader's empty offset repair geometry.
        let wire_bytes = usize::try_from(wire_bytes).ok()?;
        let rounded = wire_bytes.max(8).checked_next_multiple_of(64)?;
        let each = with_attribution(rounded)?;
        let (maximum, dictionary) = match self.shape {
            ReadAheadShape::Flat(geometry) => (
                each.checked_mul(geometry.buffer_descriptors.checked_add(1)?)?,
                None,
            ),
            ReadAheadShape::Int64Utf8View {
                dictionary_structures,
                ..
            } => {
                let view_peak = view_decode_peak(schema, wire_bytes)?;
                // Separate record and dictionary bodies get one aligned
                // copy each. The dictionary values' offsets and the record's
                // Int64 values are aligned by the copy; the record keys may
                // still need a whole-descriptor repair. Allow the leading
                // prefix, capacity rounding and footer on each actual block.
                let framing = 3 * (64 + ATTRIBUTION_TOKEN_BYTES)
                    + (INT64_UTF8_RECORD_BODY_ALIGNMENT - 1)
                    + (INT64_UTF8_DICTIONARY_BODY_ALIGNMENT - 1);
                let dictionary_payload = wire_bytes.checked_mul(2)?.checked_add(framing)?;
                let dictionary_peak = dictionary_structures.checked_add(dictionary_payload)?;
                (
                    view_peak.max(dictionary_peak),
                    Some(self.structures.checked_add(dictionary_peak)?),
                )
            }
        };
        Some(DecodePeaks {
            maximum: self.structures.checked_add(maximum)?,
            dictionary,
        })
    }

    pub(super) fn split_budget(
        self,
        wire_bytes: u64,
        policy: ScanOutputPolicy,
    ) -> Option<ExchangeSplitBudget> {
        let geometry = match self.shape {
            ReadAheadShape::Flat(geometry) => geometry,
            ReadAheadShape::Int64Utf8View { slice_peak, .. } => {
                return string_split_budget(wire_bytes, slice_peak, policy);
            }
        };
        // The widest validated value vector bounds rows even if descriptors
        // overlap. Count-only and all-Null layouts have no such witness.
        let rows = (u128::from(wire_bytes) * 8).checked_div(geometry.widest_value_bits as u128)?;
        let row_limit = u128::from(policy.max_rows.get());
        if geometry.binary_fields != 0 {
            // Each offset chain is monotone and bounded by its one body.
            // The two columns can reference overlapping body extents.
            let value_bytes = u128::from(wire_bytes) * geometry.binary_fields as u128;
            let logical_bytes = rows
                .checked_mul(geometry.logical_bytes_per_row as u128)?
                .checked_add(value_bytes)?;
            return (rows <= row_limit
                && logical_bytes <= u128::from(policy.soft_target_new_column_bytes))
            .then(ExchangeSplitBudget::default);
        }
        let rows_per_window = u128::from(policy.soft_target_new_column_bytes)
            .checked_div(geometry.logical_bytes_per_row as u128)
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
            ..ExchangeSplitBudget::default()
        })
    }
}

fn view_decode_peak(schema: &Schema, wire_bytes: usize) -> Option<usize> {
    if !flat_view_remap_fits(wire_bytes) {
        return general_view_decode_peak(schema, wire_bytes);
    }
    // The aligned original body and either the rewritten views or the
    // single remaining original-reader alignment repair can coexist. The
    // original body already contains a 16-byte record for every view.
    let body = wire_bytes.max(8);
    let views = body.checked_next_multiple_of(64)?;
    bounded_view_headers(schema)?
        .checked_add(aligned_view_body_bytes(body)?)?
        .checked_add(allocated_work_bytes(views)?)
}

fn aligned_view_body_bytes(body: usize) -> Option<usize> {
    let padded_body = body
        .checked_add(INT64_UTF8_RECORD_BODY_ALIGNMENT - 1)?
        .checked_next_multiple_of(64)?;
    allocated_work_bytes(padded_body)
}

fn bounded_view_headers(schema: &Schema) -> Option<usize> {
    let headers = Cell::new(0);
    let add = |bytes| add_structure(&headers, bytes);
    ReaderArrayStructureObserver {
        request: &mut |layout, _| add(layout.size()),
        opaque: &mut |bytes, _| add(bytes),
        work: &mut || Ok(()),
    }
    .bounded_flat_int64_utf8_view_work_headers(schema)
    .ok()?;
    add_string_custody(&DataType::Utf8View, 1, &mut |bytes| add(bytes).ok())?;
    Some(headers.get())
}

fn general_view_decode_peak(schema: &Schema, wire_bytes: usize) -> Option<usize> {
    let descriptor_bytes = std::mem::size_of::<arrow::ipc::Buffer>();
    let descriptors = (wire_bytes / descriptor_bytes).saturating_sub(4);
    let mut peak = 0;
    let mut first = 0;
    for last in [
        descriptors / 4,
        descriptors / 2,
        descriptors - descriptors / 4,
        descriptors,
    ] {
        if last < first {
            continue;
        }
        // Each descriptor occupies a disjoint slot in the FlatBuffer vector.
        // Within this interval, price the largest tables together with the
        // largest possible body. The observed structures grow monotonically,
        // including the pinned Vec capacity steps.
        let metadata = (first.checked_add(4)?).checked_mul(descriptor_bytes)?;
        let body = wire_bytes.saturating_sub(metadata).max(8);
        let padded_body = body
            .checked_add(INT64_UTF8_RECORD_BODY_ALIGNMENT - 1)?
            .checked_next_multiple_of(64)?;
        let remaining_repair = body.checked_next_multiple_of(64)?;
        let tables = last.checked_add(4)?.checked_mul(descriptor_bytes)?;
        let headers = Cell::new(0);
        let add = |bytes| add_structure(&headers, bytes);
        let view = ReaderArrayStructureObserver {
            request: &mut |layout, _| add(layout.size()),
            opaque: &mut |bytes, _| add(bytes),
            work: &mut || Ok(()),
        }
        .flat_int64_utf8_view_record_batch_work_headers(schema, tables)
        .ok()?;
        add_string_custody(&DataType::Utf8View, view.variadic_buffers, &mut |bytes| {
            add(bytes).ok()
        })?;
        // The copy aligns the Int64 buffer even when the two original
        // descriptors overlap. Arrow can still repair the Utf8View records.
        let payload = allocated_work_bytes(padded_body)?
            .checked_add(allocated_work_bytes(remaining_repair)?)?;
        peak = peak.max(headers.get().checked_add(payload)?);
        first = last.checked_add(1)?;
    }
    Some(peak)
}

fn add_structure(total: &Cell<usize>, bytes: usize) -> Result<(), ()> {
    let amount = with_attribution(bytes).ok_or(())?;
    total.set(total.get().checked_add(amount).ok_or(())?);
    Ok(())
}

fn add_body_wrappers(add: &mut impl FnMut(usize) -> Option<()>) -> Option<()> {
    let header = original_reader_buffer_header_upper_bound().ok()?;
    add(header)?;
    // The optional physical custodian holds the original aligned Buffer
    // through its last alias and adds a second Buffer header.
    add(header)?;
    add(super::ipc_body_retirement::retirement_header_layout()
        .ok()?
        .size())
}

fn int64_utf8_view_layout(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .map(|field| field.data_type())
        .eq([&DataType::Int64, &DataType::Utf8View])
}

fn dictionary_structures(schema: &Schema) -> Option<usize> {
    let structures = Cell::new(0);
    let add = |bytes| add_structure(&structures, bytes);
    ReaderArrayStructureObserver {
        request: &mut |layout, _| add(layout.size()),
        opaque: &mut |bytes, _| add(bytes),
        work: &mut || Ok(()),
    }
    .flat_int64_utf8_dictionary_unit_headers(schema)
    .ok()?;
    let mut add = |bytes| add(bytes).ok();
    add_body_wrappers(&mut add)?;
    // This small type is built once from the frozen recipe. The grant
    // probe borrows its scalar costs and never constructs a dictionary.
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    add_string_custody(&dictionary, 0, &mut add)?;
    Some(structures.get())
}

fn local_dictionary_schema(local: &ChunkSchema) -> Option<usize> {
    // The IPC schema and the local result declaration have different owners.
    // A dictionary occurrence rebuilds the local Field with the original
    // destination name, then builds a new typed ChunkSchema.
    let [_, string] = local.slots() else {
        return None;
    };
    let fields = Layout::array::<FieldRef>(2).ok()?;
    let mut bytes = 0usize;
    let layouts = [
        Layout::array::<u8>(string.name().len()).ok()?,
        arc_layout(Layout::new::<arrow::datatypes::Field>()).ok()?,
        Layout::new::<DataType>(),
        Layout::new::<DataType>(),
        fresh_table_layout::<SlotId, usize>(2).ok()?.layout?,
        Layout::array::<SlotId>(2).ok()?,
        fields,
        arc_layout(fields).ok()?,
        arc_layout(Layout::new::<Schema>()).ok()?,
        arc_layout(Layout::new::<ChunkSchema>()).ok()?,
    ];
    for layout in layouts {
        bytes = bytes.checked_add(with_attribution(layout.size())?)?;
    }
    Some(bytes)
}

fn add_string_custody(
    data_type: &DataType,
    variadic: usize,
    add: &mut impl FnMut(usize) -> Option<()>,
) -> Option<()> {
    let source = SourceBackingOwner::<ValueTypeStorageLifetime>::owned_request_facts().ok()?;
    let geometry = SourceBackingOwner::<ValueTypeStorageLifetime>::flat_ipc_request_upper(
        data_type,
        variadic,
        ATTRIBUTION_THRESHOLD_BYTES,
    )
    .ok()?;
    add(source.typed_peak_upper())?;
    add(source.global_peak_upper())?;
    add(geometry.typed_peak_upper())?;
    add(geometry.global_peak_upper())?;
    add(source_custody_prefix_facts().requests().bytes())
}

fn string_slice_peak() -> Option<usize> {
    let mut total = 0usize;
    let mut add = |layout: Layout| -> Option<()> {
        // Each is a distinct allocation under the global writer. The
        // construction observer still accounts all requests to its original
        // host, while only tagged backing can consume this Work stock.
        if layout.size() >= ATTRIBUTION_THRESHOLD_BYTES {
            total = total.checked_add(layout.size().checked_add(ATTRIBUTION_TOKEN_BYTES)?)?;
        }
        Some(())
    };
    for scope in ObservedInputConstructionFactory::schema_scope_allocation_layouts().ok()? {
        add(scope)?;
    }
    // Both original Arrow slice arms share payload. The view shares its
    // variadic buffer table; the dictionary clones two boxed DataTypes.
    for layout in [
        Layout::array::<ArrayRef>(2).ok()?,
        arc_layout(Layout::new::<Int64Array>()).ok()?,
        arc_layout(Layout::new::<StringViewArray>()).ok()?,
        arc_layout(Layout::new::<DictionaryArray<Int32Type>>()).ok()?,
        Layout::new::<DataType>(),
        Layout::new::<DataType>(),
        arc_layout(Layout::new::<RecordBatch>()).ok()?,
    ] {
        add(layout)?;
    }
    Some(total)
}

fn string_split_budget(
    wire_bytes: u64,
    slice_peak: usize,
    policy: ScanOutputPolicy,
) -> Option<ExchangeSplitBudget> {
    let row_limit = u128::from(policy.max_rows.get());
    let target = u128::from(policy.soft_target_new_column_bytes);
    // The Int64 vector bounds both carriers' rows. A view can repeat the
    // same extent, so price every occurrence. Dictionary compact sizing
    // can count a key and the complete value for one new occurrence.
    let rows = u128::from(wire_bytes / 8);
    let per_row = u128::from(wire_bytes.max(12)).checked_add(24)?;
    let windows = if per_row >= target {
        rows
    } else {
        // A size-limited window starting empty contains more than the target
        // minus a maximum row. A row-limited window contains row_limit rows.
        // One final window can be short for either reason.
        let size_limited = rows.checked_mul(per_row)? / (target - per_row);
        rows.min(
            1u128
                .checked_add(rows / row_limit)?
                .checked_add(size_limited)?,
        )
    };
    let mut sizing_bytes = 0usize;
    let mut previous_table = 0usize;
    // A distinct dictionary key needs one Int64 record value and one
    // dictionary offset. The two IPC messages cannot overlap each other.
    let dictionary_keys = u128::from(wire_bytes / 12).min(row_limit);
    original_fresh_insertion_allocation_requests_observed::<(usize, usize), (), HashMapResourceError>(
        usize::try_from(dictionary_keys).ok()?,
        &mut |layout| {
            let overflow = HashMapResourceError::Arithmetic("exchange sizing table extent overflow");
            let table = allocated_work_bytes(layout.size()).ok_or(overflow)?;
            // A hash table growth allocates the new table before dropping
            // the previous one. Each rehash finishes before the next call;
            // the warmed Work lane only retains those two live blocks.
            let overlap = table.checked_add(previous_table).ok_or(overflow)?;
            sizing_bytes = sizing_bytes.max(overlap);
            previous_table = table;
            Ok(())
        },
    )
    .ok()?;
    Some(ExchangeSplitBudget {
        peak_bytes: slice_peak,
        windows: usize::try_from(windows.max(1)).ok()?,
        sizing_bytes,
        dictionary_sizing_overlap: None,
    })
}

fn writer_result_layout(schema: &Schema) -> bool {
    // The writer's three control fields and two offset-based payloads are
    // the only variable layout covered by this whole-window proof.
    schema.fields().iter().map(|field| field.data_type()).eq([
        &DataType::Int8,
        &DataType::Int32,
        &DataType::Int64,
        &DataType::Binary,
        &DataType::Binary,
    ])
}

fn with_attribution(bytes: usize) -> Option<usize> {
    // Opaque observations can describe multiple blocks. Only blocks at or
    // above the original allocator band have a footer, so at most this many
    // distinct allocation requests contribute a footer.
    let tagged = bytes / ATTRIBUTION_THRESHOLD_BYTES;
    bytes.checked_add(tagged.checked_mul(ATTRIBUTION_TOKEN_BYTES)?)
}

fn allocated_work_bytes(bytes: usize) -> Option<usize> {
    if bytes < ATTRIBUTION_THRESHOLD_BYTES {
        return Some(0);
    }
    bytes.checked_add(ATTRIBUTION_TOKEN_BYTES)
}
