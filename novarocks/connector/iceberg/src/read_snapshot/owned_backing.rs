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

//! The original read Source funds decoded entries and new observation backing.

use crate::delete_semantics::{
    CanonicalScalar, DeleteKind, FieldMetrics, RawDeleteFile, TypedPartition,
};
use crate::iceberg::spec::{
    DataFile, Datum, Literal, ManifestEntry, ManifestEntryRef, ManifestFile, PrimitiveLiteral,
    Struct,
};
use crate::read_model::IcebergDataFileMetadata;
use crate::scan_model::IcebergColumnStats;
use novarocks_connector_api::connector::{
    ConnectorMetadataBacking, ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_scalar_types::owned_resources::{
    hashmap::fresh_table_layout, layout::arc_layout, vec::original_resize_growth,
};
use std::alloc::Layout;
use std::fmt::{self, Write};
use std::sync::Arc;

use super::{ReadFailure, original_scan_failure};

pub(crate) struct ScanBacking {
    context: Option<Arc<ConnectorRequestContext>>,
    receipt: Option<Box<dyn ConnectorMetadataBacking>>,
    bytes: u64,
}

impl ScanBacking {
    pub(crate) fn new(context: Option<&Arc<ConnectorRequestContext>>) -> Self {
        Self {
            context: context.cloned(),
            receipt: None,
            bytes: 0,
        }
    }

    /// Whether this storage is charged to a request.
    pub(super) const fn is_governed(&self) -> bool {
        self.context.is_some()
    }

    pub(crate) fn reserve(&mut self, peak: u64) -> Result<(), ConnectorError> {
        if peak <= self.bytes {
            return Ok(());
        }
        if let Some(context) = &self.context {
            context.check_active()?;
        }
        if let Some(receipt) = &mut self.receipt {
            receipt.try_grow(peak - self.bytes)?;
        } else if let Some(context) = &self.context {
            self.receipt = context.reserve_metadata_backing(peak)?;
        }
        self.bytes = peak;
        Ok(())
    }

    pub(super) fn release_to(&mut self, live: u64) {
        assert!(live <= self.bytes);
        if let Some(receipt) = &mut self.receipt {
            receipt.release_destroyed(self.bytes - live);
        }
        self.bytes = live;
    }

    pub(super) fn grow(&mut self, additional: u64) -> Result<(), ReadFailure> {
        let peak = add(self.bytes, additional)?;
        self.reserve(peak).map_err(original_scan_failure)
    }

    pub(super) fn retire(&mut self, bytes: u64) {
        self.release_to(
            self.bytes
                .checked_sub(bytes)
                .expect("known retired backing"),
        );
    }

    pub(super) fn partition_key(
        &mut self,
        partition: &Struct,
    ) -> Result<Option<String>, ReadFailure> {
        if partition.fields().is_empty() {
            return Ok(None);
        }
        let mut layout = DebugStringLayout(0);
        write!(layout, "{partition:?}").map_err(|_| overflow())?;
        self.grow(array_bytes::<u8>(layout.0)?)?;
        let mut key = String::new();
        key.try_reserve_exact(layout.0).map_err(|_| overflow())?;
        write!(key, "{partition:?}").expect("String accepts the measured partition key");
        debug_assert_eq!(key.len(), layout.0);
        Ok(Some(key))
    }

    pub(super) fn into_retention(self) -> Option<Arc<ScanRetention>> {
        self.receipt
            .map(|receipt| Arc::new(ScanRetention { _backing: receipt }))
    }

    pub(super) fn finish_entry<T>(
        mut self,
        retained: u64,
    ) -> Result<Option<Arc<ScanRetention>>, ReadFailure> {
        let retained = add(retained, add(arc_bytes::<T>()?, shared_retention_bytes()?)?)?;
        if retained > self.bytes {
            return Err(original_scan_failure(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "Retained Iceberg entry exceeded its admitted allocation layout",
            )));
        }
        self.release_to(retained);
        Ok(self.into_retention())
    }
}

struct DebugStringLayout(usize);

impl Write for DebugStringLayout {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.0 = self.0.checked_add(value.len()).ok_or(fmt::Error)?;
        Ok(())
    }
}

pub(crate) struct ScanRetention {
    _backing: Box<dyn ConnectorMetadataBacking>,
}

impl std::fmt::Debug for ScanRetention {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ScanRetention")
    }
}

pub(super) fn shared_retention_bytes() -> Result<u64, ReadFailure> {
    arc_bytes::<ScanRetention>()
}

pub(super) fn arc_bytes<T>() -> Result<u64, ReadFailure> {
    Ok(arc_layout(Layout::new::<T>())
        .map_err(|_| overflow())?
        .size() as u64)
}

pub(crate) struct ChargedVec<T> {
    values: Vec<T>,
    backing: ScanBacking,
}

impl<T> ChargedVec<T> {
    pub(crate) fn new(context: Option<&Arc<ConnectorRequestContext>>) -> Self {
        Self {
            values: Vec::new(),
            backing: ScanBacking::new(context),
        }
    }

    pub(crate) fn push(&mut self, value: T) -> Result<(), ReadFailure> {
        if self.backing.context.is_some() && self.values.len() == self.values.capacity() {
            let old = self.values.capacity();
            let new = old.checked_mul(2).ok_or_else(overflow)?.max(4);
            self.backing.grow(array_bytes::<T>(new)?)?;
            self.values
                .try_reserve_exact(new - self.values.len())
                .map_err(|_| overflow())?;
            self.backing.release_to(array_bytes::<T>(new)?);
        }
        self.values.push(value);
        Ok(())
    }

    pub(super) fn as_slice(&self) -> &[T] {
        &self.values
    }

    pub(super) fn len(&self) -> usize {
        self.values.len()
    }
}

impl<T> IntoIterator for ChargedVec<T> {
    type Item = T;
    type IntoIter = ChargedIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        ChargedIter {
            values: self.values.into_iter(),
            _backing: self.backing,
        }
    }
}

/// Holds the charge of the whole vector until it is dropped.
pub(crate) struct ChargedIter<T> {
    values: std::vec::IntoIter<T>,
    _backing: ScanBacking,
}

impl<T> Iterator for ChargedIter<T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        self.values.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.values.size_hint()
    }
}

impl<T> ExactSizeIterator for ChargedIter<T> {}

pub(super) struct DecodedEntries {
    pub(super) entries: Vec<ManifestEntryRef>,
    _backing: Option<Box<dyn ConnectorMetadataBacking>>,
}

impl DecodedEntries {
    pub(super) fn admit(
        entries: Vec<ManifestEntryRef>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ReadFailure> {
        let bytes = array_bytes::<ManifestEntryRef>(entries.capacity())?;
        let entry_bytes = arc_layout(Layout::new::<ManifestEntry>())
            .map_err(|_| overflow())?
            .size() as u64;
        let bytes = entries.iter().try_fold(bytes, |total, entry| {
            context.check_active().map_err(original_scan_failure)?;
            add(
                add(total, entry_bytes)?,
                data_file_bytes(entry.data_file())?,
            )
        })?;
        let backing = context
            .reserve_metadata_backing(bytes)
            .map_err(original_scan_failure)?;
        Ok(Self {
            entries,
            _backing: backing,
        })
    }
}

pub(super) fn overflow() -> ReadFailure {
    original_scan_failure(ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "Iceberg manifest backing size is unrepresentable",
    ))
}

pub(super) fn add(left: u64, right: u64) -> Result<u64, ReadFailure> {
    left.checked_add(right).ok_or_else(overflow)
}

pub(super) fn array_bytes<T>(capacity: usize) -> Result<u64, ReadFailure> {
    Layout::array::<T>(capacity)
        .map(|layout| layout.size() as u64)
        .map_err(|_| overflow())
}

fn avro_sequence_capacity<T>(len: usize) -> Result<usize, ReadFailure> {
    if len == 0 {
        return Ok(0);
    }
    let minimum = original_resize_growth::<T>(0, 0, 1)
        .map_err(|_| overflow())?
        .requested_capacity;
    len.max(minimum)
        .checked_next_power_of_two()
        .ok_or_else(overflow)
}

pub(super) fn manifest_list_bytes(entries: &[ManifestFile]) -> Result<u64, ReadFailure> {
    // The locked SDK exposes only the slice. Its Avro sequence visitor pushes
    // without a size hint, and its fallible conversion can reuse that allocation.
    // The public descriptor is at least as large as each versioned serde record.
    let descriptors =
        crate::manifest::target_query::descriptor_bytes(entries.iter()).map_err(|_| overflow())?;
    let spare = avro_sequence_capacity::<ManifestFile>(entries.len())? - entries.len();
    add(descriptors, array_bytes::<ManifestFile>(spare)?)
}

fn arc_array_bytes<T>(len: usize) -> Result<u64, ReadFailure> {
    let elements = Layout::array::<T>(len).map_err(|_| overflow())?;
    Ok(arc_layout(elements).map_err(|_| overflow())?.size() as u64)
}

pub(super) fn path_bytes(path: &str) -> Result<u64, ReadFailure> {
    arc_array_bytes::<u8>(path.len())
}

pub(super) fn table_bytes<K, V>(capacity: usize) -> Result<u64, ReadFailure> {
    fresh_table_layout::<K, V>(capacity)
        .map(|facts| facts.request_bytes_upper_bound as u64)
        .map_err(|_| overflow())
}

fn primitive_bytes(value: &PrimitiveLiteral) -> u64 {
    match value {
        PrimitiveLiteral::String(text) => text.capacity() as u64,
        PrimitiveLiteral::Binary(bytes) => bytes.capacity() as u64,
        _ => 0,
    }
}

pub(super) fn partition_bytes(value: &Struct) -> Result<u64, ReadFailure> {
    value.iter().flatten().try_fold(
        array_bytes::<Option<Literal>>(value.fields().len())?,
        |total, value| {
            // Iceberg partition transform output types are primitive.
            if let Literal::Primitive(value) = value {
                add(total, primitive_bytes(value))
            } else {
                Err("Iceberg manifest contains a non-primitive partition value"
                    .to_owned()
                    .into())
            }
        },
    )
}

pub(super) fn data_file_bytes(file: &DataFile) -> Result<u64, ReadFailure> {
    // The pinned Avro serde visitor copies strings. Its sequence visitor
    // supplies no size hint, so bound the spare capacity of moved offset and ID
    // vectors. The raw file conversion copies key metadata into a Vec.
    let partition = file.partition();
    let fields = partition.fields().len();
    // The raw record uses a (String, RawLiteralEnum) sequence. Two Vec
    // headers hold its largest variant and a third covers the discriminant
    // and padding. During conversion the SDK can reuse those record slots.
    type RawPartitionSlot = (String, [Vec<()>; 3]);
    let raw_slots = avro_sequence_capacity::<RawPartitionSlot>(fields)?;
    let typed_slots = avro_sequence_capacity::<Option<Literal>>(fields)?;
    let field_bytes = array_bytes::<RawPartitionSlot>(raw_slots)?
        .max(array_bytes::<Option<Literal>>(typed_slots)?);
    let fixed_fields = array_bytes::<Option<Literal>>(fields)?;
    let mut total = add(partition_bytes(partition)?, field_bytes - fixed_fields)?;
    total = add(total, file.file_path().len() as u64)?;
    total = add(
        total,
        file.referenced_data_file().as_deref().map_or(0, str::len) as u64,
    )?;
    total = add(total, file.key_metadata().map_or(0, <[u8]>::len) as u64)?;
    total = add(
        total,
        array_bytes::<i64>(avro_sequence_capacity::<i64>(
            file.split_offsets().map_or(0, <[i64]>::len),
        )?)?,
    )?;
    total = add(
        total,
        array_bytes::<i32>(avro_sequence_capacity::<i32>(
            file.equality_ids().as_ref().map_or(0, Vec::len),
        )?)?,
    )?;
    for map in [
        file.column_sizes(),
        file.value_counts(),
        file.null_value_counts(),
        file.nan_value_counts(),
    ] {
        total = add(total, table_bytes::<i32, u64>(map.capacity())?)?;
    }
    for map in [file.lower_bounds(), file.upper_bounds()] {
        total = add(total, table_bytes::<i32, Datum>(map.capacity())?)?;
        for bound in map.values() {
            total = add(total, primitive_bytes(bound.literal()))?;
        }
    }
    Ok(total)
}

/// Prospective geometry of the original partition/metric owners while
/// constructing one observation entry. They allocate the typed slices and
/// their construction Vecs together, and convert between insertion-only
/// BTreeMap storage and a temporary ordered Vec.
pub(super) fn observation_entry_bytes(file: &DataFile) -> Result<u64, ReadFailure> {
    let len = file.partition().fields().len();
    let mut bytes = add(
        arc_array_bytes::<(i32, crate::iceberg::spec::PrimitiveType)>(len)?,
        arc_array_bytes::<Option<CanonicalScalar>>(len)?,
    )?;
    bytes = add(
        bytes,
        array_bytes::<(i32, crate::iceberg::spec::PrimitiveType)>(len)?,
    )?;
    bytes = add(bytes, array_bytes::<Option<CanonicalScalar>>(len)?)?;
    for value in file.partition().iter().flatten() {
        if let Literal::Primitive(PrimitiveLiteral::String(text)) = value {
            bytes = add(bytes, path_bytes(text)?)?;
        } else if let Literal::Primitive(PrimitiveLiteral::Binary(data)) = value {
            bytes = add(bytes, arc_array_bytes::<u8>(data.len())?)?;
        }
    }
    let metric_slots = manifest_metric_slots(file).ok_or_else(overflow)?;
    let metrics = array_bytes::<(i32, FieldMetrics)>(metric_slots)?;
    bytes = add(
        bytes,
        add(array_bytes::<i32>(metric_slots)?, add(metrics, metrics)?)?,
    )?;
    for map in [file.lower_bounds(), file.upper_bounds()] {
        for datum in map.values() {
            bytes = add(bytes, primitive_bytes(datum.literal()))?;
        }
    }
    bytes = add(bytes, path_bytes(file.file_path())?)?;
    Ok(bytes)
}

pub(super) fn retained_entry_bytes(
    partition: &TypedPartition,
    metrics: &crate::delete_semantics::FileMetrics,
    path: &str,
) -> Result<u64, ReadFailure> {
    let mut bytes = add(
        arc_array_bytes::<(i32, crate::iceberg::spec::PrimitiveType)>(partition.fields().len())?,
        arc_array_bytes::<Option<CanonicalScalar>>(partition.values().len())?,
    )?;
    for value in partition.values().iter().flatten() {
        let payload = match value {
            CanonicalScalar::String(value) => path_bytes(value)?,
            CanonicalScalar::Binary(value) => arc_array_bytes::<u8>(value.len())?,
            _ => 0,
        };
        bytes = add(bytes, payload)?;
    }
    bytes = add(
        bytes,
        array_bytes::<(i32, FieldMetrics)>(metrics.slot_capacity())?,
    )?;
    for (_, field) in metrics.fields() {
        for datum in [&field.lower_bound, &field.upper_bound]
            .into_iter()
            .flatten()
        {
            bytes = add(bytes, primitive_bytes(datum.literal()))?;
        }
    }
    add(bytes, path_bytes(path)?)
}

pub(super) fn retained_delete_bytes(file: &RawDeleteFile) -> Result<u64, ReadFailure> {
    let bytes = retained_entry_bytes(&file.partition, &file.metrics, file.address.path())?;
    let key = arc_array_bytes::<u8>(file.read.key_metadata.len())?;
    let kind = match &file.kind {
        DeleteKind::DeletionVector { exact_target }
        | DeleteKind::Position {
            exact_target: Some(exact_target),
        } => path_bytes(exact_target)?,
        DeleteKind::Position { exact_target: None } => {
            derived_position_target_bytes(&file.metrics)?
        }
        DeleteKind::Equality(fields) => {
            arc_array_bytes::<(i32, crate::iceberg::spec::PrimitiveType)>(fields.fields().len())?
        }
    };
    add(bytes, add(key, kind)?)
}

fn derived_position_target_bytes(
    metrics: &crate::delete_semantics::FileMetrics,
) -> Result<u64, ReadFailure> {
    use crate::delete_semantics::POSITION_FILE_PATH_FIELD_ID;
    if let Some(PrimitiveLiteral::String(path)) = metrics
        .get(POSITION_FILE_PATH_FIELD_ID)
        .and_then(|metrics| metrics.lower_bound.as_ref())
        .map(Datum::literal)
    {
        path_bytes(path)
    } else {
        Ok(0)
    }
}

pub(super) fn manifest_metric_slots(file: &DataFile) -> Option<usize> {
    [
        file.value_counts().len(),
        file.null_value_counts().len(),
        file.nan_value_counts().len(),
        file.lower_bounds().len(),
        file.upper_bounds().len(),
    ]
    .into_iter()
    .try_fold(0usize, usize::checked_add)
}

pub(super) fn delete_entry_bytes(file: &DataFile) -> Result<u64, ReadFailure> {
    let mut bytes = arc_array_bytes::<u8>(file.key_metadata().map_or(0, <[u8]>::len))?;
    if let Some(path) = file.referenced_data_file() {
        bytes = add(bytes, path_bytes(&path)?)?;
    } else if let Some(PrimitiveLiteral::String(path)) = file
        .lower_bounds()
        .get(&crate::delete_semantics::POSITION_FILE_PATH_FIELD_ID)
        .map(Datum::literal)
    {
        bytes = add(bytes, path_bytes(path)?)?;
    }
    if let Some(ids) = file.equality_ids() {
        let len = ids.len();
        let id_bytes = array_bytes::<i32>(len)?;
        bytes = add(bytes, add(id_bytes, id_bytes)?)?;
        bytes = add(
            bytes,
            array_bytes::<(i32, crate::iceberg::spec::PrimitiveType)>(len)?,
        )?;
        bytes = add(
            bytes,
            arc_array_bytes::<(i32, crate::iceberg::spec::PrimitiveType)>(len)?,
        )?;
    }
    Ok(bytes)
}

pub(super) fn projected_file_bytes(
    file: &DataFile,
    field_names: &std::collections::HashMap<i32, String>,
) -> Result<u64, ReadFailure> {
    let mut bytes = add(
        arc_bytes::<IcebergDataFileMetadata>()?,
        file.file_path().len() as u64,
    )?;
    bytes = add(
        bytes,
        array_bytes::<i64>(file.split_offsets().map_or(0, <[i64]>::len))?,
    )?;
    bytes = add(bytes, file.key_metadata().map_or(0, <[u8]>::len) as u64)?;
    for map in [
        file.value_counts(),
        file.null_value_counts(),
        file.nan_value_counts(),
    ] {
        bytes = add(bytes, table_bytes::<i32, u64>(map.capacity())?)?;
    }
    for bounds in [file.lower_bounds(), file.upper_bounds()] {
        bytes = add(bytes, table_bytes::<i32, Datum>(bounds.capacity())?)?;
        for bound in bounds.values() {
            bytes = add(bytes, primitive_bytes(bound.literal()))?;
        }
    }
    let mut ids = 0usize;
    for (field_id, name) in field_names {
        let lower = file.lower_bounds().get(field_id);
        let upper = file.upper_bounds().get(field_id);
        if lower.is_none()
            && upper.is_none()
            && !file.value_counts().contains_key(field_id)
            && !file.null_value_counts().contains_key(field_id)
            && !file.column_sizes().contains_key(field_id)
        {
            continue;
        }
        ids = ids.checked_add(1).ok_or_else(overflow)?;
        bytes = add(bytes, name.len() as u64)?;
        for datum in [lower, upper].into_iter().flatten() {
            // Serialized fixed-width primitive values use at most 16 bytes.
            // Strings and binary values use their actual payload.
            let payload = match datum.literal() {
                PrimitiveLiteral::String(text) => text.len() as u64,
                PrimitiveLiteral::Binary(data) => data.len() as u64,
                _ => 16,
            };
            bytes = add(bytes, add(payload, payload)?)?;
        }
    }
    let stats_capacity = table_bytes::<String, IcebergColumnStats>(ids)?;
    let id_capacity = [
        file.value_counts().len(),
        file.null_value_counts().len(),
        file.column_sizes().len(),
        file.lower_bounds().len(),
        file.upper_bounds().len(),
    ]
    .into_iter()
    .try_fold(0usize, |sum, len| sum.checked_add(len).ok_or_else(overflow))?;
    let id_storage = table_bytes::<i32, ()>(id_capacity)?;
    // Hash table replacement can have both owned buffers live.
    add(
        bytes,
        add(
            add(stats_capacity, stats_capacity)?,
            add(id_storage, id_storage)?,
        )?,
    )
}
