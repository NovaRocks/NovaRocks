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

use super::buckets::Buckets;
use crate::aggregate_map_core::parse_map_type;
use crate::aggregate_map_source_failure::constructor;
use arrow_array::{
    ArrayRef, MapArray, PrimitiveArray, StructArray,
    types::{ArrowPrimitiveType, Float32Type, Float64Type},
};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder};
use arrow_schema::DataType;
use novarocks_functions::{
    AggregateStateAllocator, KernelFailure, aggregate_host_allocator::HostAggregateAllocator,
    aggregate_scalar::checked_map_output_offset, custody_type_metadata_upper_bound,
    kernel_control::internal, kernel_input::EvaluationCheckpoints,
    scalar_output_operation::with_scalar_output_peak,
    scalar_output_resources::flat_utf8_output_peak,
};
use std::sync::Arc;

// Trino's LinkedHashMap keeps the first key and replaces its weight. Compaction
// sorts the centers, so a single pass over equal Double keys suffices. Preserve
// the original buckets for the next frame and narrow to REAL only after this pass.
fn visit(
    buckets: &[(f64, f64)],
    work: &mut EvaluationCheckpoints<'_>,
    mut write: impl FnMut(f64, f64),
) -> Result<usize, KernelFailure> {
    let Some((&(mut center, mut weight), rest)) = buckets.split_first() else {
        return Ok(0);
    };
    work.step()?;
    let mut length = 1;
    for &(next, next_weight) in rest {
        work.step()?;
        if center.to_bits() != next.to_bits() && !(center.is_nan() && next.is_nan()) {
            write(center, weight);
            length += 1;
            center = next;
        }
        weight = next_weight;
    }
    write(center, weight);
    Ok(length)
}

pub(super) fn emit<'a>(
    frames: impl ExactSizeIterator<Item = &'a Option<Buckets>> + Clone,
    data_type: &DataType,
    host: &Arc<dyn AggregateStateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let (field, fields, sorted) = parse_map_type(data_type)?;
    let width = match (fields[0].data_type(), fields[1].data_type()) {
        (DataType::Float32, DataType::Float32) => size_of::<f32>(),
        (DataType::Float64, DataType::Float64) => size_of::<f64>(),
        _ => return Err(internal("numeric_histogram has incompatible MAP columns")),
    };
    let rows = frames.len();
    let mut entries = 0;
    for frame in frames.clone() {
        work.step()?;
        if let Some(buckets) = frame {
            entries = checked_map_output_offset(entries, visit(buckets, work, |_, _| {})?)?;
        }
    }
    let entries = entries as usize;
    let payload = entries
        .checked_mul(2 * width)
        .ok_or(KernelFailure::ResourceExhausted)?;
    // MAP uses the same i32 offsets and validity as Utf8, plus the entries
    // struct and its two non-null primitive columns.
    let peak = flat_utf8_output_peak(payload, rows)?
        .checked_add(custody_type_metadata_upper_bound(3)?)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
    let output = with_scalar_output_peak(peak, Arc::clone(host), &allocator, work, |work| {
        let mut offsets = OffsetBufferBuilder::<i32>::new(rows);
        let mut validity = NullBufferBuilder::new(rows);
        let columns = if fields[0].data_type() == &DataType::Float32 {
            columns::<Float32Type>(
                frames,
                entries,
                |x| x as f32,
                &mut offsets,
                &mut validity,
                work,
            )?
        } else {
            columns::<Float64Type>(frames, entries, |x| x, &mut offsets, &mut validity, work)?
        };
        let values = StructArray::try_new(fields, columns, None).map_err(constructor)?;
        let map = MapArray::try_new(field, offsets.finish(), values, validity.finish(), sorted)
            .map_err(constructor)?;
        Ok(Arc::new(map) as ArrayRef)
    })?;
    Ok(output.values)
}

fn columns<'a, T: ArrowPrimitiveType>(
    frames: impl Iterator<Item = &'a Option<Buckets>>,
    entries: usize,
    cast: fn(f64) -> T::Native,
    offsets: &mut OffsetBufferBuilder<i32>,
    validity: &mut NullBufferBuilder,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Vec<ArrayRef>, KernelFailure> {
    let mut keys = Vec::new();
    let mut values = Vec::new();
    for column in [&mut keys, &mut values] {
        column
            .try_reserve_exact(entries)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
    }
    for frame in frames {
        work.step()?;
        validity.append(frame.is_some());
        let count = visit(
            frame.as_deref().unwrap_or_default(),
            work,
            |center, weight| {
                keys.push(cast(center));
                values.push(cast(weight));
            },
        )?;
        offsets.push_length(count);
    }
    Ok(vec![
        Arc::new(PrimitiveArray::<T>::new(keys.into(), None)),
        Arc::new(PrimitiveArray::<T>::new(values.into(), None)),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
    use arrow_array::{Array, cast::AsArray};
    use arrow_schema::Field;
    use novarocks_functions::KernelEvaluationControl;

    fn result(
        host: &Arc<Host>,
        control: &dyn KernelEvaluationControl,
        ty: DataType,
        pairs: &[(f64, f64)],
    ) -> Result<ArrayRef, KernelFailure> {
        let field = Field::new_map(
            "histogram",
            "entries",
            Field::new("key", ty.clone(), false),
            Field::new("value", ty, true),
            false,
            true,
        );
        let owner: Arc<dyn AggregateStateAllocator> = host.clone();
        let mut buckets = Buckets::new_in(HostAggregateAllocator::try_new(owner.clone())?);
        buckets.extend_from_slice(pairs);
        let frames = [None, Some(buckets), None];
        emit(
            frames.iter(),
            field.data_type(),
            &owner,
            &mut EvaluationCheckpoints::new(control),
        )
    }

    #[test]
    fn double_keys_keep_signed_zeros_and_overwrite_duplicate_weights() {
        let host = Arc::new(Host::default());
        let array = result(
            &host,
            &control(&host, None),
            DataType::Float64,
            &[
                (-0.0, 1.0),
                (0.0, 2.0),
                (2.0, 1.0),
                (2.0, 4.0),
                (f64::NAN, 5.0),
                (-f64::NAN, 6.0),
            ],
        )
        .unwrap();
        let map = array.as_map();
        assert!(map.is_null(0) && map.is_valid(1) && map.is_null(2));
        assert_eq!(map.value_offsets(), &[0, 0, 4, 4]);
        let keys = map.keys().as_primitive::<Float64Type>();
        assert_eq!(keys.value(0).to_bits(), (-0.0_f64).to_bits());
        assert_eq!(keys.value(1).to_bits(), 0.0_f64.to_bits());
        assert_eq!(keys.value(2), 2.0);
        assert!(keys.value(3).is_nan());
        let weights = map.values().clone();
        drop(array);
        assert!(!host.ledger.lock().unwrap().loans.is_empty());
        assert_eq!(
            weights.as_primitive::<Float64Type>().values().as_ref(),
            &[1.0, 2.0, 4.0, 6.0]
        );
        drop(weights);
        clean(&host);
    }

    #[test]
    fn real_rounding_preserves_distinct_double_centers() {
        let host = Arc::new(Host::default());
        let array = result(
            &host,
            &control(&host, None),
            DataType::Float32,
            &[(1.99999998, 1.00000001), (2.0, 4.0)],
        )
        .unwrap();
        let map = array.as_map();
        assert_eq!(
            map.keys().as_primitive::<Float32Type>().values().as_ref(),
            &[2.0, 2.0]
        );
        assert_eq!(
            map.values().as_primitive::<Float32Type>().values().as_ref(),
            &[1.0, 4.0]
        );
        drop(array);
        clean(&host);
    }

    #[test]
    fn cancellation_and_output_refusal_release_buffers() {
        let host = Arc::new(Host::default());
        let pairs = vec![(1.0, 1.0); 1024];
        let probe = control(&host, None);
        drop(result(&host, &probe, DataType::Float64, &pairs).unwrap());
        clean(&host);
        let stop = probe
            .checks
            .lock()
            .unwrap()
            .iter()
            .position(|&(units, loans)| units > 0 && loans > 0)
            .expect("bucket traversal during output reservation");
        let cancel = control(&host, Some((stop, KernelFailure::Cancelled)));
        assert_eq!(
            result(&host, &cancel, DataType::Float64, &pairs).unwrap_err(),
            KernelFailure::Cancelled
        );
        clean(&host);
        let denied = Arc::new(Host {
            refusal: Some((0, KernelFailure::ResourceExhausted)),
            ..Host::default()
        });
        assert_eq!(
            result(&denied, &control(&denied, None), DataType::Float64, &pairs).unwrap_err(),
            KernelFailure::ResourceExhausted
        );
        clean(&denied);
    }
}
