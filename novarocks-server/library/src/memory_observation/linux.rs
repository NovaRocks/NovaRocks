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

//! Run in separate nextest processes. Observe the installed global allocator,
//! the C entry points and the process's own RSS while exercising Parquet.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryTrackingContext,
};
use parquet::arrow::{
    ArrowWriter, PARQUET_FIELD_ID_META_KEY, arrow_reader::ParquetRecordBatchReaderBuilder,
};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use super::*;

fn query_context() -> MemoryTrackingContext {
    let manager = LocalMemoryManager::for_worker(1 << 30, 0, 1 << 30).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

fn binding() -> bool {
    let malloc = libc::malloc as *const ();
    let free = libc::free as *const ();
    let jemalloc_malloc = tikv_jemalloc_sys::malloc as *const ();
    let jemalloc_free = tikv_jemalloc_sys::free as *const ();
    eprintln!(
        "pid={} malloc={malloc:p} free={free:p} jemalloc_malloc={jemalloc_malloc:p} jemalloc_free={jemalloc_free:p}",
        std::process::id()
    );
    malloc == jemalloc_malloc && free == jemalloc_free
}

fn observe(phase: &str, context: &MemoryTrackingContext) -> AllocatorSample {
    let start = Instant::now();
    let allocator = sample_allocator();
    let accounted = context.query().accounted_bytes();
    let outstanding = context.query().outstanding_growth_bytes();
    let rss = process_resident_bytes();
    let anonymous = cgroup_memory::probe().and_then(|group| {
        group
            .map(|group| {
                cgroup_memory::anonymous_bytes(&group.layout, |path| fs::read_to_string(path))
            })
            .transpose()
    });
    eprintln!(
        "phase={phase} allocator={allocator:?} query_accounted={accounted} outstanding={outstanding} rss={rss:?} cgroup_anonymous={anonymous:?} sampling_span={:?}",
        start.elapsed()
    );
    assert!(allocator.allocated_bytes().is_some());
    assert!(allocator.active_bytes().is_some());
    assert!(allocator.resident_bytes().is_some());
    allocator
}

#[test]
fn linux_malloc_binding() {
    const SIZE: usize = 8 << 20;
    let same_heap = binding();
    let context = query_context();
    // Calibrate the binding with a Rust allocation of the same size.
    let rust = context
        .run(|| std::hint::black_box(vec![1u8; SIZE]))
        .unwrap();
    assert!(context.query().accounted_bytes() >= SIZE as i64);
    drop(rust);
    let before = observe("before", &context);
    let balances = || {
        (
            context.query().accounted_bytes(),
            context.query().outstanding_growth_bytes(),
        )
    };
    let original = balances();
    // SAFETY: The non-null malloc result owns SIZE writable bytes. Retain it
    // across the sample and free it exactly once through the same C API.
    let pointer = context.run(|| unsafe { libc::malloc(SIZE) }).unwrap();
    assert!(!pointer.is_null());
    unsafe { pointer.cast::<u8>().write_bytes(0xa5, SIZE) };
    std::hint::black_box(pointer);
    let live = observe("live", &context);
    let during = balances();
    context.run(|| unsafe { libc::free(pointer) }).unwrap();
    let released = observe("released", &context);
    assert_eq!(during, original);
    assert_eq!(balances(), original);
    assert!(
        same_heap,
        "C allocation symbols did not resolve to jemalloc"
    );
    assert!(live.allocated_bytes().unwrap() >= before.allocated_bytes().unwrap() + SIZE as u64);
    assert!(released.allocated_bytes().unwrap() < live.allocated_bytes().unwrap());
}

#[test]
fn linux_zstd_parquet() {
    // The independent scan probe may request an exclusive output directory.
    // Ordinary runs neither publish nor require a previously generated file.
    if let Some(directory) = std::env::var_os("NOVAROCKS_TEST_ZSTD_OUTPUT_DIR") {
        fs::create_dir(&directory).expect("create a fresh ZSTD fixture directory");
        write_and_verify(Path::new(&directory));
    } else {
        let temporary = tempfile::tempdir().unwrap();
        write_and_verify(temporary.path());
    }
}

fn write_and_verify(directory: &Path) {
    const BATCH_ROWS: i64 = 1024;
    const BATCHES: usize = 3;
    let _same_heap = binding();
    let context = query_context();
    let field = |name: &str, id: i32| {
        Field::new(name, DataType::Int64, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    };
    let schema = Arc::new(Schema::new(vec![field("id", 1), field("value_col", 2)]));
    let path = directory.join("data.parquet");
    let mut expected = BufWriter::new(File::create_new(directory.join("expected.tsv")).unwrap());
    let value = |id: i64| id * id - 17;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create_new(&path).unwrap(),
        schema.clone(),
        Some(properties),
    )
    .unwrap();
    observe("before_write", &context);
    for batch_index in 0..BATCHES {
        let start = batch_index as i64 * BATCH_ROWS;
        let ids = start..start + BATCH_ROWS;
        for id in ids.clone() {
            writeln!(expected, "{id}\t{}", value(id)).unwrap();
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                Arc::new(Int64Array::from_iter_values(ids.map(value))),
            ],
        )
        .unwrap();
        context
            .run(|| {
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            })
            .unwrap();
        observe("zstd_row_group_written", &context);
    }
    expected.flush().unwrap();
    writer.close().unwrap();

    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), BATCHES);
    for group in reader.metadata().row_groups() {
        assert_eq!(group.columns().len(), 2);
        for (index, column) in group.columns().iter().enumerate() {
            assert!(matches!(column.compression(), Compression::ZSTD(_)));
            let field = column.column_descr().get_basic_info();
            assert!(field.has_id());
            assert_eq!(field.id(), index as i32 + 1);
            assert_eq!(field.name(), schema.field(index).name());
        }
    }
    let mut reader = reader.with_batch_size(BATCH_ROWS as usize).build().unwrap();
    let mut next_id = 0;
    while let Some(batch) = context.run(|| reader.next()).unwrap() {
        let batch = batch.unwrap();
        observe("zstd_batch_read", &context);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.null_count(), 0);
        assert_eq!(values.null_count(), 0);
        for row in 0..batch.num_rows() {
            assert_eq!(ids.value(row), next_id);
            assert_eq!(values.value(row), value(next_id));
            next_id += 1;
        }
    }
    assert_eq!(next_id, BATCHES as i64 * BATCH_ROWS);
}
