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

//! Track the reader's allocation requests for buffers and view headers.

use super::*;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Mutex;

struct Control(Mutex<Vec<u32>>);
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.0.lock().unwrap().push(units);
        Ok(())
    }
}
#[test]
fn exact_opaque_bytes_and_pinned_arc_requests_have_no_pool_feature() {
    let control = Control(Mutex::new(Vec::new()));
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let bytes = environment(&mut work).unwrap();
    assert_eq!(bytes.size(), 5 * size_of::<usize>());
    assert_eq!(
        Layout::new::<MutableBuffer>(),
        Layout::new::<NoPoolMutableBuffer>()
    );
    for payload in [Layout::new::<u8>(), Layout::new::<Schema>(), bytes] {
        let request = arc_layout(payload).unwrap();
        assert_eq!(request, payload);
    }
    assert!(array_layout::<Buffer>(usize::MAX).is_err());
    let huge = Layout::from_size_align(isize::MAX as usize, 1).unwrap();
    assert_eq!(arc_layout(huge).unwrap(), huge);
    work.finish().unwrap();
}
#[test]
fn view_header_payload_counts_variadic_records_before_and_after_insertion() {
    let control = Control(Mutex::new(Vec::new()));
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    for count in [0usize, 1, 2, 4, 257] {
        let mut requests = Requests::default();
        requests.view_to_data(count, &mut work).unwrap();
        let records = count + 1;
        assert_eq!(requests.bytes, (count + records) * mem::size_of::<Buffer>());
        assert_eq!(requests.count, if count == 0 { 1 } else { 2 });
    }
    work.finish().unwrap();
}
#[test]
fn concrete_flat_object_requests_follow_the_actual_make_array_classes() {
    for (ty, expected) in [
        (DataType::Null, Layout::new::<NullArray>()),
        (DataType::Boolean, Layout::new::<BooleanArray>()),
        (DataType::Int64, Layout::new::<Int64Array>()),
        (
            DataType::Decimal256(76, 0),
            Layout::new::<Decimal256Array>(),
        ),
        (DataType::Utf8, Layout::new::<StringArray>()),
        (DataType::BinaryView, Layout::new::<BinaryViewArray>()),
    ] {
        assert_eq!(concrete_array_layout(&ty).unwrap(), expected);
    }
    let lock = include_str!("../../../../../../Cargo.lock");
    assert!(locked_family(lock.as_bytes()));
    assert_eq!(
        crate::resource_source_model::LOCKED_ARROW_VERSION,
        arrow::ARROW_VERSION
    );
    let changed = lock.replacen(
        &format!(
            "name = \"arrow-array\"\nversion = \"{}\"",
            crate::resource_source_model::LOCKED_ARROW_VERSION
        ),
        "name = \"arrow-array\"\nversion = \"999.0.0\"",
        1,
    );
    assert!(!locked_family(changed.as_bytes()));
    // These probes test actual identity/source completeness, not an
    // independently hardcoded release compatibility policy.
    for member in ["arrow-array", "flatbuffers"] {
        let record = lock
            .split("[[package]]")
            .find(|record| {
                record
                    .lines()
                    .any(|line| line == format!("name = \"{member}\""))
            })
            .unwrap();
        let duplicate = format!("{lock}\n[[package]]{record}");
        assert!(!locked_family(duplicate.as_bytes()));
        let bad_source = record.replacen(
            "source = \"registry+https://github.com/rust-lang/crates.io-index\"",
            "source = \"registry+https://example.invalid/index\"",
            1,
        );
        assert_ne!(bad_source, record);
        assert!(!locked_family(
            lock.replacen(record, &bad_source, 1).as_bytes()
        ));
    }
}
#[test]
fn actual_flat_stream_families_supply_checked_structural_requests() {
    use crate::{
        ipc_flat_batch_v2::FlatBatchProjectionLimits,
        ipc_flat_stream_v2::{FlatStreamProjectionLimits, preflight_flat_constant_stream},
    };
    use arrow::{datatypes::Field, ipc::writer::StreamWriter, record_batch::RecordBatch};
    use novarocks_arrow_ipc_frame::VerifierOptions;
    use novarocks_constant_types::ConstantPolicy;
    use novarocks_scalar_types::FunctionValueType;
    use std::sync::Arc;

    let bounds = FlatStreamProjectionLimits {
        max_input_bytes: 65536,

        batch: FlatBatchProjectionLimits {
            max_metadata_bytes: 16384,
            max_body_bytes: 16384,
            max_rows: 16,
            max_buffer_descriptors: 16,
            max_view_validation_bytes: 1024,
        },
    };
    let verifier = VerifierOptions {
        max_depth: 67,
        max_tables: 64,
        max_apparent_size: 65536,
        ignore_missing_null_terminator: false,
    };
    let policy = ConstantPolicy {
        max_rows: 16,
        max_array_nodes: 1,
        max_logical_elements: 16,
        max_retained_buffer_bytes: 65536,
        max_type_depth: 64,
        max_type_nodes: 1,
        max_dictionary_depth: 0,
        max_metadata_bytes: 1024,
        max_library_validation_work: 65536,
        max_library_validation_bytes: 65536,
    };
    let mut by_family = Vec::new();
    for array in [
        Arc::new(NullArray::new(3)) as ArrayRef,
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        Arc::new(Int64Array::from(vec![Some(71), None, Some(-71)])),
        Arc::new(StringArray::from(vec![Some("first"), None, Some("last")])),
        Arc::new(StringViewArray::from(vec![
            Some("a long view payload"),
            None,
            Some("a long view payload"),
        ])),
    ] {
        let field = Arc::new(Field::new("source", array.data_type().clone(), true));
        let ty = FunctionValueType::new(array.data_type().clone(), true);
        let schema = Arc::new(Schema::new([Arc::clone(&field)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        let mut input = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut input, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let control = Control(Mutex::new(Vec::new()));
        let stream = preflight_flat_constant_stream(
            crate::ipc_flat_stream_v2::standard_test_record_frame(&input),
            &field,
            bounds,
            &verifier,
            &control,
        )
        .unwrap();
        let pool = stream
            .preflight_pool_resources(&ty, policy, &control)
            .unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let requests = preflight(&stream, &pool, &mut work).unwrap();
        work.finish().unwrap();
        assert!(std::ptr::eq(stream.field(), field.as_ref()));
        assert!(
            requests.structural_request_bytes_upper_bound
                >= arc_layout(Layout::new::<Schema>()).unwrap().size()
                    + ConstantPool::backing_allocation_layout().size()
        );
        assert!(requests.allocation_requests_upper_bound >= 11);
        assert!(control.0.lock().unwrap().iter().all(|&units| units <= 256));
        by_family.push(requests);
    }
    assert_eq!(
        by_family[0].retained_reader_request_bytes_upper_bound,
        arc_layout(Layout::new::<NullArray>()).unwrap().size(),
        "compact Null keeps only its canonical Array header, not the input Bytes owner",
    );
    for requests in &by_family {
        assert!(
            requests.retained_reader_request_bytes_upper_bound
                + requests.retained_pool_data_request_bytes_upper_bound
                <= requests.structural_request_bytes_upper_bound
                    - requests.constant_owner_request_bytes_upper_bound
        );
    }
    assert!(
        by_family[1].structural_request_bytes_upper_bound
            > by_family[0].structural_request_bytes_upper_bound
    );
    assert!(
        by_family[4].allocation_requests_upper_bound > by_family[3].allocation_requests_upper_bound
    );
}
