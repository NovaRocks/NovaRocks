/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0218."
)]

use super::shift_support::{pooled_runtime_for_names, program_for_arguments};
use arrow::{
    array::{ArrayRef, Int8Array, Int16Array, Int32Array, Int64Array},
    buffer::Buffer,
    datatypes::DataType,
    record_batch::RecordBatch,
};
use novarocks_execution::runtime::{
    execution_runtime::ExecutionRuntime, node_memory::PoolNotificationPump,
    query_memory::QueryMemoryBinding,
};
use novarocks_functions::FunctionValueType;
use novarocks_local_program::{LocalProgram, ProgramNodeKind};
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    lane::{RecordRef, global_store},
};
use novarocks_types::{
    QueryId,
    identity::{AttemptId, QueryExecutionId},
};
use std::sync::Arc;

pub(super) const NAMES: [&str; 3] = [
    "bitwise_left_shift",
    "bitwise_right_shift_arithmetic",
    "bitwise_right_shift",
];

pub(super) fn binding() -> (Arc<LocalMemoryManager>, QueryMemoryBinding) {
    const BYTES: u64 = 64 << 20;
    let memory = Arc::new(LocalMemoryManager::for_worker(BYTES, BYTES / 4, BYTES / 2).unwrap());
    let query_id = QueryId::new(37, 303);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let query = memory
        .open_query(
            ExternalRef::new(query_id.high() as u64, query_id.low() as u64),
            None,
        )
        .unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding = QueryMemoryBinding::for_worker_scope(execution, &memory, scope).unwrap();
    (memory, binding)
}

pub(super) fn runtime(
    memory: Arc<LocalMemoryManager>,
) -> (Arc<ExecutionRuntime>, PoolNotificationPump) {
    pooled_runtime_for_names(memory, &NAMES)
}

pub(super) fn program_typed(
    name: &str,
    source_type: &DataType,
    binding: &QueryMemoryBinding,
) -> Arc<LocalProgram> {
    program_for_arguments(
        name,
        &[
            FunctionValueType::new(source_type.clone(), true),
            FunctionValueType::new(DataType::Int32, true),
        ],
        &NAMES,
        binding,
    )
}

pub(super) fn batch(program: &LocalProgram, nullable: bool, rows: usize) -> RecordBatch {
    let ProgramNodeKind::Project { input, .. } =
        program.graph().nodes()[program.graph().root().index()].kind()
    else {
        panic!("original computing Project")
    };
    let source_values = (0..rows)
        .map(|row| {
            if nullable && row % 3 == 0 {
                None
            } else {
                Some(-7)
            }
        })
        .collect::<Vec<_>>();
    let values: ArrayRef = match program.graph().nodes()[input.index()]
        .output_layout()
        .schema()
        .field(0)
        .data_type()
    {
        DataType::Int8 => Arc::new(Int8Array::from(
            source_values
                .into_iter()
                .map(|v| v.map(|v| i8::try_from(v).unwrap()))
                .collect::<Vec<_>>(),
        )),
        DataType::Int16 => Arc::new(Int16Array::from(
            source_values
                .into_iter()
                .map(|v| v.map(|v| i16::try_from(v).unwrap()))
                .collect::<Vec<_>>(),
        )),
        DataType::Int32 => Arc::new(Int32Array::from(
            source_values
                .into_iter()
                .map(|v| v.map(|v| i32::try_from(v).unwrap()))
                .collect::<Vec<_>>(),
        )),
        DataType::Int64 => Arc::new(Int64Array::from(source_values)),
        _ => panic!("exact shift fixture physical source"),
    };
    super::shift_support::batch_for_arguments(
        program,
        vec![
            values,
            Arc::new(Int32Array::from(vec![1; rows])) as ArrayRef,
        ],
    )
}

// This unsafe reader is restricted to the original standard producer in this
// target. Capacity alone would not prove GLOBAL or exclude custom backing.
pub(super) unsafe fn original_shift_tag(buffer: &Buffer) -> RecordRef {
    // SAFETY: the caller supplies the same standard producer/GLOBAL premises.
    unsafe { original_primitive_tag(buffer) }
}

// Same restricted tail contract, also used for the original bitwise producer.
pub(super) unsafe fn original_primitive_tag(buffer: &Buffer) -> RecordRef {
    assert!(buffer.capacity() >= 512);
    // SAFETY: caller supplies live original primitive shift output or original
    // Vec input from this GLOBAL-only target. The standard producer requests
    // capacity bytes; GLOBAL initializes its 8-byte tail at the SAME base.
    unsafe { RecordRef::read_allocation_owner(buffer.data_ptr().as_ptr().add(buffer.capacity())) }
}

pub(super) fn assert_origin(reference: RecordRef, binding: &QueryMemoryBinding) {
    assert_eq!(reference, binding.memory_scope().unwrap().record_ref());
    let snapshot = global_store().snapshot_ref(reference).unwrap();
    assert!(snapshot.outstanding > 0 && snapshot.tagged_bytes > 0);
}

pub(super) fn attributed<T>(binding: &QueryMemoryBinding, run: impl FnOnce() -> T) -> T {
    let result = binding.run_attributed(run).unwrap();
    binding.check_publication().unwrap();
    result
}

pub(super) fn last_free(
    binding: QueryMemoryBinding,
    aliases: Vec<Buffer>,
    references: Vec<RecordRef>,
) {
    assert_eq!(aliases.len(), references.len());
    for &reference in &references {
        assert_origin(reference, &binding);
    }
    let query = binding.memory_scope().unwrap().query().clone();
    let pool = query.pool();
    let retained = query.accounted_bytes();
    assert!(retained > 0);
    assert_eq!(pool.residual_bytes(), 0);
    drop(binding);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), retained);

    for (alias, reference) in aliases.into_iter().zip(references) {
        let before_free = global_store().snapshot_ref(reference).unwrap();
        let before_bytes = pool.residual_bytes();
        let expected_bytes = i64::try_from(alias.capacity()).unwrap() + 8;
        std::thread::spawn(move || drop(alias)).join().unwrap();
        if let Some(after_free) = global_store().snapshot_ref(reference) {
            assert_eq!(after_free.outstanding, before_free.outstanding - 1);
            assert_eq!(
                after_free.tagged_bytes,
                before_free.tagged_bytes - expected_bytes
            );
        } else {
            assert_eq!(before_free.outstanding, 1);
        }
        assert_eq!(before_bytes - pool.residual_bytes(), expected_bytes);
    }
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
}
