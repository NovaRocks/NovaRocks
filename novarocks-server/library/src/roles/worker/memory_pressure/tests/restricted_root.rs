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

//! Component-only input readings and submission receipts drive the real
//! Controller. All work after accept uses the original Root and its pool.
use super::*;
use arrow::{
    array::StringArray,
    datatypes::{DataType, Field},
};
use novarocks_execution::{
    exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema},
    runtime::{
        node_memory::NodeMemory,
        query_memory::QueryMemoryBinding,
        task::io::{RootInputGate, RootResultWriteSpec, RootResultWriter, RootWriterStep},
    },
};
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
    root_lifetime::RootRetentionClose,
};
use novarocks_local_program::SlotId;
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer, MemoryTrackingContext};
use novarocks_result_types::{
    ClientPresentationFamily, ClientRenderSchema, FrozenRootOutput, RenderColumn, RenderField,
    RenderPresentation, RenderType, RootOutputContract, RootProfileId, RootProfileV1,
    TrinoJsonFacts,
};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use novarocks_worker_execution::root_result_channel::RootResultChannel;
use novarocks_worker_execution::root_result_writer::RootSegmentWriter;

const MIB: u64 = 1 << 20;

fn original(manager: &LocalMemoryManager, low: u64) -> MemoryTrackingContext {
    manager
        .open_query(ExternalRef::new(1, low), None)
        .unwrap()
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

fn accept(
    manager: &LocalMemoryManager,
    scope: &MemoryTrackingContext,
) -> (RootSegmentWriter, Arc<RootResultChannel>) {
    let execution = QueryExecutionId::new(QueryId::new(1, 3), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7()).unwrap(),
    );
    let column = RenderColumn {
        source_ordinal: 0,
        source_slot: Some(1),
        name: "payload".into(),
        field: RenderField {
            render_type: RenderType::String,
            presentation: RenderPresentation::TrinoValue,
            nullable: true,
        },
    };
    let family = ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
        parametric_datetime: true,
        parametric_interval: false,
        variant: true,
        variant_binary: true,
        number: false,
    });
    let output =
        FrozenRootOutput::ClientRows(ClientRenderSchema::try_new(family, vec![column], 1).unwrap());
    let binding =
        QueryMemoryBinding::for_worker_context(execution, manager, scope.clone()).unwrap();
    let spec = RootResultWriteSpec {
        task,
        contract: Arc::new(RootOutputContract::new(RootProfileId::V1, output)),
    };
    let channel = RootResultChannel::try_open_with_memory(spec, 1, Some(&binding)).unwrap();
    channel.mark_node_execution_owned().unwrap();
    let mut writer = RootSegmentWriter::new(channel.clone(), Arc::new(NodeMemory::for_component()));
    writer.start();
    assert_eq!(writer.gate().unwrap(), RootInputGate::Open);
    scope
        .run(|| {
            let value = FunctionValueType::new(DataType::Utf8, true);
            let slot = ChunkSlotSchema::try_new_typed(
                SlotId::new(1),
                Arc::new(Field::new("payload", DataType::Utf8, true)),
                value.typed_binding().clone(),
                None,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap();
            let schema =
                ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap();
            let payload = "\u{1}".repeat(MIB as usize);
            let column = Arc::new(StringArray::from(vec![payload.as_str()]));
            writer
                .accept(Chunk::try_new_with_columns(Arc::new(schema), vec![column]).unwrap())
                .unwrap();
        })
        .unwrap();
    assert_eq!(channel.queue_snapshot().1, 0);
    (writer, channel)
}

fn positive(manager: &LocalMemoryManager, low: u64) -> u64 {
    let (_, q, f) = manager
        .query_growth_balances()
        .unwrap()
        .into_iter()
        .find(|(id, ..)| id.low() == low)
        .unwrap();
    u64::try_from(q).unwrap().checked_sub(f).unwrap()
}

fn advance(
    scope: &MemoryTrackingContext,
    writer: &mut RootSegmentWriter,
    channel: &RootResultChannel,
) {
    assert!(scope.is_task_restricted());
    // This input was already accepted. Never call gate again or restore E.
    while channel.queue_snapshot().1 == 0 {
        assert_eq!(
            scope.run(|| writer.advance()).unwrap().unwrap(),
            RootWriterStep::Progress
        );
    }
    let (snapshot, bytes) = channel.queue_snapshot();
    assert_eq!(snapshot.produced_through, 1);
    assert!(bytes >= RootProfileV1::SEGMENT_BYTES);
}

#[test]
fn accepted_root_allocates_under_pressure_and_only_affects_later_samples() {
    for before_sample in [true, false] {
        let p = 64 * MIB;
        let layout = WorkerMemoryLayout::new(p, Some(8 * MIB), Some(32 * MIB)).unwrap();
        let memory = LocalMemoryManager::from_worker_layout(layout).unwrap();
        let mut controller = Controller {
            layout,
            pool: memory.pool_handle().unwrap(),
            cache: None,
            history: History {
                previous_target: layout.pool_capacity_bytes(),
                last_submission: None,
            },
        };
        let stop = signals();
        let first = original(&memory, 1);
        let second = original(&memory, 2);
        let third = original(&memory, 3);
        let held = first
            .run(|| Arc::new(vec![1u8; 12 * MIB as usize]))
            .unwrap();
        let alias = held.clone();
        let other = second.run(|| vec![2u8; 6 * MIB as usize]).unwrap();
        let (mut writer, channel) = accept(&memory, &third);
        let baseline = positive(&memory, 3);
        assert!(positive(&memory, 1) > positive(&memory, 2) && positive(&memory, 2) > baseline);
        let start = Instant::now();
        let mut tick = |now: Instant| {
            let (decision, _, report) = controller
                .tick(
                    &stop,
                    || now,
                    || reading(2 * p, p),
                    || Ok(()),
                    |_, _| ProcessMemoryProtection {
                        candidates: Vec::new(),
                        selected: None,
                        outcome: ProcessMemoryOutcome::Submitted,
                        submission: Some(ProcessMemorySubmission {
                            at: now,
                            transferred: true,
                            discarded: false,
                            error: false,
                        }),
                    },
                )
                .unwrap();
            assert_eq!(decision.effective_capacity_bytes, 0);
            assert_eq!(report.unwrap().submission.unwrap().at, now);
            let PurgeOutcome::Succeeded(sample) = decision.purge else {
                panic!("no post-purge sample")
            };
            sample.accounted_bytes.unwrap()
        };
        let q1 = tick(start);
        drop(held);
        if before_sample {
            advance(&third, &mut writer, &channel);
        }
        let q2 = tick(start + Duration::from_millis(500));
        assert_eq!(q2 > q1, before_sample);
        if !before_sample {
            assert_eq!(positive(&memory, 3), baseline);
            advance(&third, &mut writer, &channel);
        }
        assert!(positive(&memory, 3) > baseline);
        assert!(positive(&memory, 1) >= alias.len() as u64);
        assert!(positive(&memory, 2) >= other.len() as u64);
        writer.stop();
        channel.close(RootRetentionClose::NodeExecutionAborted);
        drop((writer, channel, alias, other));
        assert!(positive(&memory, 3) < baseline);
        drop((first, second, third));
        assert!(memory.query_growth_balances().unwrap().is_empty());
    }
}
