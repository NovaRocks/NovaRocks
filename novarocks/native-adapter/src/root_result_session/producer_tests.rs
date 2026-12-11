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

//! Functional coverage of the real bounded root session and CPU pool. This
//! module does not establish RPC host installation or distributed support.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::terminal_observation_tests::{
    OriginalRootNode, in_original_preparation, open_root_in_preparation_with_memory,
};
use super::{RootProducerPool, RpcRootResultSession};
use arrow::array::{
    Array, ArrayRef, BinaryArray, Decimal256Array, DictionaryArray, Int32Array, Int64Array,
    RecordBatch, StringArray, StringViewArray,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow_buffer::i256;
use novarocks_execution::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution::runtime::task::io::{
    ResultAbort, ResultWriteAdmission, RootInputAdmission, RootInputAuthority, RootInputPermit,
    RootInputReservationAdmission, RootProducerState, RootResultInput, RootResultSession,
    RootResultWriteSpec, RootWorkExitProgress,
};
use novarocks_execution::runtime::task_control::TaskExecutionControl;
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::result_support::ResultSupportGeometry;
use novarocks_execution_types::root_lifetime::RootRetentionClose;
use novarocks_execution_types::root_result::{RootReadOutcome, RootResultRead};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_local_program::SlotId;
use novarocks_local_program::arrow_metadata_owner::{
    ArrowMetadataOwner, FieldMetadataOrigins, MetadataOwnedField, MetadataOwnerLimits,
};
use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, binding::flush_current};
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LaneShards, LocalMemoryManager, MemoryConsumer,
};
use novarocks_result_types::{
    ClientRenderSchema, FrozenRootOutput, RenderColumn, RenderField, RenderPresentation,
    RenderType, RootOutputContract, RootProfileId, ScalarField, ScalarRecord, ScalarSchema,
    ScalarValue, ScalarValueType,
};
use novarocks_worker::WorkerResultRetainedLimits;
use novarocks_worker::result_buffer::ResultRetainedBudget;
use novarocks_worker::root_result_channel::{RootResultChannel, RootResultDelivery};

const DEADLINE: Duration = Duration::from_secs(5);

fn task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn client(columns: usize) -> FrozenRootOutput {
    let columns = (0..columns)
        .map(|ordinal| RenderColumn {
            // Repeated output occurrences deliberately share one source slot.
            source_ordinal: 0,
            source_slot: Some(7),
            name: format!("value_{ordinal}"),
            field: RenderField {
                render_type: RenderType::String,
                presentation: RenderPresentation::TrinoValue,
                nullable: true,
            },
        })
        .collect();
    FrozenRootOutput::ClientRows(
        ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
            columns,
            1,
        )
        .unwrap(),
    )
}

struct Fixture {
    pool: Arc<RootProducerPool>,
    budget: Arc<ResultRetainedBudget>,
    channel: Arc<RootResultChannel>,
    session: Arc<RpcRootResultSession>,
    health: Arc<novarocks_execution::runtime::execution_health::ExecutionHealth>,
    control: Arc<TaskExecutionControl>,
    // Fields above exit before releasing this same original physical callback.
    _original_node: Arc<OriginalRootNode>,
}

impl Fixture {
    fn new(output: FrozenRootOutput) -> Self {
        Self::with_observation(output, crate::root_producer_pool::test_job_observation())
    }

    fn with_observation(output: FrozenRootOutput, observation: &LaneShards) -> Self {
        Self::with_memory(output, observation, None)
    }

    fn with_memory(
        output: FrozenRootOutput,
        observation: &LaneShards,
        binding: Option<&QueryMemoryBinding>,
    ) -> Self {
        let limits = WorkerResultRetainedLimits::try_new(256 << 20, 512 << 20).unwrap();
        let budget = ResultRetainedBudget::new(limits.per_process());
        let health =
            Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::new());
        let pool = RootProducerPool::try_new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(8).unwrap(),
            1 << 20,
            Arc::clone(&budget),
            Arc::clone(&health),
        )
        .unwrap();
        let (session, control, original_node) = open_original(
            output,
            &pool,
            &budget,
            limits,
            &health,
            observation,
            binding,
        );
        let channel = session.channel().clone();
        Self {
            pool,
            budget,
            channel,
            session,
            health,
            control,
            _original_node: original_node,
        }
    }
}

fn open_original(
    output: FrozenRootOutput,
    pool: &Arc<RootProducerPool>,
    budget: &Arc<ResultRetainedBudget>,
    limits: WorkerResultRetainedLimits,
    health: &Arc<novarocks_execution::runtime::execution_health::ExecutionHealth>,
    observation: &LaneShards,
    binding: Option<&QueryMemoryBinding>,
) -> (
    Arc<RpcRootResultSession>,
    Arc<TaskExecutionControl>,
    Arc<OriginalRootNode>,
) {
    let task = task();
    let pool = pool.clone();
    let budget = budget.clone();
    let body_health = health.clone();
    let observation = observation.clone();
    let binding = binding.cloned();
    let ((session, control), original_node) =
        in_original_preparation(task, health.clone(), move |preparation| {
            let session = open_root_in_preparation_with_memory(
                preparation,
                &pool,
                RootResultWriteSpec {
                    task,
                    contract: Arc::new(RootOutputContract::new(RootProfileId::V1, output)),
                },
                budget,
                limits,
                body_health,
                &observation,
                binding.as_ref(),
            )
            .unwrap();
            // This producer component explicitly takes the original channel's
            // retention responsibility. The Task stays in held preparation;
            // this channel-local handoff does not publish Installed.
            session.channel().mark_participation_owned().unwrap();
            (session, preparation.runtime_control())
        });
    original_node.retain_root_for_teardown(Arc::clone(session.channel()));
    (session, control, original_node)
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Unknown cases end in the isolated process owner before reaching
        // this ordinary cleanup. A healthy case joins the actual pool first.
        self.session
            .abort(ResultAbort::Cancelled("component fixture closed".into()));
        self.channel
            .close(RootRetentionClose::ParticipationReleased);
        self.pool
            .shutdown()
            .expect("original component pool joined");
        self._original_node.release_body();
    }
}

async fn shutdown_result(pool: &Arc<RootProducerPool>) -> Result<(), String> {
    let pool = Arc::clone(pool);
    let (sent, received) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = sent.send(pool.shutdown());
    });
    tokio::time::timeout(DEADLINE, received)
        .await
        .expect("root pool shutdown exceeded deadline")
        .expect("shutdown owner exited without its result")
}

async fn shutdown(pool: &Arc<RootProducerPool>) {
    shutdown_result(pool)
        .await
        .expect("root pool shutdown failed");
}

async fn await_whole_exit(session: &RpcRootResultSession) {
    tokio::time::timeout(DEADLINE, async {
        loop {
            match session.producer_exit_progress() {
                RootWorkExitProgress::Pending => tokio::time::sleep(Duration::from_millis(1)).await,
                RootWorkExitProgress::Exited => return,
                RootWorkExitProgress::Unresolved => {
                    panic!("normal Root job exit became unresolved")
                }
            }
        }
    })
    .await
    .expect("root whole-job exit exceeded deadline");
}

async fn shutdown_with_issuer_notification_unknown(fixture: &Fixture) {
    use novarocks_execution::runtime::execution_health::ExecutionExitOrigin;
    use novarocks_execution_types::failure::{FailureClass, FailureReason, domain};
    shutdown_result(&fixture.pool)
        .await
        .expect("the actual pool CPU work joins independently of its issuer notification owner");
    assert!(fixture.pool.poll_failure().is_none());
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Unresolved,
        "the original issuer proof still participates after actual pool exit"
    );
    let original = fixture
        .health
        .failure()
        .expect("actual issuer notification fault");
    assert_eq!(
        original.origin(),
        ExecutionExitOrigin::Task {
            identity: fixture.channel.spec().task,
            phase: novarocks_execution_types::TaskFailurePhase::Execution
        }
    );
    assert_eq!(original.fact().class(), FailureClass::Unexpected);
    assert_eq!(
        original.fact().reason(),
        FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(611).unwrap())
    );
    fixture.session.abort(ResultAbort::Cancelled(
        "late issuer failure observation".into(),
    ));
    assert_eq!(fixture.health.failure(), Some(original));
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Unresolved
    );
    assert!(fixture.session.try_acquire_input().is_err());
}

async fn shutdown_with_channel_metadata_unknown(fixture: &Fixture, metadata_before_fault: usize) {
    use novarocks_execution::runtime::execution_health::ExecutionExitOrigin;
    use novarocks_execution_types::failure::{FailureClass, FailureReason, domain};
    shutdown_result(&fixture.pool)
        .await
        .expect("the actual pool exits after channel-local notification catch");
    assert!(fixture.pool.poll_failure().is_none());
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Exited,
        "both original pool and issuer proofs have actually exited"
    );
    let original = fixture
        .health
        .failure()
        .expect("actual channel metadata fault");
    assert_eq!(
        original.origin(),
        ExecutionExitOrigin::Task {
            identity: fixture.channel.spec().task,
            phase: novarocks_execution_types::TaskFailurePhase::Execution
        }
    );
    assert_eq!(original.fact().class(), FailureClass::Unexpected);
    assert_eq!(
        original.fact().reason(),
        FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(163).unwrap())
    );
    let snapshot = fixture.channel.try_ownership_snapshot().unwrap().unwrap();
    assert!(snapshot.metadata_holders > 0);
    assert!(snapshot.metadata_holders > metadata_before_fault);
    assert!(!fixture.channel.physical_idle());
    fixture.session.abort(ResultAbort::Cancelled(
        "late channel failure observation".into(),
    ));
    assert_eq!(fixture.health.failure(), Some(original));
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Exited
    );
    assert!(!fixture.channel.physical_idle());
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(DEADLINE, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("root condition exceeded deadline");
}

async fn input(session: &RpcRootResultSession) -> RootInputPermit {
    tokio::time::timeout(DEADLINE, async {
        loop {
            match session.try_acquire_input().unwrap() {
                RootInputAdmission::Granted(permit) => return permit,
                RootInputAdmission::Blocked => tokio::time::sleep(Duration::from_millis(1)).await,
            }
        }
    })
    .await
    .expect("input admission exceeded deadline")
}

async fn read(
    channel: &Arc<RootResultChannel>,
    wanted: Option<u64>,
    consumed: u64,
) -> RootResultDelivery {
    let spec = channel.spec();
    let request = RootResultRead::try_new(
        spec.task,
        spec.contract.profile(),
        spec.contract.kind(),
        wanted.map(|sequence| NonZeroU64::new(sequence).unwrap()),
        consumed,
        Duration::from_millis(1),
    )
    .unwrap();
    tokio::time::timeout(DEADLINE, channel.read(&request))
        .await
        .expect("root read exceeded deadline")
        .expect("root read failed")
}

fn owned_field(name: &str, data_type: DataType, nullable: bool) -> MetadataOwnedField {
    ArrowMetadataOwner::try_new(
        Vec::new(),
        MetadataOwnerLimits {
            entries: 0,
            construction_bytes: 0,
        },
    )
    .unwrap()
    .into_field(name.into(), data_type, nullable)
}

fn owned_chunk(array: ArrayRef) -> Chunk {
    owned_nested_chunk(array, Vec::new())
}

/// Nested child fields must come from known metadata owners too.
fn source_owned_nested_chunk(array: ArrayRef, children: Vec<MetadataOwnedField>) -> Chunk {
    let field = owned_field("value", array.data_type().clone(), true);
    let mut owners = vec![field.clone()];
    owners.extend(children);
    let nodes = owners.len();
    let origins = FieldMetadataOrigins::try_new(owners, nodes).unwrap();
    let slot = ChunkSlotSchema::try_new_with_metadata_origins(
        SlotId::new(7),
        field.field().clone(),
        origins,
        None,
        None,
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new(vec![slot]).unwrap());
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), vec![array]).unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}

fn owned_nested_chunk(array: ArrayRef, children: Vec<MetadataOwnedField>) -> Chunk {
    let source = source_owned_nested_chunk(array, children);
    let slot = &source.chunk_schema().slots()[0];
    // Keep the original source owner above and publish its complete binding
    // explicitly for the typed root consumer. The source facts are not a type.
    let slot = ChunkSlotSchema::try_new_typed(
        slot.slot_id(),
        Arc::clone(slot.field_ref()),
        slot.typed_binding().clone(),
        None,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let schema = Arc::new(
        ChunkSchema::try_new_typed(
            vec![slot],
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    );
    let batch = RecordBatch::try_new(
        schema.arrow_schema_ref(),
        source.record_batch().columns().to_vec(),
    )
    .unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}

fn strings(values: Vec<Option<&str>>) -> Chunk {
    owned_chunk(Arc::new(StringArray::from(values)))
}

fn body(delivery: &RootResultDelivery) -> &[u8] {
    let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
        panic!("expected retained Data");
    };
    data.body().as_ref()
}

fn assert_end(delivery: &RootResultDelivery, sequence: u64, rows: u64) {
    let RootReadOutcome::End(end) = &delivery.reply().outcome else {
        panic!("expected retained End");
    };
    assert_eq!(end.sequence.get(), sequence);
    assert_eq!(end.output_rows, rows);
}

#[tokio::test]
async fn client_dictionary_repeated_occurrences_and_null_have_independent_exact_bytes() {
    let fixture = Fixture::new(client(2));
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(1), None, Some(0)]),
        Arc::new(StringArray::from(vec!["x", "é"])),
    )
    .unwrap();
    assert!(matches!(dictionary.data_type(), DataType::Dictionary(_, _)));
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(Arc::new(dictionary)),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    await_whole_exit(&fixture.session).await;
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    assert_eq!(fixture.channel.snapshot().offered_through, 0);
    let first = read(&fixture.channel, Some(1), 0).await;
    // Each row begins with its u32LE UTF-8 JSON payload length.
    // Expected bytes use no production encoder.
    let expected = [
        &[11, 0, 0, 0][..],
        "[\"é\",\"é\"]".as_bytes(),
        &[11, 0, 0, 0],
        b"[null,null]",
        &[9, 0, 0, 0],
        b"[\"x\",\"x\"]",
    ]
    .concat();
    assert_eq!(body(&first), expected);
    drop(first);
    let replay = read(&fixture.channel, Some(1), 0).await;
    assert_eq!(body(&replay), expected);
    drop(replay);
    assert_end(&read(&fixture.channel, Some(2), 0).await, 2, 3);
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn client_view_keeps_original_alias_and_terminal_ack_lifetimes() {
    let fixture = Fixture::new(client(1));
    let external: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("a\"\n中文 beyond inline"),
        None,
    ]));
    let origin = Arc::downgrade(&external);
    let mut submitted = Some(
        novarocks_execution::runtime::task::io::RootResultInput::new(
            owned_chunk(Arc::clone(&external)),
            input(&fixture.session).await,
        ),
    );
    fixture.session.submit_input(&mut submitted).unwrap();
    assert!(submitted.is_none());
    fixture.session.finish_input().unwrap();
    await_whole_exit(&fixture.session).await;
    assert!(origin.upgrade().is_some());
    drop(external);
    assert!(origin.upgrade().is_none());

    let data = read(&fixture.channel, Some(1), 0).await;
    let RootReadOutcome::Data(payload) = &data.reply().outcome else {
        panic!("expected retained Data");
    };
    let alias = payload.body().clone();
    let expected = [r#"["a\"\n中文 beyond inline"]"#, "[null]"]
        .iter()
        .flat_map(|row| {
            (row.len() as u32)
                .to_le_bytes()
                .into_iter()
                .chain(row.bytes())
        })
        .collect::<Vec<_>>();
    assert_eq!(alias.as_ref(), expected);
    drop(data);
    assert_end(&read(&fixture.channel, Some(2), 1).await, 2, 2);
    assert_eq!(fixture.channel.snapshot().consumed_through, 1);
    let ack = read(&fixture.channel, None, 2).await;
    assert!(matches!(ack.reply().outcome, RootReadOutcome::AckOnly));
    assert_eq!(fixture.channel.snapshot().consumed_through, 2);
    assert_eq!(alias.as_ref(), expected);
    drop(ack);
    drop(alias);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn count_only_accepts_decimal256_without_client_cell_rendering() {
    let fixture = Fixture::new(FrozenRootOutput::CountOnly);
    // Decimal256 is deliberately unavailable for ClientRows presentation;
    // CountOnly must inspect its standard backing and count rows directly.
    let array = Decimal256Array::from(vec![
        Some(i256::from_i128(7)),
        None,
        Some(i256::from_i128(-9)),
    ])
    .with_precision_and_scale(76, 0)
    .unwrap();
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(Arc::new(array)),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    await_whole_exit(&fixture.session).await;
    assert_eq!(fixture.channel.snapshot().data_positions, 0);
    assert_eq!(fixture.channel.snapshot().produced_through, 1);
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    assert_end(&read(&fixture.channel, Some(1), 0).await, 1, 3);
    assert_end(&read(&fixture.channel, Some(1), 0).await, 1, 3);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn count_only_accepts_a_view_without_rendering_cells() {
    let fixture = Fixture::new(FrozenRootOutput::CountOnly);
    let array: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("one non-inline value"),
        None,
    ]));
    let mut submitted = Some(
        novarocks_execution::runtime::task::io::RootResultInput::new(
            owned_chunk(array),
            input(&fixture.session).await,
        ),
    );
    fixture.session.submit_input(&mut submitted).unwrap();
    assert!(submitted.is_none());
    fixture.session.finish_input().unwrap();
    await_whole_exit(&fixture.session).await;
    assert_eq!(fixture.channel.snapshot().data_positions, 0);
    assert_end(&read(&fixture.channel, Some(1), 0).await, 1, 2);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn one_original_input_position_and_same_task_foreign_issuer_are_distinct() {
    // Two CountOnly grants fit the same 256 MiB root budget. ClientRows would
    // require two 192 MiB grants and correctly block at the budget first.
    let fixture = Fixture::new(FrozenRootOutput::CountOnly);
    let permit = input(&fixture.session).await;
    let generation = permit.generation();
    assert!(matches!(
        fixture.session.try_acquire_input().unwrap(),
        RootInputAdmission::Blocked
    ));
    let foreign = RootInputAuthority::new(fixture.session.spec(), Arc::clone(&fixture.health));
    let RootInputReservationAdmission::Granted(mut reservation) = foreign.try_reserve().unwrap()
    else {
        panic!("foreign issuer reservation")
    };
    let ResultWriteAdmission::Granted(credit) = fixture
        .channel
        .try_reserve(foreign.required_bytes())
        .unwrap()
    else {
        panic!("foreign issuer uses the same existing retained budget");
    };
    let mut credit = Some(credit);
    let RootInputAdmission::Granted(foreign_permit) = reservation.try_bind(&mut credit).unwrap()
    else {
        panic!("foreign issuer has a free position");
    };
    let error = {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                strings(vec![Some("foreign")]),
                foreign_permit,
            ),
        );
        let original_array =
            Arc::as_ptr(submitted.as_ref().unwrap().chunk().record_batch().column(0));
        let generation = submitted.as_ref().unwrap().permit().generation();
        let error = fixture.session.submit_input(&mut submitted).unwrap_err();
        let returned = submitted
            .as_ref()
            .expect("preaccept refusal returns the original caller slot");
        assert!(std::ptr::eq(
            original_array,
            Arc::as_ptr(returned.chunk().record_batch().column(0))
        ));
        assert_eq!(returned.permit().generation(), generation);
        let (chunk, permit) = submitted.take().unwrap().into_cleanup_parts();
        drop(chunk);
        drop(permit);
        error
    };
    assert!(error.to_string().contains("different issuer or generation"));
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(
        error.failure_fact().reason().domain(),
        novarocks_execution_types::failure::domain::RPC.get()
    );
    assert_eq!(error.failure_fact().reason().code(), 513);
    assert!(foreign.is_available());
    assert!(matches!(
        fixture.session.try_acquire_input().unwrap(),
        RootInputAdmission::Blocked
    ));
    drop(permit);
    let next = input(&fixture.session).await;
    assert!(next.generation() > generation);
    drop(next);
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn tiny_complete_batches_flush_before_finish_and_before_next_input() {
    let fixture = Fixture::new(client(1));
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                strings(vec![Some("a")]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fixture.channel.snapshot().produced_through == 1).await;
    assert_eq!(
        fixture.session.producer_state(),
        RootProducerState::Accepting
    );
    let first = read(&fixture.channel, Some(1), 0).await;
    assert_eq!(body(&first), [5, 0, 0, 0, b'[', b'"', b'a', b'"', b']']);
    drop(first);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                strings(vec![Some("b")]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fixture.channel.snapshot().produced_through == 2).await;
    assert_eq!(fixture.channel.snapshot().data_positions, 2);
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    await_whole_exit(&fixture.session).await;
    let second = read(&fixture.channel, Some(2), 0).await;
    assert_eq!(body(&second), [5, 0, 0, 0, b'[', b'"', b'b', b'"', b']']);
    drop(second);
    assert_end(&read(&fixture.channel, Some(3), 0).await, 3, 2);
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn client_single_row_has_an_exact_one_byte_continuation_before_end() {
    use novarocks_result_types::{ClientRowProfile, ClientRowStreamCursor, RootProfileV1};
    let fixture = Fixture::new(client(1));
    let value = "x".repeat(RootProfileV1::SEGMENT_BYTES - 7);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                strings(vec![Some(&value)]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    await_whole_exit(&fixture.session).await;
    let profile = ClientRowProfile::try_new(
        RootProfileV1::SEGMENT_BYTES,
        RootProfileV1::ROW_PAYLOAD_BYTES,
    )
    .unwrap();
    let first = read(&fixture.channel, Some(1), 0).await;
    assert_eq!(body(&first).len(), RootProfileV1::SEGMENT_BYTES);
    // SEGMENT_BYTES - 7 input bytes plus [" and "] gives a payload of
    // SEGMENT_BYTES - 3; its u32 prefix leaves exactly the final ] to continue.
    assert_eq!(&body(&first)[..6], &[0xfd, 0xff, 0x0f, 0x00, b'[', b'"']);
    assert!(
        body(&first)[6..body(&first).len() - 1]
            .iter()
            .all(|byte| *byte == b'x')
    );
    assert_eq!(body(&first).last(), Some(&b'"'));
    let cursor = ClientRowStreamCursor::new()
        .validate_body(profile, body(&first))
        .unwrap()
        .after();
    assert_eq!(cursor.remaining(), 1);
    assert_eq!(cursor.completed_rows(), 0);
    drop(first);
    let second = read(&fixture.channel, Some(2), 0).await;
    assert_eq!(body(&second), b"]");
    let validated = cursor.validate_body(profile, body(&second)).unwrap();
    let spans = validated.payload_spans().collect::<Vec<_>>();
    assert_eq!(spans.len(), 1);
    assert!(spans[0].starts_row.is_none());
    assert!(spans[0].completes_row);
    assert_eq!(validated.after().remaining(), 0);
    assert_eq!(validated.after().completed_rows(), 1);
    validated.after().validate_end().unwrap();
    drop(second);
    assert_end(&read(&fixture.channel, Some(3), 0).await, 3, 1);
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    assert_eq!(fixture.channel.snapshot().data_positions, 2);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn empty_finish_has_end_without_a_prior_input_or_data_item() {
    for output in [client(1), FrozenRootOutput::CountOnly] {
        let fixture = Fixture::new(output);
        fixture.session.finish_input().unwrap();
        wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld)
            .await;
        await_whole_exit(&fixture.session).await;
        assert!(fixture.session.try_acquire_input().is_err());
        assert_eq!(fixture.channel.snapshot().data_positions, 0);
        assert_end(&read(&fixture.channel, Some(1), 0).await, 1, 0);
        shutdown(&fixture.pool).await;
    }
}

#[tokio::test]
async fn root_after_the_last_input_completes_or_reports_the_original_query_refusal() {
    use novarocks_execution_types::failure::ResourceScope;

    let geometry = ResultSupportGeometry::V1;
    let fixed = geometry.root_fixed_schema_cursor_driver_capacity_bytes;
    let scratch = geometry.root_scratch_capacity_bytes;
    let segment = geometry.root_segment_backing_capacity_bytes;
    for cap in [scratch, fixed + scratch + segment] {
        let execution = task().query_execution_id();
        let id = execution.query_id();
        let manager = novarocks_memory::LocalMemoryManager::for_worker(64 << 20, 0, cap).unwrap();
        let scope = manager
            .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
            .unwrap()
            .open_memory_scope(
                &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
                novarocks_memory::MemoryConsumer::Stage(task().stage_id().get()),
            )
            .unwrap();
        let binding =
            QueryMemoryBinding::for_worker_scope(execution, &manager, scope.clone()).unwrap();
        let fixture = Fixture::with_memory(client(1), binding.observation(), Some(&binding));
        let fixed_commitment = u64::try_from(scope.accounted_bytes()).unwrap();
        assert!(fixed_commitment > 0 && fixed_commitment < fixed);
        let (resume_pool, paused_pool) = std::sync::mpsc::channel();
        let paused_pool = std::sync::Mutex::new(Some(paused_pool));
        *fixture.session.shared.before_pool_turn.lock().unwrap() = Some(Arc::new(move || {
            let permit = paused_pool.lock().unwrap().take();
            if let Some(permit) = permit {
                permit.recv().unwrap();
            }
        }));
        let permit = input(&fixture.session).await;
        assert_eq!(scope.accounted_bytes(), fixed_commitment as i64);
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                strings(vec![Some("a")]),
                permit,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(submitted.is_none());
        // The producer owns the input and runs the sealed final turn in its
        // original pool without another input or a driver retry.
        let finished = fixture.session.finish_input();
        resume_pool.send(()).unwrap();
        finished.unwrap();
        await_whole_exit(&fixture.session).await;

        if cap < fixed_commitment + scratch {
            let RootProducerState::Failed(failure) = fixture.session.producer_state() else {
                panic!("last producer turn must report its original work refusal");
            };
            let resources = failure.fact().resource().unwrap();
            assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
            assert_eq!(resources.requested, Some(scratch));
            assert_eq!(fixture.channel.snapshot().produced_through, 0);
            assert!(fixture.channel.snapshot().end_sequence.is_none());
            assert_eq!(scope.accounted_bytes(), fixed_commitment as i64);
        } else {
            assert_eq!(
                fixture.session.producer_state(),
                RootProducerState::ParticipationHeld
            );
            assert_eq!(scope.accounted_bytes(), (fixed_commitment + segment) as i64);
            let data = read(&fixture.channel, Some(1), 0).await;
            assert_eq!(body(&data), b"\x05\0\0\0[\"a\"]");
            let RootReadOutcome::Data(payload) = &data.reply().outcome else {
                panic!("the original reply must retain one segment alias");
            };
            let alias = payload.body().clone();
            drop(data);
            let end = read(&fixture.channel, Some(2), 0).await;
            assert_end(&end, 2, 1);
            drop(end);
            let ack = read(&fixture.channel, None, 1).await;
            assert_eq!(ack.reply().accepted_consumed, 1);
            drop(ack);
            fixture
                .channel
                .close(RootRetentionClose::ParticipationReleased);
            let late = read(&fixture.channel, None, 2).await;
            assert_eq!(late.reply().accepted_consumed, 1);
            drop(late);
            assert_eq!(scope.accounted_bytes(), (fixed_commitment + segment) as i64);
            let before_alias_exit = binding.observation().snapshot().tagged_bytes;
            assert!(before_alias_exit >= i128::from(segment));

            let other_query = manager.open_query(ExternalRef::new(73, 74), None).unwrap();
            let other_scope = other_query
                .open_memory_scope(
                    &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
                    novarocks_memory::MemoryConsumer::Stage(1),
                )
                .unwrap();
            std::thread::spawn(move || {
                other_scope.run(|| drop(alias)).unwrap();
                assert_eq!(other_query.accounted_bytes(), 0);
            })
            .join()
            .unwrap();
            assert_eq!(scope.accounted_bytes(), fixed_commitment as i64);
            assert_eq!(
                binding.observation().snapshot().tagged_bytes,
                before_alias_exit - i128::from(segment)
            );
        }
        shutdown(&fixture.pool).await;
    }
}

#[tokio::test]
async fn ordinary_upstream_output_beyond_the_input_allowance_fails_after_pull() {
    use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
    let fixture = Fixture::new(client(1));
    // The upstream owner materialized this batch under its own scope. Its
    // standard allocation reserves more than one root input allowance even
    // though only one byte is visible; the root never extends its permit.
    let mut bytes = Vec::<u8>::with_capacity(97 << 20);
    bytes.push(b'x');
    let array = StringArray::try_new(
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1])),
        Buffer::from_vec(bytes),
        None,
    )
    .unwrap();
    let error = {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(Arc::new(array)),
                input(&fixture.session).await,
            ),
        );
        let original_array =
            Arc::as_ptr(submitted.as_ref().unwrap().chunk().record_batch().column(0));
        let generation = submitted.as_ref().unwrap().permit().generation();
        let error = fixture.session.submit_input(&mut submitted).unwrap_err();
        let returned = submitted
            .as_ref()
            .expect("preaccept refusal returns the original caller slot");
        assert!(std::ptr::eq(
            original_array,
            Arc::as_ptr(returned.chunk().record_batch().column(0))
        ));
        assert_eq!(returned.permit().generation(), generation);
        let (chunk, permit) = submitted.take().unwrap().into_cleanup_parts();
        drop(chunk);
        drop(permit);
        error
    };
    assert_original_root_storage_cause(
        &error,
        novarocks_execution::exec::chunk::RootArrayStorageError::CapacityExceeded,
    );
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Resource);
    // The refused input exits with its position; nothing was published.
    drop(input(&fixture.session).await);
    assert_eq!(fixture.channel.snapshot().produced_through, 0);
    assert_eq!(fixture.channel.snapshot().data_positions, 0);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn sliced_view_with_oversized_unreferenced_backing_stays_in_the_original_input_slot() {
    use arrow::array::make_view;
    use arrow::buffer::{Buffer, ScalarBuffer};

    let fixture = Fixture::new(client(1));
    let payload = b"one short non-inline value";
    let mut oversized = Vec::<u8>::with_capacity(97 << 20);
    oversized.extend_from_slice(payload);
    let array = StringViewArray::try_new(
        ScalarBuffer::from(vec![make_view(payload, 0, 0), make_view(b"x", 0, 0)]),
        Arc::from(vec![Buffer::from_vec(oversized)]),
        None,
    )
    .unwrap();
    let alias: ArrayRef = Arc::new(array.slice(1, 1));
    drop(array);
    let origin = Arc::downgrade(&alias);
    let mut submitted = Some(
        novarocks_execution::runtime::task::io::RootResultInput::new(
            owned_chunk(Arc::clone(&alias)),
            input(&fixture.session).await,
        ),
    );
    let generation = submitted.as_ref().unwrap().permit().generation();
    let error = fixture.session.submit_input(&mut submitted).unwrap_err();
    assert_original_root_storage_cause(
        &error,
        novarocks_execution::exec::chunk::RootArrayStorageError::CapacityExceeded,
    );
    let returned = submitted.take().expect("refusal leaves the original input");
    assert_eq!(returned.permit().generation(), generation);
    assert!(Arc::ptr_eq(
        returned.chunk().record_batch().column(0),
        &alias
    ));
    assert_eq!(
        fixture.session.producer_state(),
        RootProducerState::Accepting
    );
    assert_eq!(fixture.channel.snapshot().produced_through, 0);
    let (chunk, permit) = returned.into_cleanup_parts();
    drop(chunk);
    drop(permit);
    drop(input(&fixture.session).await);
    assert!(origin.upgrade().is_some());
    drop(alias);
    assert!(origin.upgrade().is_none());
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn unknown_actual_schema_refuses_before_producer_and_drops_chunk_before_credit_wake() {
    let fixture = Fixture::new(client(1));
    let array: ArrayRef = Arc::new(StringArray::from(vec!["unproven"]));
    let weak = Arc::downgrade(&array);
    // This negative protects source provenance. A typed execution constructor
    // validates and canonicalizes an equivalent schema, so it is not unknown.
    let original = source_owned_nested_chunk(array, Vec::new());
    // Same field/schema contents, independently allocated top-level schema.
    // Generic Chunk construction preserves semantics but cannot mint an origin.
    let unknown_schema = Arc::new(original.record_batch().schema().as_ref().clone());
    let unknown_batch = RecordBatch::try_new(
        unknown_schema.clone(),
        original.record_batch().columns().to_vec(),
    )
    .unwrap();
    let unknown =
        Chunk::try_new_with_chunk_schema(unknown_batch, original.chunk_schema_ref()).unwrap();
    assert!(Arc::ptr_eq(
        &unknown.record_batch().schema(),
        &unknown_schema
    ));
    drop(original);
    let permit = input(&fixture.session).await;
    let callbacks = Arc::new(AtomicUsize::new(0));
    let dropped_before_wake = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&callbacks);
    let actual_dropped = Arc::clone(&dropped_before_wake);
    let _subscription = fixture
        .session
        .writable_observable()
        .subscribe(Arc::new(move || {
            actual_dropped.store(weak.upgrade().is_none(), Ordering::SeqCst);
            observed.fetch_add(1, Ordering::SeqCst);
        }));
    let error = {
        let mut submitted =
            Some(novarocks_execution::runtime::task::io::RootResultInput::new(unknown, permit));
        let original_array =
            Arc::as_ptr(submitted.as_ref().unwrap().chunk().record_batch().column(0));
        let generation = submitted.as_ref().unwrap().permit().generation();
        let error = fixture.session.submit_input(&mut submitted).unwrap_err();
        let returned = submitted
            .as_ref()
            .expect("preaccept refusal returns the original caller slot");
        assert!(std::ptr::eq(
            original_array,
            Arc::as_ptr(returned.chunk().record_batch().column(0))
        ));
        assert_eq!(returned.permit().generation(), generation);
        assert_eq!(
            callbacks.load(Ordering::SeqCst),
            0,
            "refusal retains the caller input and credit"
        );
        let (chunk, permit) = submitted.take().unwrap().into_cleanup_parts();
        drop(chunk);
        drop(permit);
        error
    };
    assert_original_root_storage_cause(
        &error,
        novarocks_execution::exec::chunk::RootArrayStorageError::UnknownMetadataOwner,
    );
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    assert!(callbacks.load(Ordering::SeqCst) > 0);
    assert!(dropped_before_wake.load(Ordering::SeqCst));
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Pending
    );
    assert_eq!(fixture.channel.snapshot().produced_through, 0);
    assert_eq!(
        fixture.session.producer_state(),
        RootProducerState::Accepting
    );
    drop(input(&fixture.session).await);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn full_window_suspends_original_input_and_abort_exits_with_response_alias_held() {
    let manager = LocalMemoryManager::for_worker(8 << 20, 0, 4 << 20).unwrap();
    let producer = manager.create_service_observation();
    let another_query = manager.open_query(ExternalRef::new(29, 94), None).unwrap();
    let releasing_task = another_query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let fixture = Fixture::with_observation(client(1), &producer);
    let value = "q".repeat(3 << 20);
    let array: ArrayRef = Arc::new(StringArray::from(vec![value.as_str()]));
    let weak = Arc::downgrade(&array);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(array),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fixture.channel.snapshot().data_positions == 2).await;
    assert_eq!(fixture.channel.snapshot().produced_through, 2);
    assert!(weak.upgrade().is_some());
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Pending
    );
    assert!(matches!(
        fixture.session.try_acquire_input().unwrap(),
        RootInputAdmission::Blocked
    ));
    let delivery = read(&fixture.channel, Some(1), 0).await;
    let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
        panic!("expected Data")
    };
    let alias = data.body().clone();
    drop(delivery);
    fixture
        .session
        .abort(ResultAbort::Cancelled("test cancellation".into()));
    await_whole_exit(&fixture.session).await;
    assert!(weak.upgrade().is_none());
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert!(fixture.session.try_acquire_input().is_err());
    assert!(!fixture.channel.physical_idle());
    assert!(!alias.is_empty());
    // Drop the session's fixed metadata holder too: only the response alias
    // remains as the deliberately live physical result owner.
    let channel = Arc::clone(&fixture.channel);
    let pool = Arc::clone(&fixture.pool);
    let original_node = fixture._original_node.clone();
    drop(fixture);
    assert!(!channel.physical_idle());
    let before_release = producer.snapshot().tagged_bytes;
    let expected = i128::from(ResultSupportGeometry::V1.root_segment_backing_capacity_bytes)
        + ATTRIBUTION_TOKEN_BYTES as i128;
    assert_eq!(before_release, expected);
    releasing_task.run(|| drop(alias)).unwrap();
    flush_current();
    wait_until(|| channel.physical_idle()).await;
    assert_eq!(producer.snapshot().tagged_bytes, 0);
    assert_eq!(another_query.accounted_bytes(), 0);
    shutdown(&pool).await;
    drop(original_node);
}

#[tokio::test]
async fn pool_shutdown_drains_an_active_blocked_session_without_consumer_ack() {
    let fixture = Fixture::new(client(1));
    let value = "x".repeat(3 << 20);
    let array: ArrayRef = Arc::new(StringArray::from(vec![value.as_str()]));
    let weak = Arc::downgrade(&array);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(array),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fixture.channel.snapshot().data_positions == 2).await;
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Pending
    );
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    shutdown(&fixture.pool).await;
    await_whole_exit(&fixture.session).await;
    assert!(weak.upgrade().is_none());
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert!(fixture.session.try_acquire_input().is_err());
    assert!(
        fixture.pool.reserve_for_test(super::ROOT_CLEANUP).is_err(),
        "the same closed pool rejects a new producer reservation"
    );
    fixture
        .channel
        .close(RootRetentionClose::ParticipationReleased);
}

#[tokio::test]
async fn repeated_cancel_issuer_observer_panics_keep_notification_unknown_after_original_input_exit()
 {
    if !crate::root_unknown_test::enter() {
        return;
    }

    let fixture = Fixture::new(client(1));
    let value = "x".repeat(3 << 20);
    let array: ArrayRef = Arc::new(StringArray::from(vec![value.as_str()]));
    let weak = Arc::downgrade(&array);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(array),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fixture.channel.snapshot().data_positions == 2).await;
    let observed = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&observed);
    let original = weak.clone();
    let subscription = fixture
        .session
        .writable_observable()
        .subscribe(Arc::new(move || {
            if original.upgrade().is_some() {
                let call = calls.fetch_add(1, Ordering::SeqCst);
                // The cap keeps a broken implementation's failure finite.
                // The oracle requires actual cleanup before it can exhaust
                // these repeated panics, rather than passing after retries.
                if call < 64 {
                    panic!("injected repeated cancellation observer panic");
                }
            }
        }));
    shutdown_with_issuer_notification_unknown(&fixture).await;
    assert!(weak.upgrade().is_none());
    assert!(
        observed.load(Ordering::SeqCst) > 0 && observed.load(Ordering::SeqCst) < 64,
        "original input exit depended on exhausting the observer's panic budget"
    );
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    drop(subscription);
    let available = (512 << 20) - (1 << 20);
    let ResultWriteAdmission::Granted(credit) =
        fixture.budget.try_reserve_process(available).unwrap()
    else {
        panic!("original input grant remained retained after its physical exit");
    };
    drop(credit);
    crate::root_unknown_test::complete_and_abort();
}

#[tokio::test]
async fn count_only_panicking_issuer_observer_keeps_unknown_after_cpu_and_grant_exit() {
    if !crate::root_unknown_test::enter() {
        return;
    }

    let fixture = Fixture::new(FrozenRootOutput::CountOnly);
    let array: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let weak = Arc::downgrade(&array);
    let permit = input(&fixture.session).await;
    let fired = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&fired);
    let _subscription = fixture
        .session
        .writable_observable()
        .subscribe(Arc::new(move || {
            if !observed.swap(true, Ordering::SeqCst) {
                panic!("injected one-time writable observer failure");
            }
        }));
    // CountOnly retires the real input in the producer turn. The issuer
    // catches this notification fault independently of its exact grant receipt.
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_chunk(array),
                permit,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fired.load(Ordering::SeqCst)).await;
    shutdown_with_issuer_notification_unknown(&fixture).await;
    assert!(weak.upgrade().is_none());
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert!(fixture.session.try_acquire_input().is_err());
    // Reserving the process budget minus the channel allowance checks
    // that the original 96 MiB grant has returned.
    let available = (512 << 20) - (1 << 20);
    let ResultWriteAdmission::Granted(credit) =
        fixture.budget.try_reserve_process(available).unwrap()
    else {
        panic!("original input grant remained retained after its physical exit");
    };
    drop(credit);
    crate::root_unknown_test::complete_and_abort();
}

#[tokio::test]
async fn cancel_after_a_normal_end_keeps_the_completed_terminal() {
    let fixture = Fixture::new(client(1));
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    await_whole_exit(&fixture.session).await;
    // A pool shutdown can still reach a job whose slot it has not yet
    // removed; cancelling a completed producer must not rewrite its End.
    fixture
        .session
        .abort(ResultAbort::Cancelled("late shutdown cancel".into()));
    assert_eq!(
        fixture.session.producer_state(),
        RootProducerState::ParticipationHeld
    );
    assert_end(&read(&fixture.channel, Some(1), 0).await, 1, 0);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn encoder_handoff_notification_panic_keeps_participation_held_and_channel_metadata_unknown()
{
    if !crate::root_unknown_test::enter() {
        return;
    }

    let fixture = Fixture::new(client(1));
    let metadata_before_fault = fixture
        .channel
        .try_ownership_snapshot()
        .unwrap()
        .unwrap()
        .metadata_holders;
    let fired = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&fired);
    let channel = Arc::downgrade(&fixture.channel);
    let _subscription = fixture
        .channel
        .writable_observable()
        .subscribe(Arc::new(move || {
            if let Some(channel) = channel.upgrade()
                && channel.producer_state() == RootProducerState::ParticipationHeld
                && !observed.swap(true, Ordering::SeqCst)
            {
                // End has been published and the real producer guard has
                // handed off to its participation. This notification still precedes
                // whole-pool-job proof. The channel's original finite metadata
                // owner catches it without invalidating the CPU job's exit.
                panic!("injected one-time completed producer exit notification failure");
            }
        }));
    fixture.session.finish_input().unwrap();
    wait_until(|| fired.load(Ordering::SeqCst)).await;
    shutdown_with_channel_metadata_unknown(&fixture, metadata_before_fault).await;
    assert_eq!(
        fixture.session.producer_state(),
        RootProducerState::ParticipationHeld
    );
    assert_eq!(fixture.channel.snapshot().data_positions, 0);
    assert_eq!(fixture.channel.snapshot().consumed_through, 0);
    assert_end(&read(&fixture.channel, Some(1), 0).await, 1, 0);
    crate::root_unknown_test::complete_and_abort();
}

#[tokio::test]
async fn writable_snapshot_retains_fixed_metadata_after_last_session_arc_exits() {
    // Construct these owners directly: no Fixture session alias or automatic
    // pool shutdown may hide which owner keeps the metadata grant alive.
    let limits = WorkerResultRetainedLimits::try_new(256 << 20, 512 << 20).unwrap();
    let budget = ResultRetainedBudget::new(limits.per_process());
    let health = Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::new());
    let pool = RootProducerPool::try_new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(8).unwrap(),
        1 << 20,
        Arc::clone(&budget),
        Arc::clone(&health),
    )
    .unwrap();
    let (session, control, original_node) = open_original(
        FrozenRootOutput::CountOnly,
        &pool,
        &budget,
        limits,
        &health,
        crate::root_producer_pool::test_job_observation(),
        None,
    );
    let channel = session.channel().clone();
    assert_eq!(
        session.producer_exit_progress(),
        RootWorkExitProgress::Pending
    );
    session.finish_input().unwrap();
    await_whole_exit(&session).await;
    let weak_session = Arc::downgrade(&session);
    let first = Arc::new(AtomicBool::new(true));
    let first_notification = Arc::clone(&first);
    let released_in_time = Arc::new(AtomicBool::new(false));
    let gate_result = Arc::clone(&released_in_time);
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let entered = std::sync::Mutex::new(Some(entered));
    let (release, release_rx) = std::sync::mpsc::channel();
    struct ReleaseNotification(Option<std::sync::mpsc::Sender<()>>);
    impl Drop for ReleaseNotification {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }
    let mut release = ReleaseNotification(Some(release));
    let release_rx = std::sync::Mutex::new(release_rx);
    let _subscription = session.writable_observable().subscribe(Arc::new(move || {
        if first_notification.swap(false, Ordering::SeqCst) {
            if let Ok(mut entered) = entered.lock()
                && let Some(entered) = entered.take()
            {
                let _ = entered.send(());
            }
            // The gate never panics and never blocks indefinitely. A
            // second notification from channel.close must pass through.
            let released = release_rx
                .lock()
                .ok()
                .is_some_and(|receiver| receiver.recv_timeout(DEADLINE).is_ok());
            gate_result.store(released, Ordering::SeqCst);
        }
    }));
    let writable = channel.writable_observable();
    let notification = std::thread::spawn(move || writable.notify_observers());
    let (joined, joined_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = joined.send(notification.join());
    });
    tokio::time::timeout(DEADLINE, entered_rx)
        .await
        .expect("notification did not reach the observer gate")
        .expect("observer gate owner disappeared");
    assert_eq!(Arc::strong_count(&session), 1);
    drop(session);
    // The exported readiness token now also retains the fixed backing grant.
    // Drop it while the already captured notification is still blocked, so
    // the remaining holder below is the real callback/snapshot itself.
    drop(_subscription);
    assert!(
        weak_session.upgrade().is_none(),
        "the notification snapshot must not pin the Session itself"
    );
    channel.close(RootRetentionClose::ParticipationAborted);
    original_node.release_body();
    let owners = wait_until(|| channel.physical_idle());
    tokio::pin!(owners);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut owners)
            .await
            .is_err(),
        "the blocked callback snapshot still retains fixed metadata"
    );
    release.0.take().unwrap().send(()).unwrap();
    tokio::time::timeout(DEADLINE, joined_rx)
        .await
        .expect("notification join exceeded deadline")
        .expect("notification join owner disappeared")
        .expect("notification thread panicked");
    assert!(released_in_time.load(Ordering::SeqCst));
    tokio::time::timeout(DEADLINE, &mut owners)
        .await
        .expect("fixed metadata did not exit with the callback snapshot");
    assert!(channel.physical_idle());
    shutdown(&pool).await;
    drop(control);
    drop(original_node);
}

// This source-only fixture declares physical values explicitly. It does not
// infer nominal domains from metadata or from arrays, nor install a BE owner.
// The shared type-table codec creates the exact nested Field/type owners that
// both the typed ChunkSchema and its List/Map arrays retain.
fn decoded_fixture_schema(schema: &Schema, slots: &[u32]) -> Arc<ChunkSchema> {
    use novarocks_plan_codec::execution_type_table::{
        ExecutionTypeRoot, ExecutionTypeTableBuilder, ExecutionTypeTableLimits,
        decode_execution_type_table_observed,
    };
    use novarocks_plan_codec::host_projection_v2::AdmissionRefusal;
    use novarocks_scalar_types::{
        CompileCheckpoints, CompilePhase, FunctionValueType, ValueTypeStorageLifetime,
    };
    assert_eq!(schema.fields().len(), slots.len());
    assert!(schema.metadata().as_arc().is_none());
    // Both call sites author their original metadata-free physical contracts:
    // StatisticsArtifactV1 and the fixed RootWriteResultSchema, respectively.
    let declared: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| {
            assert!(field.metadata().as_arc().is_none());
            FunctionValueType::new(field.data_type().clone(), field.is_nullable())
        })
        .collect();
    let roots: Vec<_> = slots
        .iter()
        .zip(&declared)
        .map(|(&id, value)| ExecutionTypeRoot { id, value })
        .collect();
    let limits = ExecutionTypeTableLimits::for_validated_root_count(roots.len()).unwrap();
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let mut encode_work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let encoded = ExecutionTypeTableBuilder::new(&roots)
        .encode_observed(
            limits,
            &mut |_| Ok::<_, AdmissionRefusal<()>>(()),
            &mut encode_work,
        )
        .unwrap();
    encode_work.finish().unwrap();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let decoded = decode_execution_type_table_observed(
        encoded.wire(),
        limits,
        ValueTypeStorageLifetime::pure(),
        &mut |_| Ok::<_, AdmissionRefusal<()>>(()),
        &mut work,
    )
    .unwrap();
    let slots = slots
        .iter()
        .zip(schema.fields())
        .zip(&declared)
        .map(|((&id, field), expected)| {
            let value = decoded.get_observed(id, &mut work).unwrap().unwrap();
            assert_eq!(value, expected);
            let decoded_field = Arc::new(Field::new(
                field.name(),
                value.data_type().clone(),
                value.nullable(),
            ));
            ChunkSlotSchema::try_new_typed(
                SlotId::new(id),
                decoded_field,
                value.typed_binding().clone(),
                None,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        })
        .collect();
    work.finish().unwrap();
    Arc::new(ChunkSchema::try_new_typed(slots, ValueTypeStorageLifetime::pure()).unwrap())
}

fn statistics_chunk(ids: &[i32], blob: &str, body: &[u8]) -> (Chunk, std::sync::Weak<BinaryArray>) {
    statistics_batch(&[(ids, blob, body)])
}

fn statistics_batch(rows: &[(&[i32], &str, &[u8])]) -> (Chunk, std::sync::Weak<BinaryArray>) {
    use arrow::array::{ListArray, MapArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    let entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(
            vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", DataType::Utf8, false)),
            ]
            .into(),
        ),
        false,
    ));
    let schema = Schema::new(vec![
        Field::new(
            "input_fields",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
            false,
        ),
        Field::new("blob_type", DataType::Utf8, false),
        Field::new("body", DataType::Binary, true),
        Field::new("properties", DataType::Map(entries, false), false),
    ]);
    let chunk_schema = decoded_fixture_schema(&schema, &[1, 2, 3, 4]);
    let decoded_schema = chunk_schema.arrow_schema_ref();
    let DataType::List(item) = decoded_schema.field(0).data_type() else {
        panic!("list");
    };
    let DataType::Map(entries, false) = decoded_schema.field(3).data_type() else {
        panic!("map");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        panic!("entries");
    };
    let empty = || Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef;
    let body_array = Arc::new(BinaryArray::from_iter_values(rows.iter().map(|row| row.2)));
    let weak = Arc::downgrade(&body_array);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths(rows.iter().map(|row| row.0.len())),
            Arc::new(Int32Array::from_iter_values(
                rows.iter().flat_map(|row| row.0.iter().copied()),
            )),
            None,
        )),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        body_array,
        Arc::new(MapArray::new(
            entries.clone(),
            OffsetBuffer::from_lengths(rows.iter().map(|_| 0)),
            StructArray::new(fields.clone(), vec![empty(), empty()], None),
            None,
            false,
        )),
    ];
    let batch = RecordBatch::try_new(chunk_schema.arrow_schema_ref(), columns).unwrap();
    (
        Chunk::try_new_with_chunk_schema(batch, chunk_schema).unwrap(),
        weak,
    )
}

#[tokio::test]
async fn statistics_domain_emits_exact_opaque_records_across_two_original_inputs() {
    use novarocks_result_types::InternalResultDomain;
    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::StatisticsArtifactV1,
    ));
    let (chunk, weak) = statistics_chunk(&[9, 7], "é", &[0, 255, 65]);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                chunk,
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    let second_permit = input(&fixture.session).await;
    assert!(weak.upgrade().is_none());
    let first = read(&fixture.channel, Some(1), 0).await;
    assert_eq!(
        body(&first),
        &[
            83, 84, 65, 49, 37, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0,
            0, 7, 0, 0, 0, 195, 169, 0, 255, 65
        ]
    );
    drop(first);
    let (chunk, _) = statistics_chunk(&[3], "x", &[]);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(chunk, second_permit),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    await_whole_exit(&fixture.session).await;
    let second = read(&fixture.channel, Some(2), 1).await;
    assert_eq!(
        body(&second),
        &[
            83, 84, 65, 49, 29, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0,
            0, 120
        ]
    );
    drop(second);
    assert_end(&read(&fixture.channel, Some(3), 2).await, 3, 2);
    shutdown(&fixture.pool).await;
}

async fn collect_statistics_records(fixture: &Fixture, expected: u64) -> Vec<u8> {
    use novarocks_result_types::RootProfileV1;

    let mut bytes = Vec::new();
    let mut sequence = 1;
    loop {
        let delivery = read(&fixture.channel, Some(sequence), sequence - 1).await;
        match &delivery.reply().outcome {
            RootReadOutcome::Data(data) => {
                assert!(data.body().len() <= RootProfileV1::SEGMENT_BYTES);
                bytes.extend_from_slice(data.body());
            }
            RootReadOutcome::End(end) => {
                assert_eq!(end.output_rows, expected);
                return bytes;
            }
            RootReadOutcome::NotReady => continue,
            other => panic!("unexpected statistics Root outcome {other:?}"),
        }
        sequence += 1;
    }
}

#[tokio::test]
async fn statistics_original_permit_admits_one_36_mib_batch_and_delivers_all_records() {
    use crate::root_statistics_codec::{StatisticsArtifactHeader, StatisticsArtifactRecordView};
    use novarocks_result_types::InternalResultDomain;

    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::StatisticsArtifactV1,
    ));
    let bodies = [
        vec![0x35; 12 << 20],
        vec![0xa7; 12 << 20],
        vec![0x01; 12 << 20],
    ];
    // Match the ANALYZE statistics materializer's 36 MiB input fixture.
    let rows: [(&[i32], &str, &[u8]); 3] = [
        (&[11], "first", &bodies[0]),
        (&[21], "second", &bodies[1]),
        (&[31], "third", &bodies[2]),
    ];
    let (chunk, weak) = statistics_batch(&rows);
    let permit = input(&fixture.session).await;
    assert!(permit.original_backing_bytes() >= 36 << 20);
    assert!(permit.retained_bytes() > permit.original_backing_bytes());
    let mut submitted = Some(RootResultInput::new(chunk, permit));
    fixture.session.submit_input(&mut submitted).unwrap();
    assert!(submitted.is_none());
    fixture.session.finish_input().unwrap();

    let bytes = tokio::time::timeout(DEADLINE, collect_statistics_records(&fixture, 3))
        .await
        .expect("wide statistics batch reached its End");

    let mut rest = bytes.as_slice();
    for (ids, kind, body) in rows {
        let header = StatisticsArtifactHeader::parse(rest).unwrap();
        let (record, tail) = rest.split_at(header.record_bytes());
        let record = StatisticsArtifactRecordView::parse(record).unwrap();
        assert!(record.field_ids().eq(ids.iter().copied()));
        assert_eq!(record.blob_type(), kind);
        assert_eq!(record.body(), body);
        rest = tail;
    }
    assert!(rest.is_empty());
    await_whole_exit(&fixture.session).await;
    assert!(weak.upgrade().is_none());
    shutdown(&fixture.pool).await;

    let grouped = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::StatisticsArtifactV1,
    ));
    let (backings, grouped_bytes) = tokio::time::timeout(DEADLINE, async {
        let submit = async {
            let mut backings = Vec::new();
            for group in [&rows[..2], &rows[2..]] {
                let permit = input(&grouped.session).await;
                let (chunk, backing) = statistics_batch(group);
                let mut submitted = Some(RootResultInput::new(chunk, permit));
                grouped.session.submit_input(&mut submitted).unwrap();
                assert!(submitted.is_none());
                backings.push(backing);
            }
            grouped.session.finish_input().unwrap();
            backings
        };
        tokio::join!(submit, collect_statistics_records(&grouped, 3))
    })
    .await
    .expect("grouped statistics batches reached their End");
    assert!(
        bytes == grouped_bytes,
        "batch boundaries changed the encoded statistics records"
    );
    await_whole_exit(&grouped.session).await;
    assert!(backings.iter().all(|backing| backing.upgrade().is_none()));
    shutdown(&grouped.pool).await;
}

#[tokio::test]
async fn a_twenty_four_mib_statistics_body_crosses_actual_root_segments() {
    use crate::root_statistics_codec::StatisticsArtifactRecordView;
    use novarocks_result_types::InternalResultDomain;

    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::StatisticsArtifactV1,
    ));
    let expected = vec![0xda; 24 << 20];
    let (chunk, backing) = statistics_chunk(&[5], "wide", &expected);
    let permit = input(&fixture.session).await;
    let mut submitted = Some(RootResultInput::new(chunk, permit));
    fixture.session.submit_input(&mut submitted).unwrap();
    assert!(submitted.is_none());
    fixture.session.finish_input().unwrap();

    let result = tokio::time::timeout(DEADLINE, collect_statistics_records(&fixture, 1))
        .await
        .expect("one wide statistics record reached End");
    let record = StatisticsArtifactRecordView::parse(&result).unwrap();
    assert!(record.field_ids().eq([5]));
    assert_eq!(record.blob_type(), "wide");
    assert_eq!(record.body(), expected.as_slice());
    await_whole_exit(&fixture.session).await;
    assert!(backing.upgrade().is_none());
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn statistics_record_can_cross_segments_and_cancel_releases_its_original_backing() {
    use novarocks_result_types::InternalResultDomain;
    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::StatisticsArtifactV1,
    ));
    let body_bytes = vec![0xf3; 3 << 20];
    let (chunk, weak) = statistics_chunk(&[1], "theta", &body_bytes);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                chunk,
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    wait_until(|| fixture.channel.snapshot().data_positions == 2).await;
    assert_eq!(
        fixture.session.producer_exit_progress(),
        RootWorkExitProgress::Pending
    );
    assert!(weak.upgrade().is_some());
    let first = read(&fixture.channel, Some(1), 0).await;
    assert_eq!(&body(&first)[..4], b"STA1");
    assert_eq!(body(&first).len(), 1 << 20);
    drop(first);
    fixture.session.abort(ResultAbort::Cancelled(
        "cancel statistics continuation".into(),
    ));
    await_whole_exit(&fixture.session).await;
    assert!(weak.upgrade().is_none());
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    shutdown(&fixture.pool).await;
}

/// Fixed Root write result rows: (target, fragment) pairs plus an optional
/// ROW_COUNT, with the schema decoded through the layout like a BE task.
fn write_chunk(fragments: &[(i32, &[u8])], summary: Option<i64>) -> Chunk {
    use arrow::array::{Int8Array, ListArray, MapArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use novarocks_connector_api::connector::write_stack::root_write_result_schema;
    let schema = root_write_result_schema();
    let slots = (1..=schema.fields().len())
        .map(|value| u32::try_from(value).unwrap())
        .collect::<Vec<_>>();
    let chunk_schema = decoded_fixture_schema(&schema, &slots);
    let decoded_schema = chunk_schema.arrow_schema_ref();
    let DataType::List(item) = decoded_schema.field(4).data_type() else {
        panic!("list");
    };
    let DataType::Map(entries, false) = decoded_schema.field(7).data_type() else {
        panic!("map");
    };
    let DataType::Struct(entry_fields) = entries.data_type() else {
        panic!("entries");
    };
    let rows = fragments.len() + usize::from(summary.is_some());
    let mut kinds = vec![2_i8; fragments.len()];
    let mut targets = fragments
        .iter()
        .map(|(target, _)| Some(*target))
        .collect::<Vec<_>>();
    let mut counts = vec![None; fragments.len()];
    let mut bodies = fragments
        .iter()
        .map(|(_, bytes)| Some(*bytes))
        .collect::<Vec<_>>();
    if let Some(count) = summary {
        kinds.push(1);
        targets.push(None);
        counts.push(Some(count));
        bodies.push(None);
    }
    let none_strings = || Arc::new(StringArray::from(vec![None::<&str>; rows])) as ArrayRef;
    let empty = || Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(kinds)),
        Arc::new(Int32Array::from(targets)),
        Arc::new(Int64Array::from(counts)),
        Arc::new(BinaryArray::from(bodies)),
        Arc::new(ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths(vec![0; rows]),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
            Some(vec![false; rows].into()),
        )),
        none_strings(),
        Arc::new(BinaryArray::from(vec![None::<&[u8]>; rows])),
        Arc::new(MapArray::new(
            entries.clone(),
            OffsetBuffer::from_lengths(vec![0; rows]),
            StructArray::new(entry_fields.clone(), vec![empty(), empty()], None),
            Some(vec![false; rows].into()),
            false,
        )),
        arrow::array::new_null_array(decoded_schema.field(8).data_type(), rows),
        arrow::array::new_null_array(decoded_schema.field(9).data_type(), rows),
        arrow::array::new_null_array(decoded_schema.field(10).data_type(), rows),
        arrow::array::new_null_array(decoded_schema.field(11).data_type(), rows),
    ];
    let batch = RecordBatch::try_new(chunk_schema.arrow_schema_ref(), columns).unwrap();
    Chunk::try_new_with_chunk_schema(batch, chunk_schema).unwrap()
}

#[tokio::test]
async fn write_commit_records_cross_inputs_and_end_after_their_summary() {
    use novarocks_native_adapter::root_write_commit_codec::WriteCommitRecordHeader;
    use novarocks_result_types::InternalResultDomain;
    use novarocks_connector_api::connector::write_stack::RootRowKind;
    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::PreparedWriteCommitV1,
    ));
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                write_chunk(&[(0, b"a"), (1, b"bc")], None),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                write_chunk(&[], Some(3)),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    let mut bytes = Vec::new();
    let mut sequence = 1;
    let rows = loop {
        let delivery = read(&fixture.channel, Some(sequence), sequence - 1).await;
        match &delivery.reply().outcome {
            RootReadOutcome::Data(data) => bytes.extend_from_slice(data.body().as_ref()),
            RootReadOutcome::End(end) => break end.output_rows,
            // The 1 ms long poll can expire before the producer publishes.
            RootReadOutcome::NotReady => continue,
            other => panic!("unexpected root outcome {other:?}"),
        }
        sequence += 1;
    };
    assert_eq!(rows, 3);
    let mut kinds = Vec::new();
    let mut rest = bytes.as_slice();
    while !rest.is_empty() {
        let header = WriteCommitRecordHeader::parse(rest).unwrap();
        kinds.push(header.kind());
        rest = &rest[header.record_bytes()..];
    }
    assert_eq!(
        kinds,
        [
            RootRowKind::PreparedFragment,
            RootRowKind::PreparedFragment,
            RootRowKind::RowCount
        ]
    );
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn write_commit_without_summary_fails_instead_of_a_success_end() {
    use novarocks_result_types::InternalResultDomain;
    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::PreparedWriteCommitV1,
    ));
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                write_chunk(&[(0, b"a")], None),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    await_whole_exit(&fixture.session).await;
    let RootProducerState::Failed(cause) = fixture.session.producer_state() else {
        panic!("missing ROW_COUNT cannot publish normal End")
    };
    use novarocks_execution_types::failure::FailureClass;
    assert_eq!(cause.fact().class(), FailureClass::Invariant);
    assert_eq!(
        cause.fact().reason().domain(),
        novarocks_execution_types::failure::domain::RPC.get()
    );
    assert_eq!(cause.fact().reason().code(), 206);
    // Real producer exit proves its handoff, not the asynchronous Task
    // owner's acceptance. Observe that original verdict before inspecting it.
    wait_until(|| fixture.control.accepted().is_some()).await;
    let accepted = fixture
        .control
        .accepted()
        .expect("original Task accepted the physical codec failure");
    let original_failure = accepted
        .originating_failure()
        .expect("same original codec failure source");
    let mut source = std::error::Error::source(original_failure);
    let mut original = None;
    while let Some(cause) = source {
        if let Some(cause) = cause.downcast_ref::<novarocks_native_adapter::root_write_commit_codec::WriteCommitCodecError>() { original = Some(*cause); break; }
        source = cause.source();
    }
    assert_eq!(original, Some(novarocks_native_adapter::root_write_commit_codec::WriteCommitCodecError::MissingRowCount));
    assert_eq!(fixture.session.channel().snapshot().end_sequence, None);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn every_internal_domain_opens_and_an_untyped_scalar_identity_has_no_channel() {
    use novarocks_result_types::InternalResultDomain;
    let limits = WorkerResultRetainedLimits::try_new(256 << 20, 512 << 20).unwrap();
    let budget = ResultRetainedBudget::new(limits.per_process());
    let health = Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::new());
    let pool = RootProducerPool::try_new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(8).unwrap(),
        1 << 20,
        Arc::clone(&budget),
        Arc::clone(&health),
    )
    .unwrap();
    // A scalar domain identity without its typed schema has no channel.
    assert!(
        RootResultChannel::try_open(
            RootResultWriteSpec {
                task: task(),
                contract: Arc::new(RootOutputContract::new(
                    RootProfileId::V1,
                    FrozenRootOutput::InternalFacts(InternalResultDomain::ScalarValueV1),
                )),
            },
            Arc::clone(&budget),
            limits,
            Arc::clone(&health),
        )
        .is_err()
    );
    for domain in [
        InternalResultDomain::StatisticsArtifactV1,
        InternalResultDomain::PreparedWriteCommitV1,
    ] {
        let (session, _control, original_node) = open_original(
            FrozenRootOutput::InternalFacts(domain),
            &pool,
            &budget,
            limits,
            &health,
            crate::root_producer_pool::test_job_observation(),
            None,
        );
        let channel = session.channel().clone();
        session.abort(ResultAbort::Cancelled(String::new()));
        drop(session);
        channel.close(RootRetentionClose::ParticipationReleased);
        drop(channel);
        drop(_control);
        drop(original_node);
    }
    shutdown(&pool).await;
}

fn scalar(field: ScalarField) -> (FrozenRootOutput, ScalarSchema) {
    let schema = ScalarSchema::try_new(field)
        .unwrap()
        .bind_slots(&[7])
        .unwrap();
    (FrozenRootOutput::ScalarValue(schema.clone()), schema)
}
fn nullable_i64() -> ScalarField {
    ScalarField {
        nullable: true,
        value_type: ScalarValueType::SignedInteger(64),
    }
}
fn longs(values: Vec<Option<i64>>) -> Chunk {
    owned_chunk(Arc::new(Int64Array::from(values)))
}
async fn scalar_record(fixture: &Fixture, schema: &ScalarSchema, rows: u64) -> ScalarRecord {
    wait_until(|| fixture.session.producer_state() == RootProducerState::ParticipationHeld).await;
    await_whole_exit(&fixture.session).await;
    assert_eq!(fixture.channel.snapshot().data_positions, 1);
    let data = read(&fixture.channel, Some(1), 0).await;
    let record = ScalarRecord::decode_owned(schema, body(&data)).unwrap();
    drop(data);
    assert_end(&read(&fixture.channel, Some(2), 1).await, 2, rows);
    record
}

#[tokio::test]
async fn read_only_delete_verification_delivers_exact_internal_receipt() {
    use novarocks_result_types::{DeleteVerificationCounts, InternalResultDomain};
    let expected = DeleteVerificationCounts::try_new(7, 5, 2, u128::MAX - 7).unwrap();
    let fixture = Fixture::new(FrozenRootOutput::InternalFacts(
        InternalResultDomain::DeleteVerificationV1,
    ));
    let (counts, fingerprint) = expected.into_wire();
    let mut values: Vec<ArrayRef> = counts
        .into_iter()
        .map(|value| Arc::new(Int64Array::from(vec![value])) as ArrayRef)
        .collect();
    let mut builder = arrow::array::FixedSizeBinaryBuilder::with_capacity(1, 16);
    builder.append_value(fingerprint).unwrap();
    values.push(Arc::new(builder.finish()));
    let slots = values
        .iter()
        .enumerate()
        .map(|(ordinal, array)| {
            let ty = array.data_type().clone();
            ChunkSlotSchema::try_new_typed(
                SlotId::new(ordinal as u32 + 1),
                Arc::new(Field::new(format!("summary_{ordinal}"), ty.clone(), false)),
                novarocks_scalar_types::FunctionValueType::new(ty, false)
                    .typed_binding()
                    .clone(),
                None,
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        })
        .collect();
    let schema = ChunkSchema::try_new_typed(
        slots,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let chunk = Chunk::try_new_with_columns(Arc::new(schema), values).unwrap();
    let mut submitted = Some(
        novarocks_execution::runtime::task::io::RootResultInput::new(
            chunk,
            input(&fixture.session).await,
        ),
    );
    fixture.session.submit_input(&mut submitted).unwrap();
    assert!(submitted.is_none());
    fixture.session.finish_input().unwrap();
    await_whole_exit(&fixture.session).await;
    assert_eq!(fixture.channel.snapshot().data_positions, 1);
    let data = read(&fixture.channel, Some(1), 0).await;
    assert_eq!(
        DeleteVerificationCounts::decode_receipt(body(&data)).unwrap(),
        expected
    );
    drop(data);
    assert_end(&read(&fixture.channel, Some(2), 1).await, 2, 1);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn scalar_value_is_published_once_at_sealed_end_after_empty_batches() {
    let (output, schema) = scalar(nullable_i64());
    let fixture = Fixture::new(output);
    for chunk in [longs(vec![]), longs(vec![Some(42)]), longs(vec![])] {
        {
            let mut submitted = Some(
                novarocks_execution::runtime::task::io::RootResultInput::new(
                    chunk,
                    input(&fixture.session).await,
                ),
            );
            fixture.session.submit_input(&mut submitted).unwrap();
            assert!(
                submitted.is_none(),
                "accepted input transfers its exact caller slot"
            );
        };
    }
    // The next permit proves every earlier input exited; the accepted row is
    // still unpublished until the sealed normal End.
    let held = input(&fixture.session).await;
    assert_eq!(fixture.channel.snapshot().produced_through, 0);
    drop(held);
    fixture.session.finish_input().unwrap();
    assert_eq!(
        scalar_record(&fixture, &schema, 1).await,
        ScalarRecord::Value(ScalarValue::SignedInteger {
            bits: 64,
            value: 42
        })
    );
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn scalar_zero_rows_is_unique_no_rows_and_one_null_row_is_a_value() {
    let (output, schema) = scalar(nullable_i64());
    let no_input = Fixture::new(output.clone());
    no_input.session.finish_input().unwrap();
    assert_eq!(
        scalar_record(&no_input, &schema, 0).await,
        ScalarRecord::NoRows
    );
    shutdown(&no_input.pool).await;

    let empty_batches = Fixture::new(output.clone());
    for _ in 0..2 {
        {
            let mut submitted = Some(
                novarocks_execution::runtime::task::io::RootResultInput::new(
                    longs(vec![]),
                    input(&empty_batches.session).await,
                ),
            );
            empty_batches.session.submit_input(&mut submitted).unwrap();
            assert!(
                submitted.is_none(),
                "accepted input transfers its exact caller slot"
            );
        };
    }
    empty_batches.session.finish_input().unwrap();
    assert_eq!(
        scalar_record(&empty_batches, &schema, 0).await,
        ScalarRecord::NoRows
    );
    shutdown(&empty_batches.pool).await;

    let null_row = Fixture::new(output);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                longs(vec![None]),
                input(&null_row.session).await,
            ),
        );
        null_row.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    null_row.session.finish_input().unwrap();
    assert_eq!(
        scalar_record(&null_row, &schema, 1).await,
        ScalarRecord::Value(ScalarValue::Null)
    );
    shutdown(&null_row.pool).await;
}

#[tokio::test]
async fn scalar_second_row_fails_before_any_record_is_published() {
    let (output, _) = scalar(nullable_i64());
    let across_batches = Fixture::new(output.clone());
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                longs(vec![Some(1)]),
                input(&across_batches.session).await,
            ),
        );
        across_batches.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                longs(vec![Some(2)]),
                input(&across_batches.session).await,
            ),
        );
        across_batches.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    await_whole_exit(&across_batches.session).await;
    assert!(matches!(
        across_batches.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert_eq!(across_batches.channel.snapshot().produced_through, 0);
    assert_eq!(across_batches.channel.snapshot().data_positions, 0);
    shutdown(&across_batches.pool).await;

    let one_batch = Fixture::new(output);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                longs(vec![Some(1), Some(2)]),
                input(&one_batch.session).await,
            ),
        );
        one_batch.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    await_whole_exit(&one_batch.session).await;
    assert!(matches!(
        one_batch.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert_eq!(one_batch.channel.snapshot().produced_through, 0);
    shutdown(&one_batch.pool).await;
}

#[tokio::test]
async fn scalar_cancel_after_an_accepted_row_publishes_neither_value_nor_no_rows() {
    let (output, _) = scalar(nullable_i64());
    let fixture = Fixture::new(output);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                longs(vec![Some(7)]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    let held = input(&fixture.session).await;
    drop(held);
    fixture
        .session
        .abort(ResultAbort::Cancelled("cancel scalar root".into()));
    await_whole_exit(&fixture.session).await;
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert_eq!(fixture.channel.snapshot().produced_through, 0);
    assert_eq!(fixture.channel.snapshot().data_positions, 0);
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn scalar_nested_list_record_is_published_whole() {
    use arrow::array::ListArray;
    use arrow::buffer::OffsetBuffer;
    let (output, schema) = scalar(ScalarField {
        nullable: true,
        value_type: ScalarValueType::List(Box::new(ScalarField {
            nullable: true,
            value_type: ScalarValueType::String,
        })),
    });
    let fixture = Fixture::new(output);
    let item = owned_field("item", DataType::Utf8, true);
    let list = ListArray::try_new(
        Arc::clone(item.field()),
        OffsetBuffer::from_lengths([3]),
        Arc::new(StringArray::from(vec![Some("a"), None, Some("bc")])),
        None,
    )
    .unwrap();
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_nested_chunk(Arc::new(list), vec![item]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    fixture.session.finish_input().unwrap();
    assert_eq!(
        scalar_record(&fixture, &schema, 1).await,
        ScalarRecord::Value(ScalarValue::List(vec![
            ScalarValue::String("a".into()),
            ScalarValue::Null,
            ScalarValue::String("bc".into()),
        ]))
    );
    shutdown(&fixture.pool).await;
}

#[tokio::test]
async fn scalar_nested_view_and_dictionary_keep_nulls_and_original_wire_shape() {
    use arrow::array::ListArray;
    use arrow::buffer::OffsetBuffer;

    let text = "long UTF-8 beyond inline é";
    let view: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some(text),
        None,
        None,
        Some(text),
    ]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(1), None, Some(0), Some(1)]),
            Arc::new(StringArray::from(vec![None, Some(text)])),
        )
        .unwrap(),
    );
    for values in [view, dictionary] {
        let (output, schema) = scalar(ScalarField {
            nullable: true,
            value_type: ScalarValueType::List(Box::new(ScalarField {
                nullable: true,
                value_type: ScalarValueType::String,
            })),
        });
        let fixture = Fixture::new(output);
        let item = owned_field("item", values.data_type().clone(), true);
        let list = ListArray::try_new(
            Arc::clone(item.field()),
            OffsetBuffer::from_lengths([4]),
            values,
            None,
        )
        .unwrap();

        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                owned_nested_chunk(Arc::new(list), vec![item]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(submitted.is_none());
        fixture.session.finish_input().unwrap();
        assert_eq!(
            scalar_record(&fixture, &schema, 1).await,
            ScalarRecord::Value(ScalarValue::List(vec![
                ScalarValue::String(text.into()),
                ScalarValue::Null,
                ScalarValue::Null,
                ScalarValue::String(text.into()),
            ]))
        );
        shutdown(&fixture.pool).await;
    }
}

#[tokio::test]
async fn scalar_type_mismatch_fails_without_a_record() {
    let (output, _) = scalar(ScalarField {
        nullable: true,
        value_type: ScalarValueType::SignedInteger(32),
    });
    let fixture = Fixture::new(output);
    {
        let mut submitted = Some(
            novarocks_execution::runtime::task::io::RootResultInput::new(
                longs(vec![Some(1)]),
                input(&fixture.session).await,
            ),
        );
        fixture.session.submit_input(&mut submitted).unwrap();
        assert!(
            submitted.is_none(),
            "accepted input transfers its exact caller slot"
        );
    };
    await_whole_exit(&fixture.session).await;
    assert!(matches!(
        fixture.session.producer_state(),
        RootProducerState::Failed(_)
    ));
    assert_eq!(fixture.channel.snapshot().produced_through, 0);
    shutdown(&fixture.pool).await;
}

// The input fixtures independently establish the violated storage contract.
// Root session and IO must preserve that exact author, not restate its text.
fn assert_original_root_storage_cause(
    error: &novarocks_execution::runtime::task::io::TaskIoError,
    expected: novarocks_execution::exec::chunk::RootArrayStorageError,
) {
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(error.failure_fact(), expected.failure_fact());
    let mut source = std::error::Error::source(error);
    let mut original = None;
    while let Some(cause) = source {
        if let Some(cause) =
            cause.downcast_ref::<novarocks_execution::exec::chunk::RootArrayStorageError>()
        {
            original = Some(*cause);
            break;
        }
        source = cause.source();
    }
    assert_eq!(original, Some(expected));
}
