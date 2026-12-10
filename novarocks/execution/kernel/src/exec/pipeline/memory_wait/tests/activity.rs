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

use super::fixtures::EVENT_TIMEOUT;
use crate::exec::{
    chunk::{Chunk, typed_fixture},
    operators::{
        ExchangeSourceFactory, LocalExchangeSourceFactory,
        compiled_expression::RuntimeKernelControl,
        compiled_multicast::RetainedMulticast,
        local_exchanger::{LocalExchangePartitionSpec, LocalExchanger},
    },
    pipeline::{
        binding::ExchangeBinding,
        driver::{DriverState, PipelineDriver},
        driver_step::{DriverStep, FundingPoll, WorkPages},
        input::RawInput,
        operator::{BlockedReason, OperatorLifecycle},
        operator_factory::OperatorFactory,
        shape::StepOperator,
        step::{AdmissionNext, InputResult, NextStep, StepResult},
        test_driver::TestDriver,
    },
};
use crate::runtime::{
    exchange::{ExchangeColumnBinding, ExchangeKey, online_unit},
    node_memory::{FundingRequest, NewDomainRequest},
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::{
        ExecutionResult,
        io::{
            ExchangeReceiverKey, ExchangeReceiverRegistration,
            exchange::test_support::Fixture,
            exchange_unit::{
                ExchangeBacklog, ExchangeDemandEntry, ExchangeDemandOperation, ExchangeEnd,
                ExchangeUnitPayload, ExchangeUnitRange, ExchangeUnitReceiverFrame,
                ExchangeUnitSequence,
            },
        },
    },
};
use crate::task_execution::domain::ExchangeEdgeId;
use arrow::{array::Int32Array, datatypes::DataType};
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{ExchangeInputOrder, ExchangeStreamIdentity};
use novarocks_local_program::SlotId;
use novarocks_memory::{
    Account, DomainRequestProgress, DomainRequestStep, ExternalRef, MemoryAuthority,
    RecordVisitBudget,
};
use novarocks_scalar_types::FunctionValueType;
use novarocks_spi::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use std::{
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

const ROWS: [i32; 3] = [17, 29, 43];
const SLOT: SlotId = SlotId::new(1);

fn single_row(value: i32) -> Chunk {
    typed_fixture::columns(
        &["row"],
        &[SLOT],
        &[FunctionValueType::new(DataType::Int32, false)],
        vec![Arc::new(Int32Array::from(vec![value]))],
        1,
    )
}

fn only_row(chunk: &Chunk) -> i32 {
    assert_eq!(
        chunk.len(),
        1,
        "the original output policy keeps one row per batch"
    );
    chunk
        .column_by_slot_id(SLOT)
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .value(0)
}

fn work(authority: &MemoryAuthority) -> Account {
    authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(8 << 20).unwrap())
        .unwrap()
}

/// The test observes the real decoded page on its way to the original CTE
/// append sink. It transfers the same chunk and owns no replacement payload.
struct ObservePages {
    observe: Box<dyn FnMut(i32, u64) + Send>,
    finishing: bool,
}

impl OperatorLifecycle for ObservePages {
    fn name(&self) -> &str {
        "ACTIVITY_FIXTURE_OBSERVE_PAGES"
    }
}

impl StepOperator for ObservePages {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn try_push(&mut self, step: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        let (chunk, permit) = input.into_edge_parts();
        assert!(permit.is_none());
        (self.observe)(only_row(&chunk), step.turn_generation().get());
        InputResult::Accepted(Ok(StepResult::new(Some(chunk), NextStep::NeedInput, 1)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        assert!(self.finishing);
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        self.finishing = true;
        Ok(())
    }
}

struct ExchangeCte {
    fixture: Arc<Fixture>,
    receiver: ExchangeReceiverKey,
    stream: ExchangeStreamIdentity,
    state: Arc<RuntimeState>,
    end_offset: u64,
    cte: Arc<RetainedMulticast>,
    driver: PipelineDriver,
}

impl ExchangeCte {
    fn new(
        fixture: Arc<Fixture>,
        producer: Account,
        observe: impl FnMut(i32, u64) + Send + 'static,
    ) -> Self {
        let receiver = ExchangeReceiverKey {
            task_key: UniqueId::new(87_100, 1),
            node_id: 7,
        };
        let sender = UniqueId::new(87_100, 2);
        let stream = fixture.stream(sender, receiver.task_key, receiver.node_id, 0);
        let receiver_state = fixture.state(receiver.task_key);
        let factory = fixture.creation(receiver.task_key);
        let chunk = single_row(ROWS[0]);
        let schema = chunk.chunk_schema_ref();
        fixture
            .port
            .register(ExchangeReceiverRegistration {
                key: receiver,
                expected_senders: 1,
                wire_chunk_schema: schema.clone(),
                expected_chunk_schema: schema.clone(),
                column_binding: ExchangeColumnBinding::Positional,
                creation_factory: factory.clone(),
            })
            .unwrap();
        let memory = QueryMemoryBinding::try_new(
            fixture.task(receiver.task_key).query_execution_id(),
            fixture.runtime.memory_authority().clone(),
            producer.clone(),
        )
        .unwrap();
        fixture
            .port
            .bind_unit_receiver_with_memory(
                receiver,
                vec![stream],
                receiver_state.error_state(),
                novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
                    as u64,
                memory.clone(),
                ExchangeInputOrder::Unordered,
            )
            .unwrap();

        let state = Arc::new(
            RuntimeState::new(
                None,
                None,
                None,
                Some(receiver.task_key),
                Some(1),
                receiver_state.mem_tracker(),
                Some(fixture.runtime.clone()),
                receiver_state.error_state(),
            )
            .with_query_memory(Some(memory)),
        );
        let policy = ScanOutputPolicy {
            max_rows: NonZeroU32::MIN,
            ..ENGINE_OUTPUT_POLICY
        };
        let cte = RetainedMulticast::prepare(
            NonZeroUsize::MIN,
            1,
            WorkPages::new(policy),
            Some(&producer),
        )
        .unwrap();
        let binding = ExchangeBinding {
            key: ExchangeKey {
                task_key_hi: receiver.task_key.high(),
                task_key_lo: receiver.task_key.low(),
                node_id: receiver.node_id,
            },
            expected_senders: 1,
            receiver_port: fixture.port.clone(),
        };
        let mut source = ExchangeSourceFactory::new_compiled(receiver.node_id, binding)
            .with_output_policy(policy)
            .create(1, 0);
        source.prepare().unwrap();
        source.bind_runtime_state(&state).unwrap();

        let mut append = cte.append_factory(Arc::new([0])).create(1, 0);
        append.set_construction_factory(factory.clone());
        append.prepare().unwrap();
        append.bind_runtime_state(&state).unwrap();

        let driver = PipelineDriver::new(
            0,
            vec![
                source,
                Box::new(ObservePages {
                    observe: Box::new(observe),
                    finishing: false,
                }),
                append,
            ],
            None,
            Vec::new(),
            state.clone(),
            Some((receiver.task_key.high(), receiver.task_key.low())),
        );

        let recipe = online_unit::prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
        let encode = RuntimeKernelControl::new(fixture.state(sender).error_state());
        let mut end_offset = 0;
        for (offset, row) in ROWS.into_iter().enumerate() {
            let sequence = ExchangeUnitSequence::try_new(offset as u64 + 1).unwrap();
            let payload =
                online_unit::encode(&recipe, &single_row(row), factory.as_ref(), &encode).unwrap();
            let range = ExchangeUnitRange {
                sequence,
                start_offset: end_offset,
                wire_bytes: payload.len() as u64,
            };
            end_offset = range.end_offset().unwrap();
            let credit = fixture
                .port
                .register_unit_demand(
                    receiver,
                    ExchangeDemandEntry {
                        stream,
                        operation: ExchangeDemandOperation::Register(ExchangeBacklog {
                            next_sequence: sequence,
                            start_offset: range.start_offset,
                            pending_wire_bytes: range.wire_bytes,
                            head_wire_bytes: range.wire_bytes,
                            following_wire_lengths: Vec::new(),
                        }),
                    },
                )
                .unwrap();
            assert!(credit.facts.credit_end_offset >= end_offset);
            fixture
                .port
                .receive_unit(
                    receiver,
                    ExchangeUnitReceiverFrame {
                        stream,
                        sender_count: 1,
                        sender_id: 0,
                        backend_number: 0,
                        units: vec![ExchangeUnitPayload {
                            range,
                            payload: bytes::Bytes::from(payload),
                        }],
                        terminal_end: None,
                        backlog: None,
                    },
                )
                .unwrap();
        }
        Self {
            fixture,
            receiver,
            stream,
            state,
            end_offset,
            cte,
            driver,
        }
    }

    fn end_and_verify(mut self) {
        self.fixture
            .port
            .register_unit_demand(
                self.receiver,
                ExchangeDemandEntry {
                    stream: self.stream,
                    operation: ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
                        sequence: ExchangeUnitSequence::try_new(ROWS.len() as u64 + 1).unwrap(),
                        end_offset: self.end_offset,
                    }),
                },
            )
            .unwrap();
        assert_eq!(self.driver.process(Duration::MAX), DriverState::Finished);
        let facts = self
            .fixture
            .port
            .stream_close_facts(self.receiver, &[self.stream])
            .unwrap();
        assert_eq!(facts.len(), 1);
        assert!(matches!(
            facts[0].disposition,
            novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
        ));
        self.fixture.port.cancel(self.receiver);

        let mut reader = self
            .cte
            .reader_factory(0, ExchangeEdgeId::from_physical_ordinal(1).unwrap(), 1)
            .create(1, 0);
        reader.prepare().unwrap();
        reader.bind_runtime_state(&self.state).unwrap();
        let mut reader_driver = TestDriver::new(reader.as_mut(), &self.state);
        let batches = reader_driver.collect_until_finished().unwrap();
        assert_eq!(batches.iter().map(only_row).collect::<Vec<_>>(), ROWS);
        assert!(matches!(
            reader_driver.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
    }
}

#[test]
fn exchange_decode_and_cte_append_stay_in_the_original_turn_scope() {
    let fixture = Fixture::new();
    let authority = fixture.runtime.memory_authority().clone();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let mut exchange = ExchangeCte::new(fixture, work(&authority), {
        let observed = observed.clone();
        let authority = authority.clone();
        move |row, turn| {
            observed
                .lock()
                .unwrap()
                .push((row, turn, authority.activity_epoch()))
        }
    });
    let epoch = authority.activity_epoch();
    let quiet = authority.activity_version();

    assert_eq!(
        exchange.driver.process(Duration::MAX),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    let samples = observed.lock().unwrap();
    assert_eq!(
        samples.iter().map(|&(row, _, _)| row).collect::<Vec<_>>(),
        ROWS
    );
    assert!(
        samples
            .iter()
            .all(|&(_, turn, active)| turn == samples[0].1 && active == epoch + 1)
    );
    drop(samples);
    assert_eq!(authority.activity_epoch(), epoch + 2);
    assert_eq!(authority.activity_version(), quiet + 1);

    exchange.end_and_verify();
}

#[test]
fn a_sibling_request_gets_conservative_admission_while_the_exchange_and_cte_turn_is_active() {
    let fixture = Fixture::new();
    let authority = fixture.runtime.memory_authority().clone();
    let siblings: Vec<_> = (0..80).map(|_| work(&authority)).collect();
    let producer = work(&authority);
    let requester = work(&authority);
    let (reached, next) = mpsc::sync_channel(0);
    let (proceed, release) = mpsc::sync_channel(0);
    let mut exchange = ExchangeCte::new(fixture, producer, move |row, turn| {
        reached.send((row, turn)).unwrap();
        release.recv_timeout(EVENT_TIMEOUT).unwrap();
    });
    let epoch = authority.activity_epoch();
    let quiet = authority.activity_version();
    let first_turn =
        std::thread::scope(|scope| {
            let authority = &authority;
            scope.spawn(move || {
                let mut budget = RecordVisitBudget::new(authority.settlement_page(1).unwrap());
                let mut progress = DomainRequestProgress::default();
                let (row, turn) = next.recv_timeout(EVENT_TIMEOUT).unwrap();
                assert_eq!(row, ROWS[0]);
                assert_eq!(authority.activity_epoch(), epoch + 1);
                let mut first = RecordVisitBudget::new(MemoryAuthority::admission_visits());
                assert!(matches!(
                    authority.begin_domain_request_for_scope(
                        &requester,
                        4096,
                        &mut progress,
                        &mut first
                    ),
                    DomainRequestStep::Pending(_)
                ));
                proceed.send(()).unwrap();

                let (row, following_turn) = next.recv_timeout(EVENT_TIMEOUT).unwrap();
                assert_eq!(row, ROWS[1]);
                assert_eq!(following_turn, turn);
                assert_eq!(authority.activity_epoch(), epoch + 1);
                let before = authority.settlement_snapshot().step;
                let DomainRequestStep::Granted(domain) = authority
                    .advance_domain_request_for_scope(&requester, 4096, &mut progress, &mut budget)
                else {
                    panic!("the real page must grant conservatively while the producer is active");
                };
                assert_eq!(domain.snapshot().authorized, 4096);
                let after = authority.settlement_snapshot().step;
                assert_eq!(after.pages, before.pages + 1);
                assert!(after.record_visits - before.record_visits > 64);
                assert_eq!(after.activity_changes, before.activity_changes);
                assert_eq!(authority.activity_version(), quiet);
                assert_eq!(authority.activity_epoch(), epoch + 1);
                proceed.send(()).unwrap();

                let (row, last_turn) = next.recv_timeout(EVENT_TIMEOUT).unwrap();
                assert_eq!(row, ROWS[2]);
                assert_eq!(last_turn, turn);
                assert_eq!(authority.activity_epoch(), epoch + 1);
                proceed.send(()).unwrap();
                domain.stop_producing().unwrap();
            });
            exchange.driver.process(Duration::MAX)
        });
    assert_eq!(first_turn, DriverState::Blocked(BlockedReason::InputEmpty));
    assert_eq!(authority.activity_epoch(), epoch + 2);
    assert_eq!(authority.activity_version(), quiet + 1);
    exchange.end_and_verify();
    drop(siblings);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Admission {
    Pending,
    Accepted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AdmissionObservation {
    row: i32,
    admission: Admission,
    turn: u64,
    epoch: u64,
    settlement_pages: u64,
}

struct FundingSink {
    authority: Arc<MemoryAuthority>,
    observed: Arc<Mutex<Vec<AdmissionObservation>>>,
    request: Option<FundingRequest<NewDomainRequest>>,
    funded: bool,
}

impl FundingSink {
    fn record(&self, row: i32, admission: Admission, step: &DriverStep<'_>) {
        self.observed.lock().unwrap().push(AdmissionObservation {
            row,
            admission,
            turn: step.turn_generation().get(),
            epoch: self.authority.activity_epoch(),
            settlement_pages: self.authority.settlement_snapshot().step.pages,
        });
    }
}

impl OperatorLifecycle for FundingSink {
    fn name(&self) -> &str {
        "ACTIVITY_FIXTURE_FUNDING_SINK"
    }
}

impl StepOperator for FundingSink {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn try_push(&mut self, step: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        let row = only_row(input.original_for_test());
        if !self.funded {
            let poll = (|| {
                if self.request.is_none() {
                    self.request = Some(step.bind_funding_request(NewDomainRequest::new(4096))?);
                }
                step.poll_funding_request(self.request.as_ref().unwrap())
            })();
            match poll {
                Ok(FundingPoll::Pending(wait)) => {
                    self.record(row, Admission::Pending, step);
                    return InputResult::Deferred {
                        input,
                        next: AdmissionNext::Wait(wait),
                    };
                }
                Ok(FundingPoll::Ready(Ok(grant))) => {
                    let (domain, scope) = grant.activate(0).unwrap();
                    scope.finish();
                    domain.stop_producing().unwrap();
                    self.funded = true;
                    self.request = None;
                }
                Ok(FundingPoll::Ready(Err(cause))) => {
                    return InputResult::Rejected {
                        input,
                        failure: cause.into(),
                    };
                }
                Err(failure) => return InputResult::Rejected { input, failure },
            }
        }
        self.record(row, Admission::Accepted, step);
        InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

#[test]
fn pending_funding_splits_the_scope_without_starting_a_new_driver_turn() {
    let fixture = Fixture::new();
    let authority = fixture.runtime.memory_authority().clone();
    let task = UniqueId::new(87_101, 1);
    let original = fixture.state(task);
    let memory = QueryMemoryBinding::try_new(
        fixture.task(task).query_execution_id(),
        authority.clone(),
        work(&authority),
    )
    .unwrap();
    let state = Arc::new(
        RuntimeState::new(
            None,
            None,
            None,
            Some(task),
            Some(1),
            original.mem_tracker(),
            Some(fixture.runtime.clone()),
            original.error_state(),
        )
        .with_query_memory(Some(memory)),
    );

    let source =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    source.accept(None, single_row(ROWS[0])).unwrap();
    source.accept(None, single_row(ROWS[1])).unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let mut driver = PipelineDriver::new(
        0,
        vec![
            LocalExchangeSourceFactory::new(1, 1, source.clone()).create(1, 0),
            Box::new(FundingSink {
                authority: authority.clone(),
                observed: observed.clone(),
                request: None,
                funded: false,
            }),
        ],
        None,
        Vec::new(),
        state,
        Some((task.high(), task.low())),
    );
    let epoch = authority.activity_epoch();
    let pages = authority.settlement_snapshot().step.pages;

    assert_eq!(
        driver.process(Duration::MAX),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    assert_eq!(authority.activity_epoch(), epoch + 4);
    let first_turn = observed.lock().unwrap()[0].turn;
    assert_eq!(
        *observed.lock().unwrap(),
        [
            AdmissionObservation {
                row: ROWS[0],
                admission: Admission::Pending,
                turn: first_turn,
                epoch: epoch + 1,
                settlement_pages: pages,
            },
            AdmissionObservation {
                row: ROWS[0],
                admission: Admission::Accepted,
                turn: first_turn,
                epoch: epoch + 3,
                settlement_pages: pages + 1,
            },
            AdmissionObservation {
                row: ROWS[1],
                admission: Admission::Accepted,
                turn: first_turn,
                epoch: epoch + 3,
                settlement_pages: pages + 1,
            },
        ]
    );

    source.accept(None, single_row(ROWS[2])).unwrap();
    assert_eq!(
        driver.process(Duration::MAX),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    assert_eq!(authority.activity_epoch(), epoch + 6);
    assert_eq!(observed.lock().unwrap().len(), 4);
    assert_eq!(
        observed.lock().unwrap()[3],
        AdmissionObservation {
            row: ROWS[2],
            admission: Admission::Accepted,
            turn: first_turn + 1,
            epoch: epoch + 5,
            settlement_pages: pages + 1,
        }
    );
}
