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

//! Ordered and membership coexistence under the original checked component
//! rebuild author. This is NOT physical-compiler mixed-route, Worker feedback
//! or distributed qualification. The real source, key evaluators and creators
//! execute; local artifacts only declare literal batch membership.
use super::*;
use crate::exec::operators::runtime_filter::CompiledRuntimeFilterConsumers;

struct NumericQuery(Mutex<Vec<i64>>);
impl RuntimeFilterArtifactQuery for NumericQuery {
    fn data_type(&self) -> &DataType {
        &DataType::Int64
    }

    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(false)
    }
    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("uncontrolled membership existence port")
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("uncontrolled membership range port")
    }
}
impl crate::runtime_filter::MembershipBatchQuery for NumericQuery {
    fn probe(
        &self,
        values: crate::runtime_filter::MembershipValuesRef<'_>,
        hits: &mut [u64],
        control: Option<&dyn crate::runtime_filter::KernelEvaluationControl>,
    ) -> Result<(), crate::runtime_filter::RuntimeFilterControlledQueryError> {
        let crate::runtime_filter::MembershipValuesRef::Int64(keys) = values else {
            panic!("unexpected membership carrier")
        };
        control
            .expect("controlled membership")
            .checkpoint(keys.len() as u32)?;
        self.0.lock().unwrap().extend_from_slice(keys);
        hits.fill(0);
        for (i, key) in keys.iter().enumerate() {
            if matches!(*key, 7 | 1) {
                hits[i / 64] |= 1 << (i % 64);
            }
        }
        Ok(())
    }
}

// The public subscription with one explicit publication. It authors no row or
// matching computation.
struct Publication {
    snapshot: Mutex<Option<Arc<rf::RuntimeFilterSnapshot>>>,
    polls: AtomicUsize,
}
impl Publication {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            snapshot: Mutex::new(None),
            polls: AtomicUsize::new(0),
        })
    }
    fn publish(&self, snapshot: Arc<rf::RuntimeFilterSnapshot>) {
        let previous = self.snapshot.lock().unwrap().replace(snapshot);
        assert!(previous.is_none(), "one explicit publication");
    }
}
impl rf::RuntimeFilterSubscription for Publication {
    fn snapshot(&self) -> Option<Arc<rf::RuntimeFilterSnapshot>> {
        self.snapshot.lock().unwrap().clone()
    }
    fn poll_after(&self, observed: Option<rf::LogicalVersion>) -> rf::LivePollOutcome {
        assert!(observed.is_none(), "a settled set is not polled again");
        self.polls.fetch_add(1, Ordering::SeqCst);
        match self.snapshot() {
            Some(snapshot) => rf::LivePollOutcome::Updated {
                snapshot,
                terminal: Some(rf::LiveTerminal::Completed),
            },
            None => rf::LivePollOutcome::Idle {
                latest_version: None,
                terminal: None,
            },
        }
    }
}
struct MixedSession {
    ordered: Arc<ScanSession>,
    membership: rf::RuntimeFilterConsumerContract,
    publication: Arc<Publication>,
    requests: Mutex<Vec<rf::RuntimeFilterSubscriptionRequest>>,
}
impl rf::RuntimeFilterSession for MixedSession {
    fn open_producer(
        &self,
        _: rf::RuntimeFilterProducerOpenRequest,
    ) -> Result<
        rf::RuntimeFilterBindOutcome<rf::SharedRuntimeFilterProducer>,
        rf::RuntimeFilterContractViolation,
    > {
        panic!("source-only component has no producer calls")
    }
    fn subscribe(
        &self,
        request: rf::RuntimeFilterSubscriptionRequest,
    ) -> Result<
        rf::RuntimeFilterBindOutcome<rf::SharedRuntimeFilterSubscription>,
        rf::RuntimeFilterContractViolation,
    > {
        self.requests.lock().unwrap().push(request.clone());
        if request.contract().binding_id() == self.membership.binding_id() {
            assert_eq!(
                request.contract(),
                &self.membership,
                "the complete declared membership contract is preserved"
            );
            Ok(rf::RuntimeFilterBindOutcome::Bound(
                self.publication.clone(),
            ))
        } else {
            rf::RuntimeFilterSession::subscribe(self.ordered.as_ref(), request)
        }
    }
}

#[test]
fn compiled_ordered_source_checked_component_membership_keeps_full_ordinal_and_limit_order() {
    let mut fixture = ordered::ordered_fixture();
    let (program, scan, membership) =
        crate::exec::pipeline::builder::ordered_scan_with_numeric_membership_fixture(
            &fixture.program,
        )
        .unwrap();
    fixture.program = program;
    let mut consumer = Consumer::with_fixture(Bind::Live, fixture);
    let ordered_query = LiteralQuery::new();
    consumer.script([rf::LivePollOutcome::Updated {
        snapshot: consumer.snapshot(1, ordered_query.clone()),
        terminal: Some(rf::LiveTerminal::Completed),
    }]);
    let publication = Publication::new();
    let mixed = Arc::new(MixedSession {
        ordered: consumer.session.clone(),
        membership: membership.clone(),
        publication: publication.clone(),
        requests: Mutex::new(vec![]),
    });
    consumer.state = consumer
        .state
        .clone()
        .with_runtime_filter_session(Some(mixed.clone()));
    let (ordered_root, membership_root) =
        match consumer.fixture.program.graph().nodes()[scan.index()].kind() {
            novarocks_local_program::ProgramNodeKind::Scan {
                runtime_filters, ..
            } => (runtime_filters[0].expr_id, runtime_filters[1].expr_id),
            _ => panic!("the actual mixed consumer belongs to Scan"),
        };
    // Reindexing this membership root to zero would read the real Utf8 order
    // key. The original FVT guard must reject that mistake, not reinterpret it.
    let wrong = CompiledRuntimeFilterConsumers::try_new(
        "Scan",
        consumer.fixture.program.clone(),
        scan,
        vec![(ordered_root, membership.clone())],
        consumer.state.error_state(),
    )
    .err()
    .expect("a Utf8 root is not the declared Int64 membership key");
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(&wrong).class(),
        novarocks_failure_types::FailureClass::Invariant
    );
    assert!(
        wrong.detail().contains("not its membership type Int64"),
        "{wrong}"
    );
    let members = Arc::new(
        CompiledRuntimeFilterConsumers::try_new(
            "Scan",
            consumer.fixture.program.clone(),
            scan,
            vec![(membership_root, membership.clone())],
            consumer.state.error_state(),
        )
        .unwrap(),
    );
    let source = Arc::new(Source {
        pages: Pages::new(),
        claims: AtomicUsize::new(0),
        construction: consumer._creation.clone(),
    });
    let factory = StreamScanSourceOperatorFactory::new_compiled_ordered(
        7,
        Arc::new(BoundOp(source.clone())),
        Some(members.clone()),
        consumer._factory.clone(),
        None,
        Some(1),
        consumer._host.clone(),
        consumer._control.clone(),
    );
    let mut operator = factory.create(1, 0);
    let turn = DriverTurn::new(std::num::NonZeroU64::MIN);
    let (connector, observation) = turn.connector_binding();
    operator.bind_connector_turn(connector, observation);

    operator.set_construction_factory(consumer._creation.clone());
    operator.set_task_event_sink(consumer.effects.clone());
    operator.prepare().unwrap();

    let runtime_error = consumer.state.error_state();
    let mut case = SourceCase {
        consumer,
        source,
        _factory: factory,
        operator: OperatorInstance::new(0, operator, runtime_error),
        turn,
        exit: ExitProbe::new(),
        exiting: false,
    };
    case.push_original();
    let ticket = case.source.pages.exit.hold();
    case.bind();
    assert_eq!(
        case.source.claims.load(Ordering::SeqCst),
        0,
        "binding both filter owners claims no stream"
    );
    assert_eq!(publication.polls.load(Ordering::SeqCst), 0);
    assert_eq!(ordered_query.calls.load(Ordering::SeqCst), 0);
    assert!(
        case.consumer
            .session
            .cursor
            .observed
            .lock()
            .unwrap()
            .is_empty()
    );
    assert!(case.consumer.effects.0.lock().unwrap().is_empty());
    let requests = mixed.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].contract(), &membership);
    drop(requests);
    let ordered_requests = case.consumer.session.requests.lock().unwrap();
    assert_eq!(ordered_requests.len(), 1);
    assert_eq!(
        ordered_requests[0].contract(),
        &case.consumer.session.expected
    );
    drop(ordered_requests);
    let numeric = Arc::new(NumericQuery(Mutex::new(Vec::new())));
    let rf::RuntimeFilterExecutionContract::Membership(schema) = membership.contract() else {
        unreachable!()
    };
    publication.publish(Arc::new(rf::RuntimeFilterSnapshot::new(
        membership.binding_id(),
        rf::LogicalVersion::FIRST,
        schema.digest(),
        crate::runtime_filter::RuntimeFilterQuery::Membership(numeric.clone()),
    )));
    let original = Arc::downgrade(&case.consumer.fixture.input.columns()[0]);
    let authority = case
        .consumer
        .fixture
        .input
        .source_authority()
        .owner_identity();
    let mut output = case.pull().unwrap().unwrap();
    assert_eq!(publication.polls.load(Ordering::SeqCst), 1);
    assert_eq!(ordered_query.calls.load(Ordering::SeqCst), 8);
    assert_eq!(
        *numeric.0.lock().unwrap(),
        [10, 7, 2, 1],
        "membership sees only actual ordered-filter survivors"
    );
    assert_eq!(output.len(), 1);
    assert!(output.columns()[0].is_null(0));
    assert_eq!(
        output.columns()[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        7
    );
    assert_eq!(output.source_authority().owner_identity(), authority);
    assert!(output.take_memory_lease().is_none());
    let effects = case.consumer.effects.0.lock().unwrap();
    assert_eq!(effects.len(), 2);
    assert_eq!(
        (
            effects[0].binding_id(),
            effects[0].input_rows(),
            effects[0].output_rows()
        ),
        (case.consumer.session.expected.binding_id(), 8, 4)
    );
    assert_eq!(
        (
            effects[1].binding_id(),
            effects[1].input_rows(),
            effects[1].output_rows()
        ),
        (membership.binding_id(), 4, 2)
    );
    drop(effects);
    assert_eq!(case.source.claims.load(Ordering::SeqCst), 1);
    assert_eq!(
        case.source.pages.closes.load(Ordering::SeqCst),
        1,
        "LIMIT closes the actual stream after both filters"
    );
    assert!(case.source.pages.exit.is_requested());
    assert!(case.operator.is_finished());
    case.begin_exit(ExitReason::Finished);
    case.exit_waits_for(ticket);
    assert!(case.source.pages.exit.is_exited());
    let data = output.columns()[1].to_data();
    let last = data.buffers()[0].clone();
    assert!(
        !last.is_empty(),
        "the final numeric values Buffer is real nonzero stock"
    );
    drop(data);
    drop(output);
    let tracker = case.consumer.tracker.clone();
    drop(case);
    drop(members);
    drop(mixed);
    drop(publication);
    assert!(original.upgrade().is_some());
    assert!(tracker.current() > 0);
    std::thread::spawn(move || {
        drop(last);
        assert!(original.upgrade().is_none());
    })
    .join()
    .unwrap();
    assert_eq!(tracker.current(), 0);
}
