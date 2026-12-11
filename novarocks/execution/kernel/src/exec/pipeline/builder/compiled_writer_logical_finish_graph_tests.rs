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

// Included in the existing statistics module. Reuse its original physical
// writer, exact Theta requests, compiler, recorder and independent wire oracle.
mod logical_finish_graph {
    use super::*;
    use crate::runtime::task::io::ExchangeReceiverKey;
    use novarocks_physical_plan as p;
    use novarocks_spi::connector::write_stack::RootRowKind;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const SUMMARY_EDGE: p::EdgeId = p::EdgeId::new(77);
    const SUMMARY_FINST: UniqueId = UniqueId::new(0x83, 0x03);

    /// Re-author only the physical consumer before freezing it again. Every
    /// original value, expression, call request, pool and result declaration
    /// retains its original owner; no LocalProgram is edited or reconstructed.
    fn logical_package(original: p::FragmentPackage) -> p::FragmentPackage {
        let fixture_sources =
            crate::exec::operators::family_fixture::constant_sources::Sources::new();

        let fragment = original.fragment();
        let summary_node = p::NodeId::new(
            fragment
                .nodes()
                .keys()
                .map(|id| id.get())
                .max()
                .unwrap()
                .checked_add(1)
                .unwrap(),
        );
        let source = p::SummaryColumns::write_counts(
            p::ValueId::new(901),
            p::ValueId::new(902),
            p::ValueId::new(903),
        );
        let mut builder =
            crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                fragment.id(),
                &fixture_sources,
            );
        for value in fragment.values().values() {
            builder.insert_value(value.clone()).unwrap();
        }
        let imports = source
            .values()
            .iter()
            .copied()
            .map(|source_value| {
                builder
                    .add_value(
                        ty(DataType::Int64, false),
                        p::ValueOrigin::ExchangeImport {
                            edge: SUMMARY_EDGE,
                            source_value,
                        },
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let destination = p::SummaryColumns::write_counts(imports[0], imports[1], imports[2]);
        for node in fragment.nodes().values() {
            let mut node = node.clone();
            if node.id == fragment.root() {
                let p::NodeKind::TableFinish(spec) = &mut node.kind else {
                    panic!("the original statistics consumer root is TableFinish");
                };
                spec.count_mode = p::FinishCountMode::LogicalChanges;
                spec.inputs.summaries.write_counts = Some(node.inputs.len() as u32);
                spec.summaries.write_counts = Some(destination);
                let mut inputs = node.inputs.into_vec();
                inputs.push(summary_node);
                node.inputs = inputs.into();
                let mut required = node.required_inputs.into_vec();
                required.push(property(Distribution::Singleton));
                node.required_inputs = required.into();
                // The new summary edge adds a port. Re-seal the original
                // literal declarations against the new actual node inputs.
                if let Some(unit) = node.expressions.take() {
                    assert!(unit.requests().is_empty());
                    let draft = builder.unit(node.id).unwrap();
                    for definition in unit.definitions() {
                        assert!(matches!(
                            definition.kind,
                            novarocks_expression_types::ExprKind::Constant(_)
                        ));
                        let id = draft
                            .add(
                                definition.lambda_scope,
                                definition.ty.clone(),
                                definition.kind.clone(),
                            )
                            .unwrap();
                        assert_eq!(id, definition.id);
                    }
                    for (ordinal, root) in unit.roots().iter().enumerate() {
                        let id = draft
                            .root(root.definition, root.demand, root.scope)
                            .unwrap();
                        assert_eq!(id.get() as usize, ordinal);
                    }
                }
            }
            builder.insert_node_unchecked(node).unwrap();
        }
        builder
            .add_exchange_source(
                summary_node,
                SUMMARY_EDGE,
                source
                    .values()
                    .iter()
                    .copied()
                    .zip(destination.values().iter().copied())
                    .collect(),
                destination.values().into(),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )
            .unwrap();
        for filter in fragment.runtime_filters() {
            builder.attach_runtime_filter(*filter).unwrap();
        }
        crate::exec::operators::family_fixture::seal_no_call_units(&mut builder);
        let definition = builder
            .finish_structure(
                fragment.root(),
                fragment.sink().clone(),
                fragment.dop_domain(),
                p::PlanLimits::FROZEN,
                &FixtureControl,
                fragment.stage_placement().clone(),
            )
            .unwrap();
        let (definition, sources) = definition.into_parts();
        let fragment = definition
            .with_call_requests_observed(
                fragment
                    .call_requests()
                    .entries()
                    .iter()
                    .map(|(definition, request)| (*definition, request.clone()))
                    .collect(),
                &FixtureControl,
            )
            .unwrap()
            .with_frozen_calls_observed(original.calls().clone(), &FixtureControl)
            .unwrap();
        let mut constants = original.constants().clone();
        crate::exec::operators::family_fixture::constant_sources::merge(&mut constants, &sources);
        let mut cuts = original.cuts().clone();
        let mut inbound = cuts.inbound.into_vec();
        inbound.push(p::InboundFragmentCut {
            order: p::ExchangeInputOrder::Unordered,
            edge: SUMMARY_EDGE,
            kind: p::EdgeKind::Stream,
            source_fragment: p::FragmentId::new(77),
            destination_node: summary_node,
            imports: source
                .values()
                .iter()
                .copied()
                .zip(destination.values().iter().copied())
                .map(|(source, destination)| p::CutImport {
                    source: p::CutValue {
                        value: source,
                        ty: ty(DataType::Int64, false),
                    },
                    destination,
                })
                .collect(),
            partitioning: p::EdgePartitioning {
                source: Distribution::Singleton,
                destination: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
            source_port: p::FragmentOutputPort::Summary(p::SummaryKind::WriteCounts),
            payload: p::ExchangePayloadContract::Summary(p::SummaryCut {
                source,
                destination,
            }),
            delivery: p::DeliveryRequirement::MustDrain,
        });
        cuts.inbound = inbound.into();
        p::FragmentPackage::try_new(
            p::FragmentPackageInput {
                constants,
                version: original.version(),
                fragment,

                pruning: original.pruning().clone(),
                cuts,
                result: original.result().cloned(),
                parameters: original.parameters().clone(),
                scans: original.scans().clone(),
                writes: original.writes().clone(),
                annotations: original.annotations().to_vec().into(),
                layouts: Default::default(),
            },
            admission(),
            &FixtureControl,
        )
        .expect("the independently checked logical finish package validates")
    }

    fn tiny_fixture() -> Arc<Fixture> {
        let runtime = Arc::new(
            ExecutionRuntime::new(
                ExecutionRuntimeConfig {
                    driver_threads: 1,
                    driver_time_slice: Duration::from_millis(2),
                    exchange_send_buffer_bytes: 64 * 1024 * 1024,
                    // Keep real partial/count/commit outputs in separate data frames.
                    partitioning_buffer_bytes:
                        crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                    operator_buffer_chunks: 1,
                    local_exchange_buffer_mem_limit_per_driver: 1,
                    local_exchange_max_buffered_rows: 1,
                    runtime_filter_scan_wait_time_ms_override: None,
                    runtime_filter_wait_timeout_ms_override: None,
                    sink_io_worker_threads: 1,
                    sink_io_max_blocking_threads: 1,
                },
                theta_function_set(),
                crate::runtime::execution_runtime::test_memory_authority(),
            )
            .unwrap(),
        );
        Fixture::with_runtime(runtime)
    }

    /// Read-only transport observation; actual encoding/admission is still
    /// the original DataStreamSink -> Loopback -> receiver implementation.
    struct CountUnits {
        loopback: LoopbackTransmitter,
        data: Arc<AtomicUsize>,
    }
    impl ExchangeFrameTransmitter for CountUnits {
        fn exchange_delivery_fits(
            &self,
            request: crate::runtime::task::io::exchange_unit::ExchangeDeliverySizing<'_>,
        ) -> bool {
            self.loopback.exchange_delivery_fits(request)
        }
        fn exchange_backlog_fits(
            &self,
            stream: novarocks_execution_types::ExchangeStreamIdentity,
            backlog: &crate::runtime::task::io::exchange_unit::ExchangeBacklog,
        ) -> bool {
            self.loopback.exchange_backlog_fits(stream, backlog)
        }
        fn deliver_unit(
            &self,
            frame: crate::runtime::task::io::exchange_unit::ExchangeUnitFrame,
            stop: tokio_util::sync::CancellationToken,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            done: crate::runtime::task::io::exchange_unit::ExchangeDeliveryCallback,
        ) {
            let units = frame.receiver.units.len();
            self.loopback.deliver_unit(frame, stop, activity, done);
            self.data.fetch_add(units, Ordering::Relaxed);
        }
        fn register_unit_demands(
            &self,
            destination: RuntimeEndpoint,
            entries: Vec<crate::runtime::task::io::exchange_unit::ExchangeDemandEntry>,
            stop: tokio_util::sync::CancellationToken,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            done: crate::runtime::task::io::exchange_unit::ExchangeDemandCallback,
        ) {
            self.loopback
                .register_unit_demands(destination, entries, stop, activity, done)
        }
        fn watch_unit_facts(
            &self,
            destination: RuntimeEndpoint,
            stream: novarocks_execution_types::ExchangeStreamIdentity,
            wake: crate::runtime::task::io::exchange_unit::ExchangeGrantWake,
        ) -> Result<(), novarocks_failure_types::FailureFact> {
            self.loopback.watch_unit_facts(destination, stream, wake)
        }
        fn forget_unit_facts(&self, stream: novarocks_execution_types::ExchangeStreamIdentity) {
            self.loopback.forget_unit_facts(stream)
        }
        fn schedule_unit_retry(
            &self,
            delay: Duration,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            task: Box<dyn FnOnce() + Send + 'static>,
        ) -> Result<(), novarocks_failure_types::FailureFact> {
            self.loopback.schedule_unit_retry(delay, activity, task)
        }
    }

    fn graph_case(writer_dop: usize, finish_dop: usize, summary_first: bool) {
        let rows = [(1, Some("a")), (2, None), (2, Some("b"))];
        let compiled =
            compiled_with_finish_package(0, &rows, writer_dop, finish_dop, logical_package);
        let (_, summary_input) = compiled
            .finish
            .exchange_inputs()
            .iter()
            .find(|(_, input)| {
                input.role
                    == novarocks_local_program::ProgramOutputRole::Summary(
                        novarocks_result_types::SummaryKind::WriteCounts,
                    )
            })
            .unwrap();
        let summary_node = i32::try_from(summary_input.receiver_node).unwrap();
        assert_eq!(compiled.finish.exchange_inputs().len(), 2);
        assert_eq!(
            summary_input.delivery,
            novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
        );
        let summary_layout = &summary_input.wire_layout;
        let fixture = tiny_fixture();
        let port = fixture.port.clone();
        let creation = fixture.creation(FINISH_FINST);
        let CompiledExchangeReceivers {
            registrations,
            bindings,
        } = materialize_compiled_exchange_receivers(
            &compiled.finish,
            FINISH_FINST,
            &ExchangeInputAssignments::new(BTreeMap::from([
                (
                    FragmentNodeId::new(i32::try_from(compiled.receiver.get()).unwrap()),
                    ExchangeInputAssignment::new(NonZeroUsize::MIN),
                ),
                (
                    FragmentNodeId::new(summary_node),
                    ExchangeInputAssignment::new(NonZeroUsize::MIN),
                ),
            ])),
            Arc::clone(&port),
            Some(&creation),
        )
        .unwrap();
        for registration in registrations {
            let key = registration.key;
            port.register(registration).unwrap();
            fixture.bind(
                key,
                &[if key.node_id == summary_node {
                    SUMMARY_FINST
                } else {
                    WRITER_FINST
                }],
            );
        }
        let summary_key = ExchangeReceiverKey {
            task_key: FINISH_FINST,
            node_id: summary_node,
        };
        let writer_key = ExchangeReceiverKey {
            task_key: FINISH_FINST,
            node_id: i32::try_from(compiled.receiver.get()).unwrap(),
        };
        let summary_stream = fixture.stream(SUMMARY_FINST, FINISH_FINST, summary_node, 0);
        let writer_stream = fixture.stream(WRITER_FINST, FINISH_FINST, writer_key.node_id, 0);
        let baseline = fixture.state(WRITER_FINST);
        let state = Arc::new(RuntimeState::new(
            Some(crate::runtime::query_options::QueryOptions {
                query_max_run_time_ms: Some(5_000),
                ..Default::default()
            }),
            None,
            None,
            Some(WRITER_FINST),
            None,
            baseline.mem_tracker(),
            Some(fixture.runtime.clone()),
            baseline.error_state().clone(),
        ));
        let recorded = Arc::new(Mutex::new(Recorded::default()));
        let data_units = Arc::new(AtomicUsize::new(0));
        let writer_sink = fixture
            .sink(
                &compiled.writer,
                &TaskSinkAssignment::StreamDestinations {
                    destinations: vec![
                        TaskDestination::new(
                            FINISH_FINST,
                            RuntimeEndpoint::new("127.0.0.1", 9030).unwrap(),
                            WRITER_FINST,
                            0,
                            1,
                        )
                        .unwrap(),
                    ],
                    sender_id: None,
                },
                WRITER_FINST,
                Arc::new(CountUnits {
                    loopback: LoopbackTransmitter {
                        unit: fixture.transport.clone(),
                    },
                    data: Arc::clone(&data_units),
                }),
                None,
                None,
            )
            .unwrap();
        let writer = prepare_compiled_program_pipeline_execution_with_profiler(
            Arc::clone(&compiled.writer),
            writer_sink,
            ExchangeBindings::default(),
            crate::exec::pipeline::binding::ScanBindings::default(),
            writer_bindings(&compiled.writer, &recorded),
            Some((WRITER_FINST.high(), WRITER_FINST.low())),
            None,
            writer_dop as i32,
            Arc::clone(&state),
            Arc::new(NoopTaskEventSink),
        )
        .unwrap()
        .start();
        writer
            .join()
            .expect("the real provider writer and statistics outputs complete");
        assert!(writer.stopped_fact().is_some());
        assert!(
            data_units.load(Ordering::Relaxed) >= 3,
            "the real aggregate partial must precede separate count and commit Units"
        );
        assert_eq!(
            recorded
                .lock()
                .unwrap()
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            3
        );
        assert!(matches!(
            port.stream_close_facts(writer_key, &[writer_stream])
                .unwrap()[0]
                .disposition,
            novarocks_execution_types::ExchangeCloseDisposition::Withdrawn
        ));

        let summary_creation = fixture.creation(SUMMARY_FINST);
        let summary_schema = summary_creation
            .create_compiled_chunk_schema(summary_layout)
            .unwrap();
        let summary_recipe = crate::runtime::exchange::online_unit::prepare_recipe(
            &summary_schema,
            &[],
            summary_creation.as_ref(),
        )
        .unwrap();
        let summary_control =
            crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
                fixture.state(SUMMARY_FINST).error_state(),
            );
        let send_summary = || {
            let counts = novarocks_local_program::LogicalChangeCounts::try_new(2, 3, 4).unwrap();
            let chunk = crate::exec::operators::logical_change_summary::summary_chunk(
                novarocks_result_types::SummaryValue::WriteCounts(counts),
                &summary_schema,
                summary_creation.as_ref(),
            )
            .unwrap();
            let payload = crate::runtime::exchange::online_unit::encode(
                &summary_recipe,
                &chunk,
                summary_creation.as_ref(),
                &summary_control,
            )
            .unwrap();
            use crate::runtime::task::io::exchange_unit::{
                ExchangeBacklog, ExchangeDemandEntry, ExchangeDemandOperation,
                ExchangeUnitReceiverFrame, ExchangeUnitSequence,
            };
            let wire_bytes = payload.len() as u64;
            port.register_unit_demand(
                summary_key,
                ExchangeDemandEntry {
                    stream: summary_stream,
                    operation: ExchangeDemandOperation::Register(ExchangeBacklog {
                        next_sequence: ExchangeUnitSequence::FIRST,
                        start_offset: 0,
                        pending_wire_bytes: wire_bytes,
                        head_wire_bytes: wire_bytes,
                        following_wire_lengths: Vec::new(),
                    }),
                },
            )
            .unwrap();
            port.receive_unit(
                summary_key,
                ExchangeUnitReceiverFrame::test_single_unit(
                    summary_stream,
                    1,
                    1,
                    0,
                    bytes::Bytes::from(payload),
                    true,
                ),
            )
            .unwrap();
        };
        if summary_first {
            send_summary();
        }
        let mut finish_bindings = CompiledWriterBindings::default();
        finish_bindings
            .bind_finish(
                root_of(&compiled.finish),
                TableFinishRuntimeBinding::new(Arc::new(AcceptCarriers))
                    .with_summary(
                        novarocks_result_types::SummaryKind::WriteCounts,
                        summary_node,
                        Arc::from([summary_stream.source()]),
                    )
                    .unwrap(),
            )
            .unwrap();
        let output = ResultSinkBuffer::new();
        let finish_original = fixture.state(FINISH_FINST);
        let finish_state = Arc::new(RuntimeState::new(
            Some(crate::runtime::query_options::QueryOptions {
                query_max_run_time_ms: Some(5_000),
                ..Default::default()
            }),
            None,
            None,
            Some(FINISH_FINST),
            None,
            finish_original.mem_tracker(),
            Some(fixture.runtime.clone()),
            finish_original.error_state().clone(),
        ));
        let prepared = prepare_compiled_program_pipeline_execution_with_profiler(
            Arc::clone(&compiled.finish),
            Box::new(ResultSinkFactory::new(output.clone())),
            bindings,
            crate::exec::pipeline::binding::ScanBindings::default(),
            finish_bindings,
            Some((FINISH_FINST.high(), FINISH_FINST.low())),
            None,
            finish_dop as i32,
            finish_state,
            Arc::new(NoopTaskEventSink),
        )
        .unwrap();
        assert_eq!(
            prepared.driver_count(),
            finish_dop + 1,
            "writer ExchangeSource drivers plus the one logical finish; no second summary ExchangeSource pipeline"
        );
        assert_eq!(prepared.submitted_driver_count(), 0);
        let running = prepared.start();
        assert_eq!(running.submitted_driver_count(), finish_dop + 1);
        std::thread::scope(|scope| {
            let sender = scope.spawn(|| {
                if !summary_first {
                    let deadline = Instant::now() + Duration::from_secs(5);
                    loop {
                        if matches!(port.stream_close_facts(writer_key, &[writer_stream]).unwrap()[0].disposition,
                            novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }) {
                            break;
                        }
                        assert!(Instant::now() < deadline,
                            "writer input must drain under its tiny runtime waterline before summary exists");
                        std::thread::yield_now();
                    }
                    send_summary();
                }
            });
            running
                .join()
                .expect("the original batch fairly consumes both finish inputs");
            sender.join().unwrap();
        });
        assert!(running.stopped_fact().is_some());
        for (key, stream) in [(writer_key, writer_stream), (summary_key, summary_stream)] {
            assert!(
                matches!(
                    port.stream_close_facts(key, &[stream]).unwrap()[0].disposition,
                    novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
                ),
                "only the actual input owners author normal consumption"
            );
        }
        let chunks = output.take_chunks();
        let mut counts = Vec::new();
        let mut prepared_fragments = 0;
        for chunk in &chunks {
            let kind = chunk.columns()[0]
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            let count = chunk.columns()[2]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..chunk.len() {
                if kind.value(row) == RootRowKind::RowCount.to_wire() {
                    counts.push(count.value(row));
                }
                if kind.value(row) == RootRowKind::PreparedFragment.to_wire() {
                    prepared_fragments += 1;
                }
            }
        }
        assert_eq!(
            counts,
            [9],
            "semantic 2+3+4 is independent of the real writer's three rows"
        );
        assert_eq!(prepared_fragments, 1);
        let artifacts = bodies(&chunks);
        assert_eq!(artifacts.len(), 2);
        assert_eq!(estimate_compact_theta(&artifacts[0].2).unwrap(), 2.0);
        assert_eq!(estimate_compact_theta(&artifacts[1].2).unwrap(), 2.0);
        drop(running);
        drop(writer);
        port.remove(writer_key);
        port.remove(summary_key);
    }

    #[test]
    fn compiled_logical_finish_graph_consumes_early_real_statistics_before_summary() {
        for (writer_dop, finish_dop) in [(1, 1), (1, 4), (4, 1)] {
            graph_case(writer_dop, finish_dop, false);
        }
    }

    #[test]
    fn compiled_logical_finish_graph_accepts_summary_first_without_skipping_real_writer_results() {
        graph_case(1, 4, true);
    }
}
