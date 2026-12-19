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

//! Drive the real Parquet future by hand at batch boundaries so a test can
//! drop one endpoint or the last reader without timing assumptions.

use super::*;
use novarocks_connector_api::connector::{
    ConnectorReservationBackend, ConnectorResourceCheckpoint, ConnectorResourceClass,
    ConnectorResourceLedger,
};

#[derive(Default)]
pub(super) struct FixtureLedger {
    calls: AtomicUsize,
    fail: AtomicUsize,
    bytes: AtomicUsize,
}

impl ConnectorResourceLedger for FixtureLedger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(0))
    }
    fn try_reserve(
        &self,
        _: ConnectorResourceClass,
        _: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        unreachable!()
    }
    fn allocate_required(
        &self,
        layout: std::alloc::Layout,
        step: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        let request = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        if request == self.fail.load(Ordering::Relaxed) || !step() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "Injected block refusal",
            ));
        }
        self.bytes.fetch_add(layout.size(), Ordering::Relaxed);
        Ok(())
    }
    unsafe fn release_required(&self, layout: std::alloc::Layout, release: &mut dyn FnMut()) {
        release();
        self.bytes.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

fn file(fixture: &Fixture, name: &str, values: &[i64]) -> IcebergDeleteFile {
    let path = fixture.path(name);
    write_equality_delete_parquet(&path, 1, "id", values);
    DeleteBuilder::equality(&path, 9, vec![1]).build()
}

type Open<'a> = BoxFuture<'a, Result<SplitDeleteFilter, ConnectorError>>;
fn open<'a>(
    manager: &'a DeleteManager,
    split: &'a IcebergSplit,
    context: &'a FileReadContext,
    mode: DeleteEvaluationMode,
) -> Open<'a> {
    async move {
        let mut sizing = crate::file_reader::default_parquet_reader_sizing();
        sizing.max_read_rows = std::num::NonZeroUsize::new(1).unwrap();
        let bindings = match &mode {
            DeleteEvaluationMode::ExcludeDeleted => {
                DeleteDomainBindings::Single(split.read_domain().clone())
            }
            DeleteEvaluationMode::VisibleDifference { from, to } => DeleteDomainBindings::Window {
                from: from.read_domain.clone(),
                to: to.read_domain.clone(),
            },
        };
        manager
            .open_split_sized(
                split,
                &table_schema(),
                &bindings,
                mode,
                sizing,
                context,
                None,
            )
            .await
    }
    .boxed()
}

fn ordinary<'a>(manager: &'a DeleteManager, split: &'a IcebergSplit) -> Open<'a> {
    open(
        manager,
        split,
        &manager.context,
        DeleteEvaluationMode::ExcludeDeleted,
    )
}

async fn until(future: &mut Open<'_>, done: impl Fn() -> bool) {
    std::future::poll_fn(|cx| {
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "dependent split was delivered too early"
        );
        if done() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await
}

fn mask(filter: SplitDeleteFilter) -> Vec<bool> {
    keeps(
        &filter
            .evaluate(
                &data_batch(&[1, 2, 3], &["x", "x", "x"]),
                &positions(&[0, 1, 2]),
            )
            .unwrap(),
    )
}

#[test]
fn a_shared_read_can_lose_its_first_driver_or_all_drivers() {
    for abandon in [false, true] {
        let f = Fixture::new();
        let m = &f.manager;
        let split = split_of(DATA_FILE, Some(1), vec![file(&f, "e.parquet", &[1, 2])]);
        let other = split_of(OTHER_DATA_FILE, Some(10), vec![]);
        f._runtime.block_on(async {
            let mut a = ordinary(m, &split);
            until(&mut a, || m.diagnostics().unwrap().keys == 1).await;
            assert_eq!(m.loaded_artifacts().unwrap(), 0);
            assert_eq!(mask(ordinary(m, &other).await.unwrap()), [true, true, true]);
            let mut b = ordinary(m, &split);
            until(&mut b, || m.counters.reused.load(Ordering::Relaxed) != 0).await;
            drop(a);
            if abandon {
                drop(b);
                b = ordinary(m, &split);
            }
            assert_eq!(mask(b.await.unwrap()), [false, false, true]);
            assert_eq!(
                mask(ordinary(m, &split).await.unwrap()),
                [false, false, true]
            );
        });
        let d = m.diagnostics().unwrap();
        assert_eq!(
            (
                d.physical_load_attempts,
                d.physical_loads,
                d.completed_applications,
                d.keys
            ),
            (1 + usize::from(abandon), 1, 1, 2)
        );
        assert!(d.reused_applications >= 2);
    }
}

#[test]
fn window_only_the_still_demanded_endpoint_completes() {
    let f = Fixture::new();
    let m = &f.manager;
    let pause = Arc::new(tokio::sync::Notify::new());
    *m.counters.pause_after_batch.lock().unwrap() = Some(pause.clone());
    let delete = file(&f, "window.parquet", &[1, 2, 3]);
    let split = split_of(DATA_FILE, Some(1), vec![]);
    let window = |from: bool| DeleteEvaluationMode::VisibleDifference {
        from: EndpointDeleteClosure {
            read_domain: domain(1),
            deletes: if from { vec![delete.clone()] } else { vec![] }.into(),
        },
        to: EndpointDeleteClosure {
            read_domain: domain(2),
            deletes: vec![delete.clone()].into(),
        },
    };
    f._runtime.block_on(async {
        let mut a = open(m, &split, &m.context, window(true));
        until(&mut a, || m.diagnostics().unwrap().keys == 2).await;
        let mut b = open(m, &split, &m.context, window(false));
        until(&mut b, || m.counters.reused.load(Ordering::Relaxed) > 0).await;
        assert_eq!(m.diagnostics().unwrap().keys, 2);
        assert_eq!(m.diagnostics().unwrap().completed_applications, 0);
        drop(a);
        pause.notify_one();
        assert_eq!(mask(b.await.unwrap()), [true, true, true]);
        let d = m.diagnostics().unwrap();
        assert_eq!((d.physical_loads, d.completed_applications), (1, 1));
        assert_eq!(
            mask(open(m, &split, &m.context, window(true)).await.unwrap()),
            [false, false, false]
        );
        let d = m.diagnostics().unwrap();
        assert_eq!((d.physical_loads, d.completed_applications), (2, 2));
    });
}

#[test]
fn two_files_are_opened_sequentially_and_warm_replays_never_reload() {
    let f = Fixture::new();
    let m = &f.manager;
    let one = file(&f, "first.parquet", &[1, 1]);
    let two = file(&f, "second.parquet", &[2, 2]);
    let both = split_of(DATA_FILE, Some(1), vec![one.clone(), two.clone()]);
    f._runtime.block_on(async {
        let mut request = ordinary(m, &both);
        until(&mut request, || m.diagnostics().unwrap().keys == 1).await;
        assert_eq!(m.diagnostics().unwrap().physical_load_attempts, 1);
        assert_eq!(mask(request.await.unwrap()), [false, false, true]);
        for item in [&one, &two, &one, &two] {
            let split = split_of(DATA_FILE, Some(1), vec![item.clone()]);
            assert_eq!(
                mask(ordinary(m, &split).await.unwrap())
                    .iter()
                    .filter(|v| !**v)
                    .count(),
                2
            );
        }
    });
    assert_eq!(m.loaded_artifacts().unwrap(), 2);
}

#[test]
fn stop_during_a_batch_or_before_hot_lookup_is_not_a_cached_file_error() {
    let f = Fixture::new();
    let m = &f.manager;
    let split = split_of(DATA_FILE, Some(1), vec![file(&f, "e.parquet", &[1, 2])]);
    f._runtime.block_on(async {
        let mut demand = m.context.clone();
        demand.cancellation = m.context.cancellation.child();
        let mut a = open(m, &split, &demand, DeleteEvaluationMode::ExcludeDeleted);
        until(&mut a, || m.diagnostics().unwrap().keys == 1).await;
        demand.cancellation.cancel();
        assert!(a.await.is_err());
        assert_eq!(
            mask(ordinary(m, &split).await.unwrap()),
            [false, false, true]
        );
        demand.cancellation = m.context.cancellation.child();
        demand.turn = Some(Arc::new(|| Some(tokio::task::yield_now().boxed())));
        let mut hot = open(m, &split, &demand, DeleteEvaluationMode::ExcludeDeleted);
        assert!(hot.as_mut().now_or_never().is_none());
        demand.cancellation.cancel();
        assert!(hot.await.is_err());
        demand.deadline = Some(Instant::now());
        demand.cancellation = m.context.cancellation.child();
        assert!(
            open(m, &split, &demand, DeleteEvaluationMode::ExcludeDeleted)
                .await
                .is_err()
        );
        assert_eq!(
            mask(ordinary(m, &split).await.unwrap()),
            [false, false, true]
        );
    });
    assert_eq!(m.diagnostics().unwrap().physical_load_attempts, 2);
}

#[test]
fn busy_first_group_does_not_hold_up_the_next_open_or_hide_failure() {
    for missing in [false, true] {
        let mut f = Fixture::new();
        let pause = Arc::new(tokio::sync::Notify::new());
        Arc::get_mut(&mut f.manager.counters)
            .unwrap()
            .pause_first_read = Some(pause.clone());
        let m = &f.manager;
        let first = file(&f, "busy.parquet", &[1]);
        let second = file(&f, "next.parquet", &[2]);
        if missing {
            fs::remove_file(f.path("next.parquet")).unwrap();
        }
        let one = split_of(DATA_FILE, Some(1), vec![first.clone()]);
        let both = split_of(OTHER_DATA_FILE, Some(1), vec![first, second]);
        f._runtime.block_on(async {
            let mut a = ordinary(m, &one);
            until(&mut a, || m.counters.attempted.load(Ordering::Relaxed) == 1).await;
            let mut b = ordinary(m, &both);
            if missing {
                assert_eq!(b.await.unwrap_err().kind(), ConnectorErrorKind::NotFound);
                assert_eq!(m.loaded_artifacts().unwrap(), 0);
                drop(a);
            } else {
                until(&mut b, || m.loaded_artifacts().unwrap() == 1).await;
                assert_eq!(m.diagnostics().unwrap().completed_applications, 1);
                drop(a);
                pause.notify_one();
                assert_eq!(mask(b.await.unwrap()), [false, false, true]);
            }
        });
        assert_eq!(m.diagnostics().unwrap().physical_load_attempts, 2);
    }
}

#[test]
fn a_second_row_group_decode_error_keeps_the_first_prefix_unpublished() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let f = Fixture::new();
    let path = f.path("damaged.parquet");
    let schema = Arc::new(ArrowSchema::new(vec![identified("id", DataType::Int64, 1)]));
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&path).unwrap(), schema.clone(), None).unwrap();
    for id in [1, 2] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![id as i64]))],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&path).unwrap()).unwrap();
    let (offset, length) = builder.metadata().row_group(1).column(0).byte_range();
    let mut bytes = fs::read(&path).unwrap();
    bytes[offset as usize..(offset + length) as usize].fill(0);
    fs::write(&path, bytes).unwrap();
    let split = split_of(
        DATA_FILE,
        Some(1),
        vec![DeleteBuilder::equality(&path, 9, vec![1]).build()],
    );
    for _ in 0..2 {
        assert!(f._runtime.block_on(ordinary(&f.manager, &split)).is_err());
    }
    let d = f.manager.diagnostics().unwrap();
    assert_eq!(
        (
            d.keys,
            d.completed_applications,
            d.physical_loads,
            d.physical_load_attempts
        ),
        (1, 0, 0, 1)
    );
}

#[test]
fn last_batch_growth_failure_preserves_previous_keys_and_does_not_publish_success() {
    let mut f = Fixture::new();
    let ledger = Arc::new(FixtureLedger::default());
    f.manager.resources = Some(ConnectorExecutionResources::from_admitted_ledger(
        ledger.clone(),
    ));
    let split = split_of(DATA_FILE, Some(1), vec![file(&f, "last.parquet", &[1, 2])]);
    f._runtime.block_on(async {
        let mut a = ordinary(&f.manager, &split);
        until(&mut a, || f.manager.diagnostics().unwrap().keys == 1).await;
        ledger
            .fail
            .store(ledger.calls.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
        let error = a.await.unwrap_err();
        assert!(
            error.to_string().contains("Injected block refusal"),
            "{error}"
        );
    });
    let d = f.manager.diagnostics().unwrap();
    assert_eq!((d.keys, d.completed_applications), (1, 0));
    drop(f);
    assert_eq!(ledger.bytes.load(Ordering::Relaxed), 0);
}

#[test]
fn one_endpoint_refusal_does_not_publish_failure_for_the_other_endpoint() {
    let mut f = Fixture::new();
    let ledger = Arc::new(FixtureLedger::default());
    ledger.fail.store(1, Ordering::Relaxed);
    f.manager.resources = Some(ConnectorExecutionResources::from_admitted_ledger(ledger));
    let m = &f.manager;
    let delete = file(&f, "window.parquet", &[1, 2, 3]);
    let split = split_of(DATA_FILE, Some(1), vec![]);
    let window = |from: bool| DeleteEvaluationMode::VisibleDifference {
        from: EndpointDeleteClosure {
            read_domain: domain(1),
            deletes: if from { vec![delete.clone()] } else { vec![] }.into(),
        },
        to: EndpointDeleteClosure {
            read_domain: domain(2),
            deletes: vec![delete.clone()].into(),
        },
    };
    f._runtime.block_on(async {
        let mut a = open(m, &split, &m.context, window(true));
        until(&mut a, || m.counters.attempted.load(Ordering::Relaxed) > 0).await;
        let mut b = open(m, &split, &m.context, window(false));
        until(&mut b, || m.counters.reused.load(Ordering::Relaxed) > 0).await;
        assert!(
            a.await
                .unwrap_err()
                .to_string()
                .contains("Injected block refusal")
        );
        assert_eq!(mask(b.await.unwrap()), [true, true, true]);
    });
    let d = m.diagnostics().unwrap();
    assert_eq!((d.physical_load_attempts, d.completed_applications), (1, 1));
}

#[test]
fn concurrent_missing_keys_keep_the_maximum_sequence_once() {
    use super::super::key_storage::Key;
    use crate::file_reader::equality_delete::EqualityPart;
    let union = EqualityUnion::new(
        EqualityFieldGroup::bind(&[1], &table_schema()).unwrap(),
        ConnectorAllocator::new(fixture_resources()),
    );
    std::thread::scope(|scope| {
        for sequence in [20, 3, 80, 9] {
            let union = &union;
            scope.spawn(move || {
                for value in 0..4096 {
                    union
                        .merge(Key::new(&[EqualityPart::Long(value)]), sequence, || Ok(()))
                        .unwrap();
                }
            });
        }
    });
    assert_eq!(union.diagnostics().unwrap().keys, 4096);
    for value in 0..4096 {
        let parts = [EqualityPart::Long(value)];
        let key = Key::new(&parts);
        assert!(union.deletes(key, 79).unwrap());
        assert!(!union.deletes(key, 80).unwrap());
    }
}

#[test]
fn fixed_key_count_varies_only_byte_blocks_with_all_layouts_returned() {
    use super::super::key_storage::Key;
    use crate::file_reader::equality_delete::EqualityPart;
    let measure = |width| {
        let ledger = Arc::new(FixtureLedger::default());
        let resources = ConnectorExecutionResources::from_admitted_ledger(ledger.clone());
        let union = EqualityUnion::new(
            EqualityFieldGroup::bind(&[1, 3], &table_schema()).unwrap(),
            ConnectorAllocator::new(resources),
        );
        let word = vec![b'x'; width];
        for id in 0..4096 {
            let parts = [
                EqualityPart::Long(id),
                EqualityPart::String(word.as_slice()),
            ];
            union
                .merge(Key::new(&parts).with_hash(id as u64), 10, || Ok(()))
                .unwrap();
        }
        let usage = union.diagnostics().unwrap();
        let live = ledger.bytes.load(Ordering::Relaxed);
        assert!(live > usage.record_capacity_bytes + usage.byte_capacity);
        drop(union);
        assert_eq!(ledger.bytes.load(Ordering::Relaxed), 0);
        (usage, live)
    };
    let (short, a) = measure(4);
    let (long, b) = measure(48);
    assert_eq!(
        (
            short.keys,
            short.table_capacity,
            short.record_capacity_bytes
        ),
        (long.keys, long.table_capacity, long.record_capacity_bytes)
    );
    assert!(long.byte_capacity > short.byte_capacity && b > a);
    assert_eq!(long.payload_bytes - short.payload_bytes, 4096 * 44);
}

#[test]
fn alternating_partitions_reuse_only_their_own_connector_buckets() {
    use crate::iceberg::spec::{Literal, Struct, Transform};
    let f = Fixture::new();
    let schema = table_schema();
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(1)
        .add_partition_field("kind", "kind", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let pinned = Arc::new(ReadDomain::new(
        ReadObservationId::try_new([11; 16]).unwrap(),
        PinnedEndpointFacts::try_new(
            uuid::Uuid::from_bytes([12; 16]),
            "partitions.json",
            1,
            &schema,
            std::slice::from_ref(&spec),
        )
        .unwrap(),
    ));
    let partition = |name: &str, id: i64| {
        let data = TypedPartition::bind(
            &spec,
            &schema,
            &Struct::from_iter([Some(Literal::string(name))]),
        )
        .unwrap()
        .to_json_string();
        let mut delete = file(&f, name, &[id]).to_proto();
        delete.partition_spec_id = Some(1);
        delete.partition_data_json = data.clone();
        let delete = IcebergDeleteFile::from_proto(&delete).unwrap();
        let mut dto = split_of(DATA_FILE, Some(1), vec![]).to_proto().unwrap();
        dto.read_domain = Some(super::super::super::split::encode_read_domain(&pinned));
        dto.partition_spec_id = 1;
        dto.partition_data_json = data;
        dto.deletes = vec![delete.to_proto()];
        IcebergSplit::from_proto(&dto, SplitWeight::STANDARD, None).unwrap()
    };
    let p1 = partition("one.parquet", 1);
    let p2 = partition("two.parquet", 2);
    let other = DeleteManager::new(f.manager.binding.clone(), f.manager.context.clone());
    for m in [&f.manager, &other] {
        for _ in 0..2 {
            for (split, id) in [(&p1, 1), (&p2, 2)] {
                let filter = f._runtime.block_on(ordinary(m, split)).unwrap();
                assert_eq!(mask(filter), [id != 1, id != 2, true]);
            }
        }
        let d = m.diagnostics().unwrap();
        assert_eq!(
            (
                d.buckets,
                d.keys,
                d.physical_loads,
                d.completed_applications,
                d.reused_applications
            ),
            (2, 2, 2, 2, 2)
        );
    }
}

#[test]
fn a_warm_long_list_cooperates_during_validation_and_lookup() {
    let f = Fixture::new();
    let m = &f.manager;
    let files = (0..130)
        .map(|index| file(&f, &format!("hot{index}.parquet"), &[1]))
        .collect();
    let split = split_of(DATA_FILE, Some(1), files);
    assert_eq!(
        mask(f._runtime.block_on(ordinary(m, &split)).unwrap()),
        [false, true, true]
    );
    let mut demand = m.context.clone();
    demand.cancellation = m.context.cancellation.child();
    demand.turn = Some(Arc::new(|| Some(tokio::task::yield_now().boxed())));
    f._runtime.block_on(async {
        let mut hot = open(m, &split, &demand, DeleteEvaluationMode::ExcludeDeleted);
        until(&mut hot, || m.counters.reused.load(Ordering::Relaxed) > 0).await;
        assert!(m.counters.reused.load(Ordering::Relaxed) < 130);
        demand.cancellation.cancel();
        assert!(hot.await.is_err());
    });
    assert_eq!(m.loaded_artifacts().unwrap(), 130);
}
