// SPDX-License-Identifier: Apache-2.0

//! Check raw paths, split boundaries and asynchronous delivery before dispatch.
use super::*;

const SETTINGS: SplitSettings = SplitSettings {
    general: 64 << 20,
    parquet: 120 << 20,
    weighted: true,
    minimum: 0.05,
};

#[test]
fn wait_uses_the_precise_catalog_value_unless_overridden_by_the_session() {
    use crate::properties::{Config, DYNAMIC_FILTERING_WAIT_TIMEOUT};
    let config = Config::parse(
        &BTreeMap::from([
            (
                "hive.metastore.uri".into(),
                "thrift://localhost:9083".into(),
            ),
            (DYNAMIC_FILTERING_WAIT_TIMEOUT.into(), "0.001s".into()),
        ]),
        true,
    )
    .unwrap();
    let session = || {
        ConnectorSession::try_new("q", "u", "UTC", "en", std::time::SystemTime::UNIX_EPOCH).unwrap()
    };
    assert_eq!(config.loaders.wait.to_string(), "0.00s");
    assert_eq!(
        config.loaders.dynamic_filter_wait(&session()).unwrap(),
        Duration::from_millis(1)
    );
    let resolve = |value| {
        let session = session()
            .try_with_properties(BTreeMap::from([(
                SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT.into(),
                value,
            )]))
            .unwrap();
        config.loaders.dynamic_filter_wait(&session)
    };
    for (text, millis) in [("0s", 0), ("500us", 1), ("1.5s", 1500)] {
        assert_eq!(
            resolve(ConnectorValue::Varchar(text.into())).unwrap(),
            Duration::from_millis(millis)
        );
    }
    assert!(resolve(ConnectorValue::Varchar("bad".into())).is_err());
    assert!(resolve(ConnectorValue::Integer(1)).is_err());
}

#[test]
fn visible_objects_are_relative_to_the_unmodified_root() {
    let root = prefix("s3a://bucket/_data//");
    assert!(visible(&root, "s3a://bucket/_data//part%2Fone", false));
    assert!(visible(&root, &format!("{root}nested//part"), true));
    for name in ["_hidden/part", "a/.hidden/part", "a/_b", "a/.crc"] {
        assert!(!visible(&root, &format!("{root}{name}"), true));
    }
    for name in ["", "_SUCCESS", ".crc", "nested/part", "/part"] {
        assert!(!visible(&root, &format!("{root}{name}"), false));
    }
    assert!(!visible(&root, "s3a://bucket/_data/part", false));
}
#[test]
fn split_ranges_are_contiguous_and_share_the_tail() {
    let mb = 1024 * 1024;
    let mut file = File {
        splittable: true,
        partition: None,
        path: "s3://bucket/part".into(),
        size: 300 * mb + 1,
        modified_ms: 72,
        start: 0,
    };
    let mut start = 0;
    for len in [120 * mb, 90 * mb, 90 * mb + 1] {
        let split = file.take([7; 16], SETTINGS).unwrap();
        assert_eq!(
            (split.start, split.length, split.modified_ms),
            (start, len, 72)
        );
        start += len;
    }
    assert_eq!(start, file.size);
    let first = length(15, 10);
    assert_eq!((first, length(15 - first, 10)), (7, 8));
    assert_eq!(length(1, SETTINGS.parquet), 1);
    assert_eq!(length(120 * mb, SETTINGS.parquet), 120 * mb);
    assert_eq!(length(120 * mb + 1, SETTINGS.parquet), 60 * mb);
}

#[test]
fn listing_uses_the_coordinator_reactor_on_a_plain_connector_thread() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let handle = runtime.handle().clone();
    let expected = handle.id();
    let files = futures::stream::once(async move {
        assert_eq!(tokio::runtime::Handle::current().id(), expected);
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        Err(Error::new(Kind::Unavailable, "test listing failed"))
    });
    let mut source = Source {
        runtime: handle,
        id: [0; 16],
        files: Some(Box::pin(files)),
        settings: SETTINGS,
        rate: None,
        queue: Queue::new(3, 1024 * 1024),
        stop: FileCancellation::new(),
        failure: None,
        waiting: None,
        feedback: None,
    };
    assert!(tokio::runtime::Handle::try_current().is_err());
    let result = futures::executor::block_on(futures::future::poll_fn(|cx| source.poll(cx, 1)));
    assert!(result.is_err());
    assert!(tokio::runtime::Handle::try_current().is_err());
}

#[test]
fn glacier_filters_distinguish_restored_files_in_both_archive_classes() {
    use crate::properties::GlacierFilter::*;
    use novarocks_fs::S3Archive::*;
    for class in [
        None,
        Some(Glacier { restored: false }),
        Some(DeepArchive { restored: false }),
        Some(Glacier { restored: true }),
        Some(DeepArchive { restored: true }),
    ] {
        assert!(All.allows(class));
        assert_eq!(NonGlacier.allows(class), class.is_none());
        assert_eq!(
            NonGlacierAndRestored.allows(class),
            matches!(
                class,
                None | Some(Glacier { restored: true } | DeepArchive { restored: true })
            )
        );
    }
}

fn source(files: BoxStream<'static, Result<File, Error>>) -> Source {
    Source {
        runtime: tokio::runtime::Handle::current(),
        id: [0; 16],
        files: Some(files),
        settings: SETTINGS,
        rate: None,
        queue: Queue::new(3, 1024 * 1024),
        stop: FileCancellation::new(),
        failure: None,
        waiting: None,
        feedback: None,
    }
}

fn single(path: &str) -> File {
    File {
        splittable: true,
        partition: None,
        path: path.into(),
        size: 1,
        start: 0,
        modified_ms: 7,
    }
}

fn range(split: &Split) -> &FileSplit {
    let Split::File(file) = split else {
        panic!("expected a file range")
    };
    file
}

#[tokio::test]
async fn wake_before_pending_and_a_nonempty_terminal_batch_are_not_lost() {
    let mut position = 0;
    let mut source = source(Box::pin(futures::stream::poll_fn(move |cx| {
        position += 1;
        match position {
            1 => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            2 => Poll::Ready(Some(Ok(single("a")))),
            _ => Poll::Ready(None),
        }
    })));
    let batch = futures::future::poll_fn(|cx| {
        source.poll_next_batch(cx, 2, &DynamicFilterSnapshot::all_complete())
    })
    .await
    .unwrap();
    assert_eq!(batch.splits().len(), 1);
    assert!(batch.no_more_splits() && source.is_finished());
    source.close().unwrap();
}

#[tokio::test]
async fn close_wakes_a_parked_fetch_and_discards_its_response() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Notify(AtomicBool);
    impl std::task::Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }
    let notify = Arc::new(Notify(AtomicBool::new(false)));
    let waker = Waker::from(notify.clone());
    let mut cx = Context::from_waker(&waker);
    let (send, receive) = futures::channel::oneshot::channel();
    let mut source = source(Box::pin(futures::stream::once(async move {
        receive.await.unwrap()
    })));
    let all = DynamicFilterSnapshot::all_complete();
    assert!(source.poll_next_batch(&mut cx, 1, &all).is_pending());
    assert!(!source.is_finished());
    source.close().unwrap();
    assert!(notify.0.load(Ordering::Acquire));
    assert!(send.send(Ok(single("late"))).is_err());
    assert!(source.is_finished());
    assert!(
        matches!(source.poll_next_batch(&mut cx, 1, &all),Poll::Ready(Ok(batch)) if batch.no_more_splits() && batch.is_empty())
    );
}

#[tokio::test]
async fn a_pending_tail_allows_delivery_and_its_failure_is_retained_until_close() {
    let (send, receive) = futures::channel::oneshot::channel();
    let files = futures::stream::iter([Ok(single("a"))])
        .chain(futures::stream::once(async move { receive.await.unwrap() }));
    let mut source = source(Box::pin(files));
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    let all = DynamicFilterSnapshot::all_complete();
    let Poll::Ready(Ok(batch)) = source.poll_next_batch(&mut cx, 2, &all) else {
        panic!("first file missing")
    };
    assert_eq!(range(&batch.splits()[0]).path, "a");
    assert!(!batch.no_more_splits());
    assert!(source.poll_next_batch(&mut cx, 2, &all).is_pending());
    assert!(
        send.send(Err(Error::new(Kind::Unavailable, "late failure")))
            .is_ok()
    );
    for _ in 0..2 {
        assert!(
            matches!(source.poll_next_batch(&mut cx, 2, &all), Poll::Ready(Err(error)) if error.message() == "late failure")
        );
        assert!(!source.is_finished());
    }
    source.close().unwrap();
    assert!(source.is_finished());
}

#[test]
fn metadata_limit_counts_exactly_one_charge_until_the_last_range_or_discard() {
    let mut long = single("long");
    long.size = 150 * 1024 * 1024;
    let short = single("bb");
    let limit = long.retained_bytes() + short.retained_bytes();
    let mut queue = Queue::new(3, limit);
    queue.push(long).unwrap();
    queue.push(short).unwrap();
    let take = |file: &mut File| file.take([0; 16], SETTINGS).map(Some);
    let first = queue.borrow(1, take).unwrap();
    assert_eq!(range(&first[0]).length, 75 * 1024 * 1024);
    let discarded = queue.borrow(1, |_| Ok(None)).unwrap();
    assert!(discarded.is_empty());
    let error = queue.push(single("bbb")).unwrap_err();
    assert!(error.message().contains(&(limit + 1).to_string()));
    queue.push(single("bb")).unwrap();
    let last = queue.borrow(2, take).unwrap();
    let end = range(&last[0]);
    assert_eq!(
        (end.start, end.length),
        (75 * 1024 * 1024, 75 * 1024 * 1024)
    );
    queue.push(single("long")).unwrap();
    queue.push(single("bb")).unwrap();
    assert_eq!(queue.profile.files_pruned, 1);
    assert_eq!(queue.profile.files_expanded, 2);
    assert_eq!(queue.profile.splits_emitted, 3);
}

#[tokio::test]
async fn count_limit_resumes_the_producer_only_after_finishing_a_file() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let pulled = Arc::new(AtomicUsize::new(0));
    let calls = pulled.clone();
    let mut long = single("long");
    long.size = 150 * 1024 * 1024;
    let mut source = source(Box::pin(
        futures::stream::iter([Ok(long), Ok(single("short"))]).inspect(move |_| {
            calls.fetch_add(1, Ordering::Relaxed);
        }),
    ));
    source.queue = Queue::new(1, 1024 * 1024);
    for (path, count) in [("long", 1), ("long", 1), ("short", 2)] {
        let batch = futures::future::poll_fn(|cx| source.poll(cx, 10))
            .await
            .unwrap();
        assert_eq!(batch.splits().len(), 1);
        assert_eq!(range(&batch.splits()[0]).path, path);
        assert_eq!(pulled.load(Ordering::Relaxed), count);
        assert!(!source.is_finished());
    }
    let end = futures::future::poll_fn(|cx| source.poll(cx, 10))
        .await
        .unwrap();
    assert!(end.no_more_splits() && end.is_empty());
}

#[test]
fn range_weights_use_the_general_size_and_round_up_after_clamping() {
    use std::time::SystemTime;
    let session = ConnectorSession::try_new("q", "u", "UTC", "en", SystemTime::UNIX_EPOCH)
        .unwrap()
        .try_with_properties(BTreeMap::from([
            (SESSION_SIZE.into(), ConnectorValue::Varchar("1000B".into())),
            (
                SESSION_PARQUET_SIZE.into(),
                ConnectorValue::Varchar("101B".into()),
            ),
            (SESSION_MIN_WEIGHT.into(), ConnectorValue::Double(0.06)),
            (SESSION_WEIGHTED.into(), ConnectorValue::Boolean(true)),
        ]))
        .unwrap();
    let settings = SETTINGS.resolve(&session).unwrap();
    let mut file = single("uneven");
    file.size = 250;
    for (len, weight) in [(101, 11), (74, 8), (75, 8)] {
        let split = file.take([4; 16], settings).unwrap();
        assert_eq!(
            (split.length, split.split_weight().raw_value()),
            (len, weight)
        );
    }
    assert_eq!(settings.weight(1).unwrap().raw_value(), 6);
    assert_eq!(settings.weight(1010).unwrap(), SplitWeight::STANDARD);
    assert_eq!(
        SplitSettings {
            weighted: false,
            ..settings
        }
        .weight(1)
        .unwrap(),
        SplitWeight::STANDARD
    );
    let mut whole = single("whole");
    whole.size = 499;
    whole.splittable = false;
    let split = whole.take([4; 16], settings).unwrap();
    assert_eq!((split.length, split.split_weight().raw_value()), (499, 50));
}

#[test]
fn header_and_footer_come_from_table_then_selected_serde() {
    let mut table = Parameters::new();
    let serde = Parameters::from([(HEADER.into(), "2".into()), (FOOTER.into(), "1".into())]);
    assert!(allow_ranges(None, None).unwrap());
    assert!(!allow_ranges(None, Some(&serde)).unwrap());
    table.insert(HEADER.into(), "1".into());
    assert!(!allow_ranges(Some(&table), Some(&serde)).unwrap());
    table.insert(FOOTER.into(), "0".into());
    assert!(allow_ranges(Some(&table), Some(&serde)).unwrap());
    table.insert(HEADER.into(), "2".into());
    assert!(!allow_ranges(Some(&table), None).unwrap());
    for bad in ["x", "-1", "2147483648"] {
        table.insert(HEADER.into(), bad.into());
        assert!(allow_ranges(Some(&table), None).is_err());
    }
}

#[tokio::test]
async fn closing_a_rate_wait_discards_the_charged_remainder() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Notify(AtomicBool);
    impl std::task::Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }
    let notify = Arc::new(Notify(AtomicBool::new(false)));
    let waker = Waker::from(notify.clone());
    let mut cx = Context::from_waker(&waker);
    let mut file = single("paused");
    file.size = 150 << 20;
    let mut source = source(Box::pin(futures::stream::iter([Ok(file)])));
    source.rate = Some(Rate::new(1));
    let all = DynamicFilterSnapshot::all_complete();
    assert!(
        matches!(source.poll_next_batch(&mut cx,10,&all),Poll::Ready(Ok(b)) if b.splits().len()==1 && !b.no_more_splits())
    );
    assert!(source.poll_next_batch(&mut cx, 10, &all).is_pending());
    assert_eq!(source.queue.len(), 1);
    source.close().unwrap();
    assert!(source.rate.is_none() && source.is_finished());
    assert!(notify.0.load(Ordering::Acquire));
}

#[tokio::test]
async fn resumed_poll_uses_ready_domains_without_waiting_for_the_rest() {
    use novarocks_connector_types::Domain;
    let (send, receive) = futures::channel::oneshot::channel();
    let mut source = source(Box::pin(futures::stream::once(async move {
        receive.await.unwrap()
    })));
    let partitions = Arc::new(partition::Prepared::queued_integer("p=2"));
    let key = Key(source.id, Some(0));
    let other = Key([1; 16], Some(0));
    let assignments = [
        Assignment::try_new("p", key.clone(), ConnectorValueType::Integer).unwrap(),
        Assignment::try_new("other", other.clone(), ConnectorValueType::Integer).unwrap(),
    ];
    let columns = partitions.filter_columns(
        source.id,
        &BTreeSet::from([key.clone(), other]),
        &assignments,
    );
    let (current, observed) = watch::channel(TupleDomain::all());
    source.feedback = Some(Feedback {
        current,
        wait: Duration::from_secs(2),
        columns,
        partitions,
    });
    let targets = source.dynamic_filter_targets();
    assert_eq!(targets.wait, Duration::from_secs(2));
    assert_eq!(targets.columns, BTreeSet::from([key.clone()]));
    let pending = |v| {
        DynamicFilterSnapshot::new(
            TupleDomain::with_column_domains(BTreeMap::from([(
                key.clone(),
                Domain::single_value(v).unwrap(),
            )]))
            .unwrap(),
            false,
        )
    };
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    let wrong_type = pending(ConnectorValue::BigInt(1));
    assert!(source.poll_next_batch(&mut cx, 1, &wrong_type).is_pending());
    assert!(observed.borrow().is_all());
    let mut file = single("a");
    file.partition = Some(partition::Selected {
        name: "p=2".into(),
        directory: Directory::Data("s3://bucket/p=2".into()),
        values: Default::default(),
        sources: Default::default(),
        splittable: true,
    });
    assert!(send.send(Ok(file)).is_ok());
    let narrowed = pending(ConnectorValue::Integer(1));
    let Poll::Ready(Ok(batch)) = source.poll_next_batch(&mut cx, 1, &narrowed) else {
        panic!("the original poll did not resume")
    };
    assert!(batch.is_empty() && batch.no_more_splits());
    assert_eq!(source.profile_snapshot().files_pruned, 1);
    source.close().unwrap();
}

#[tokio::test]
async fn a_filtered_borrow_charges_a_permit_and_keeps_the_next_file_pending() {
    let selected = partition::Selected {
        name: "p=07".into(),
        directory: Directory::Data("s3://bucket/p=07".into()),
        values: Default::default(),
        sources: Default::default(),
        splittable: true,
    };
    let files = ["a", "b"].map(|path| {
        Ok(File {
            partition: Some(selected.clone()),
            ..single(path)
        })
    });
    let mut source = source(Box::pin(futures::stream::iter(files)));
    let (current, _) = watch::channel(TupleDomain::all());
    source.feedback = Some(Feedback {
        current,
        wait: Duration::ZERO,
        columns: BTreeMap::from([(
            Key(source.id, Some(0)),
            ("p".into(), ConnectorValueType::Integer),
        )]),
        partitions: Arc::new(partition::Prepared::queued_integer(&selected.name)),
    });
    source.rate = Some(Rate::new(1));
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    let none = DynamicFilterSnapshot::new(TupleDomain::none(), true);
    assert!(
        matches!(source.poll_next_batch(&mut cx,10,&none),Poll::Ready(Ok(b)) if b.is_empty() && !b.no_more_splits())
    );
    assert_eq!(source.profile_snapshot().files_pruned, 1);
    assert_eq!(source.queue.len(), 1);
    assert!(source.poll_next_batch(&mut cx, 10, &none).is_pending());
    source.close().unwrap();
    assert!(source.is_finished());
}
