// SPDX-License-Identifier: Apache-2.0

// Inspect private observation identity independently of the caller's table binding.
use super::*;
use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
use novarocks_resource_api::stop::StopSource;

fn context() -> Context {
    Context::try_new(
        std::time::Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        OperationIdentity::Statement(ConnectorIdentity::new("reader", vec![]).unwrap()),
    )
    .unwrap()
}
fn store(id: u8, settings: &[(&str, &str)]) -> Metastore {
    let mut props = BTreeMap::from([(
        "hive.metastore.uri".to_owned(),
        "thrift://localhost:9083".to_owned(),
    )]);
    for (k, v) in settings {
        props.insert(k.to_string(), v.to_string());
    }
    let config = crate::properties::Config::parse(&props, true).unwrap();
    Metastore::new(
        Runtime::from_bytes([id; 16]),
        config.cache,
        config.client.unwrap(),
    )
}
async fn databases(client: &Metastore, r: &Context, reply: &'static str) -> Vec<String> {
    client
        .one(
            r,
            (),
            |l| &l.databases,
            |_| true,
            move |_, _, ()| async move { Ok(vec![reply.into()]) },
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn request_cache_is_bound_to_the_installation_and_original_scope() {
    let a = store(1, &[]);
    let b = store(2, &[]);
    let r = context();
    assert_eq!(databases(&a, &r, "first").await, ["first"]);
    assert_eq!(databases(&a, &r.clone(), "second").await, ["first"]);
    assert_eq!(databases(&b, &r, "other").await, ["other"]);
    assert_eq!(databases(&a, &context(), "next").await, ["next"]);
    assert_eq!(
        databases(&a, &r.after_external_effect(), "fresh").await,
        ["fresh"]
    );
}

#[tokio::test]
async fn sharing_observations_never_transfers_cancellation_or_owner_rights() {
    let a = store(1, &[("hive.metastore-cache-ttl", "1m")]);
    let b = store(2, &[("hive.metastore-cache-ttl", "1m")]);
    let stop = StopSource::new();
    let reader = context().with_additional_stop(stop.view());
    let primary = context();
    let holder = a.shared.databases.slot(&());
    let claim = holder.claim(&primary).await.unwrap();
    let reading = a.databases(&reader);
    tokio::pin!(reading);
    assert!(futures::poll!(&mut reading).is_pending());
    stop.request_stop();
    assert_eq!(
        reading.await.unwrap_err().kind(),
        ConnectorErrorKind::Cancelled
    );
    holder.publish(vec!["original".into()]);
    drop(claim);
    assert_eq!(databases(&a, &context(), "wrong").await, ["original"]);
    assert_eq!(
        databases(&b, &context(), "independent").await,
        ["independent"]
    );
    assert_eq!(
        a.databases(&reader).await.unwrap_err().kind(),
        ConnectorErrorKind::Cancelled
    );
}

#[test]
fn a_named_key_preserves_raw_values_and_the_holder_spelling() {
    let t = Relation::new("sales", "items");
    let seven = PartitionKey::named(&t, "x=007").unwrap();
    assert!(seven != PartitionKey::named(&t, "x=7").unwrap());
    let by_value = PartitionKey {
        table: t,
        values: vec!["007".into()],
        name: None,
    };
    let details = Cache::new(2, None);
    details.slot(&seven).publish("old");
    assert_eq!(details.slot(&by_value).get(), Some(&"old"));
}

use novarocks_hive_metastore::{Column, ColumnStatistics, Statistics, Values};
use tokio::time::advance;

fn column(nulls: i64) -> Column {
    Column {
        hive_type: "boolean".into(),
        nulls,
        distinct: None,
        values: Values::Boolean {
            trues: 1,
            falses: 2,
        },
        bit_vectors: None,
        histogram: None,
    }
}
fn counts(name: &str, nulls: i64) -> ColumnStatistics {
    BTreeMap::from([(name.into(), column(nulls))])
}
fn table() -> Relation {
    Relation::new("sales", "items")
}

async fn stats(
    m: &Metastore,
    ctx: &Context,
    want: &[&str],
    expect: &'static [&'static str],
    reply: ColumnStatistics,
) -> ColumnStatistics {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = calls.clone();
    let result = m
        .read_table_stats(
            ctx,
            table(),
            want.iter().map(|s| s.to_string()).collect(),
            move |_, _, _, columns| {
                seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                assert_eq!(columns, expect);
                let data = reply.clone();
                async move {
                    Ok(Some(Statistics {
                        data,
                        compliant: Some(true),
                    }))
                }
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::Relaxed),
        usize::from(!expect.is_empty())
    );
    assert_eq!(result.compliant, Some(true));
    result.data
}

#[tokio::test(start_paused = true)]
async fn partial_statistics_have_an_independent_clock_and_column_coverage() {
    let m = store(
        1,
        &[
            ("hive.metastore-cache-ttl", "2s"),
            ("hive.metastore-stats-cache-ttl", "4s"),
        ],
    );
    let first = context();
    assert_eq!(databases(&m, &first, "a").await, ["a"]);
    assert_eq!(
        stats(&m, &first, &["amount"], &["amount"], counts("amount", 3)).await,
        counts("amount", 3)
    );
    advance(Duration::from_secs(2)).await;
    assert_eq!(databases(&m, &context(), "b").await, ["b"]);
    let more = stats(
        &m,
        &context(),
        &["amount", "note", "other"],
        &["note", "other"],
        counts("note", 2),
    )
    .await;
    assert_eq!(more.len(), 2);
    assert_eq!(more["amount"].nulls, 3);
    assert_eq!(
        stats(&m, &context(), &["note", "other"], &[], BTreeMap::new()).await,
        counts("note", 2)
    );
    advance(Duration::from_secs(2)).await;
    assert_eq!(
        stats(
            &m,
            &context(),
            &["amount"],
            &["amount"],
            counts("amount", 9)
        )
        .await,
        counts("amount", 9)
    );
    assert_eq!(
        stats(&m, &first, &["amount"], &[], BTreeMap::new()).await,
        counts("amount", 3)
    );
}

#[tokio::test]
async fn a_disabled_negative_is_still_an_observation_within_the_request() {
    let m = store(1, &[("hive.metastore-cache.cache-missing", "false")]);
    let r = context();
    let first = stats(
        &m,
        &r,
        &["amount", "note"],
        &["amount", "note"],
        counts("amount", 1),
    )
    .await;
    assert_eq!(first, counts("amount", 1));
    assert!(
        stats(&m, &r, &["note"], &[], BTreeMap::new())
            .await
            .is_empty()
    );
    let second = stats(
        &m,
        &context(),
        &["amount", "note"],
        &["note"],
        counts("note", 4),
    )
    .await;
    assert_eq!(second["note"].nulls, 4);
    let m = store(2, &[("hive.metastore-stats-cache-ttl", "0s")]);
    for n in [1, 2] {
        assert_eq!(
            stats(&m, &context(), &["x"], &["x"], counts("x", n)).await,
            counts("x", n)
        );
    }
}

async fn finish_refreshes(m: &Metastore) -> usize {
    let mut set = std::mem::take(&mut *m.refreshes.lock().unwrap());
    let mut count = 0;
    while let Some(job) = set.join_next().await {
        job.unwrap();
        count += 1
    }
    count
}

#[tokio::test(start_paused = true)]
async fn refresh_is_access_triggered_and_reloads_only_covered_columns() {
    let m = store(
        1,
        &[
            ("hive.metastore-refresh-interval", "2s"),
            ("hive.metastore-cache-ttl", "3s"),
        ],
    );
    let r = context();
    assert_eq!(databases(&m, &r, "v1").await, ["v1"]);
    stats(
        &m,
        &r,
        &["amount", "note"],
        &["amount", "note"],
        counts("amount", 1),
    )
    .await;
    advance(Duration::from_secs(2)).await;
    assert_eq!(databases(&m, &r, "v2").await, ["v1"]);
    assert_eq!(finish_refreshes(&m).await, 0);
    let next = context();
    assert_eq!(databases(&m, &next, "v2").await, ["v1"]);
    assert_eq!(finish_refreshes(&m).await, 1);
    assert_eq!(databases(&m, &next, "v3").await, ["v1"]);
    assert_eq!(databases(&m, &context(), "v3").await, ["v2"]);
    let old = m
        .read_table_stats(
            &next,
            table(),
            vec!["amount".into()],
            |_, _, _, columns| async move {
                assert_eq!(columns, ["amount", "note"]);
                Ok(Some(Statistics {
                    data: counts("amount", 10),
                    compliant: Some(true),
                }))
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.data, counts("amount", 1));
    assert_eq!(finish_refreshes(&m).await, 1);
    assert_eq!(
        stats(&m, &context(), &["amount"], &[], BTreeMap::new()).await,
        counts("amount", 10)
    );
}

#[tokio::test(start_paused = true)]
async fn refresh_failure_keeps_the_old_expiry_and_equal_intervals_disable_refresh() {
    let m = store(
        1,
        &[
            ("hive.metastore-refresh-interval", "1s"),
            ("hive.metastore-cache-ttl", "1s"),
            ("hive.metastore-stats-cache-ttl", "2s"),
        ],
    );
    stats(
        &m,
        &context(),
        &["amount"],
        &["amount"],
        counts("amount", 1),
    )
    .await;
    databases(&m, &context(), "before").await;
    advance(Duration::from_secs(1)).await;
    assert_eq!(databases(&m, &context(), "after").await, ["after"]);
    assert_eq!(finish_refreshes(&m).await, 0);
    let failed = |_, _, _, _| async {
        Err(Error::new(
            ConnectorErrorKind::Unavailable,
            "HMS unavailable",
        ))
    };
    let old = m
        .read_table_stats(&context(), table(), vec!["amount".into()], failed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.data, counts("amount", 1));
    assert_eq!(finish_refreshes(&m).await, 1);
    advance(Duration::from_secs(1)).await;
    assert!(
        m.read_table_stats(&context(), table(), vec!["amount".into()], failed)
            .await
            .is_err()
    );
    assert_eq!(
        stats(
            &m,
            &context(),
            &["amount"],
            &["amount"],
            counts("amount", 9)
        )
        .await,
        counts("amount", 9)
    );
}

#[test]
fn eviction_preserves_recent_access_and_never_reinserts_an_old_load() {
    let c = Cache::new(2, None);
    c.slot(&1).publish("one");
    let old = c.slot(&2);
    assert_eq!(c.slot(&1).get(), Some(&"one"));
    c.slot(&3).publish("three");
    old.publish("late");
    assert_eq!(c.slot(&1).get(), Some(&"one"));
    assert_eq!(c.slot(&2).get(), None);
}

#[tokio::test(start_paused = true)]
async fn background_capacity_is_local_and_unloading_aborts_the_original_read() {
    let m = store(
        1,
        &[
            ("hive.metastore-cache-ttl", "1m"),
            ("hive.metastore-refresh-interval", "1s"),
            ("hive.metastore-refresh-max-threads", "1"),
        ],
    );
    let original = m.shared.databases.slot(&());
    original.publish(vec!["old".into()]);
    let other = m.shared.tables.slot(&"sales".into());
    other.publish(vec![]);
    advance(Duration::from_secs(1)).await;
    let (started, entered) = tokio::sync::oneshot::channel();
    let (lifetime, exited) = tokio::sync::oneshot::channel::<()>();
    m.refresh(
        |l| &l.databases,
        &(),
        &original,
        move |_, _| async move {
            let _lifetime = lifetime;
            started.send(()).unwrap();
            std::future::pending().await
        },
    );
    entered.await.unwrap();
    m.refresh(
        |l| &l.tables,
        &"sales".to_string(),
        &other,
        |_, _| async { panic!("refresh capacity exhausted") },
    );
    assert_eq!(m.refreshes.lock().unwrap().len(), 1);
    assert_eq!(databases(&m, &context(), "new").await, ["old"]);
    drop(m);
    assert!(exited.await.is_err());
}

mod invalidation;

#[tokio::test(start_paused = true)]
async fn longer_refresh_intervals_never_schedule_hot_keys() {
    let m = store(
        1,
        &[
            ("hive.metastore-cache-ttl", "2s"),
            ("hive.metastore-refresh-interval", "3s"),
        ],
    );
    assert_eq!(databases(&m, &context(), "first").await, ["first"]);
    advance(Duration::from_secs(1)).await;
    assert_eq!(databases(&m, &context(), "unused").await, ["first"]);
    advance(Duration::from_secs(2)).await;
    assert_eq!(databases(&m, &context(), "next").await, ["next"]);
    assert_eq!(finish_refreshes(&m).await, 0);
}

#[tokio::test]
async fn partition_statistics_load_only_incomplete_names_and_respect_the_partition_switch() {
    let names = ["p=1".to_owned(), "p=2".to_owned()];
    let columns = ["amount".to_owned()];
    for enabled in [true, false] {
        let m = store(
            1,
            &[(
                "hive.metastore-cache.cache-partitions",
                if enabled { "true" } else { "false" },
            )],
        );
        let first = context();
        let initial = m
            .read_partition_stats(
                &first,
                table(),
                &columns,
                &names[..1],
                |wanted| async move {
                    assert_eq!(wanted, ["p=1"]);
                    Ok(Some(Statistics {
                        data: BTreeMap::new(),
                        compliant: None,
                    }))
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(initial.data.is_empty());
        let same = m
            .partition_statistics(
                &first,
                "sales",
                "items",
                columns.to_vec(),
                names[..1].to_vec(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(same, initial);
        let next = m
            .read_partition_stats(&context(), table(), &columns, &names, |wanted| async move {
                if enabled {
                    assert_eq!(wanted, ["p=2"])
                } else {
                    assert_eq!(wanted, ["p=1", "p=2"])
                }
                Ok(Some(Statistics {
                    data: wanted
                        .into_iter()
                        .map(|n| (n, counts("amount", 3)))
                        .collect(),
                    compliant: Some(true),
                }))
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.data.contains_key("p=1"), !enabled);
        assert_eq!(next.data["p=2"], counts("amount", 3));
    }
}
