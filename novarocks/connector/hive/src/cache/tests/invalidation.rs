// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_connector_types::{ConnectorValue, Domain};
use tokio::sync::oneshot;

fn installed() -> Metastore {
    store(1, &[("hive.metastore-cache-ttl", "1m")])
}

fn description(name: &str) -> TableSummary {
    TableSummary {
        catalog: None,
        database: "sales".into(),
        name: name.into(),
        table_type: "EXTERNAL_TABLE".into(),
        comment: None,
        owner: None,
        owner_type: None,
    }
}
fn detail(raw: &str, id: i64) -> Partition {
    Partition {
        catalog: None,
        database: "sales".into(),
        table: "items".into(),
        values: vec![raw.into()],
        storage: None,
        parameters: None,
        write_id: Some(id),
    }
}

#[tokio::test]
async fn a_late_table_list_cannot_publish_after_table_invalidation() {
    let m = installed();
    let (release, gate) = oneshot::channel();
    let r = context();
    let old = m.one(
        &r,
        "sales".into(),
        |l| &l.tables,
        |_| true,
        move |_, _, _| async move {
            gate.await.unwrap();
            Ok(vec![description("items")])
        },
    );
    tokio::pin!(old);
    assert!(futures::poll!(&mut old).is_pending());
    let c = &m.shared;
    c.tables.slot(&"archive".into()).publish(vec![]);
    c.database.slot(&"sales".into()).publish(None);
    c.table.slot(&table()).publish(None);
    let other = Relation::new("sales", "other");
    c.table.slot(&other).publish(None);
    c.searches
        .slot(&("archive".to_owned(), "k=v"))
        .publish(vec![]);
    m.invalidate_table("sales", "items");
    assert!(c.table.slot(&table()).get().is_none());
    assert!(c.table.slot(&other).get().is_some());
    assert!(c.database.slot(&"sales".into()).get().is_some());
    assert!(c.searches.slot(&("archive".into(), "k=v")).get().is_none());
    assert!(m.tables(&context(), "archive").await.unwrap().is_empty());
    let rows = m
        .one(
            &context(),
            "sales".into(),
            |l| &l.tables,
            |_| true,
            |_, _, _| async { Ok(vec![description("items"), description("returns")]) },
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(old.await.unwrap().len(), 1);
    assert_eq!(m.tables(&r, "sales").await.unwrap().len(), 1);
    assert_eq!(rows.len(), 2);
    assert_eq!(m.tables(&context(), "sales").await.unwrap(), rows);
}

#[tokio::test]
async fn partition_invalidation_matches_the_original_name_and_all_table_filters() {
    let m = installed();
    let c = &m.shared;
    let filter = |t: Relation, v| Filter {
        table: t,
        columns: vec!["p".into()],
        parts: Some(vec![String::new()]),
        domain: TupleDomain::with_column_domains(BTreeMap::from([(
            "p".into(),
            Domain::single_value(ConnectorValue::Integer(v)).unwrap(),
        )]))
        .unwrap(),
    };
    let one = filter(table(), 1);
    let two = filter(table(), 2);
    let other = filter(Relation::new("sales", "orders"), 1);
    for (i, key) in [&one, &two, &other].into_iter().enumerate() {
        c.filters.slot(key).publish(Some(vec![i.to_string()]));
    }
    assert_eq!(
        c.filters.slot(&two).get(),
        Some(&Some(vec!["1".to_owned()]))
    );
    let by_value = PartitionKey {
        table: table(),
        values: vec!["008".to_string()],
        name: None,
    };
    c.partitions.slot(&by_value).publish(None);
    c.tables.slot(&"sales".into()).publish(vec![]);
    m.invalidate_partition("sales", "items", "p=008");
    assert!(
        c.partitions
            .slot(&PartitionKey::named(&table(), "p=008").unwrap())
            .get()
            .is_some()
    );
    assert!(c.filters.slot(&one).get().is_none());
    assert!(c.filters.slot(&two).get().is_none());
    assert!(c.filters.slot(&other).get().is_some());
    assert!(m.tables(&context(), "sales").await.unwrap().is_empty());
    m.invalidate_table("sales", "items");
    assert!(c.partitions.slot(&by_value).get().is_none());
    assert!(c.filters.slot(&other).get().is_some());
    m.invalidate_all();
    assert!(c.filters.slot(&other).get().is_none());
}

#[tokio::test]
async fn late_negative_partition_and_statistics_only_fill_unaffected_members() {
    let m = installed();
    let names = ["p=007".to_owned(), "p=7".to_owned()];
    let cols = ["amount".to_owned()];
    let r = context();
    let (release, gate) = oneshot::channel();
    let old = m.read_partitions(&r, table(), &names, |wanted| async move {
        assert_eq!(wanted, ["p=007", "p=7"]);
        gate.await.unwrap();
        Ok(Some(BTreeMap::from([
            ("p=007".into(), None),
            ("p=7".into(), Some(detail("7", 1))),
        ])))
    });
    let (done, hold) = oneshot::channel();
    let stats = m.read_partition_stats(&r, table(), &cols, &names, |wanted| async move {
        assert_eq!(wanted, ["p=007", "p=7"]);
        hold.await.unwrap();
        Ok(Some(Statistics {
            data: BTreeMap::from([
                ("p=007".into(), counts("amount", 1)),
                ("p=7".into(), counts("amount", 2)),
            ]),
            compliant: None,
        }))
    });
    tokio::pin!(old, stats);
    assert!(futures::poll!(&mut old).is_pending());
    assert!(futures::poll!(&mut stats).is_pending());
    m.invalidate_partition("sales", "items", "p=007");
    let new = context();
    m.read_partitions(&new, table(), &names[..1], |_| async {
        Ok(Some(BTreeMap::from([(
            "p=007".into(),
            Some(detail("007", 2)),
        )])))
    })
    .await
    .unwrap();
    m.read_partition_stats(&new, table(), &cols, &names[..1], |_| async {
        Ok(Some(Statistics {
            data: BTreeMap::from([("p=007".into(), counts("amount", 8))]),
            compliant: Some(true),
        }))
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    done.send(()).unwrap();
    assert!(old.await.unwrap().unwrap()["p=007"].is_none());
    assert_eq!(
        stats.await.unwrap().unwrap().data["p=007"],
        counts("amount", 1)
    );
    let q3 = context();
    let parts = m
        .partitions_by_names(&q3, "sales", "items", &names)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parts["p=007"], Some(detail("007", 2)));
    assert_eq!(parts["p=7"], Some(detail("7", 1)));
    let result = m
        .partition_statistics(&q3, "sales", "items", cols.to_vec(), names.to_vec())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.data["p=007"], counts("amount", 8));
    assert_eq!(result.data["p=7"], counts("amount", 2));
    assert_eq!(result.compliant, None);
}

#[tokio::test]
async fn partial_table_statistics_cannot_restore_an_old_column() {
    let m = installed();
    let r = context();
    stats(&m, &r, &["amount"], &["amount"], counts("amount", 1)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let wait = gate.clone();
    let old = m.read_table_stats(
        &r,
        table(),
        vec!["amount".into(), "note".into()],
        move |_, _, _, wanted| {
            let signal = wait.clone();
            async move {
                assert_eq!(wanted, ["note"]);
                signal.notified().await;
                Ok(Some(Statistics {
                    data: counts("note", 1),
                    compliant: None,
                }))
            }
        },
    );
    tokio::pin!(old);
    assert!(futures::poll!(&mut old).is_pending());
    m.invalidate_table("sales", "items");
    stats(
        &m,
        &context(),
        &["amount"],
        &["amount"],
        counts("amount", 5),
    )
    .await;
    gate.notify_one();
    assert_eq!(old.await.unwrap().unwrap().data["note"].nulls, 1);
    let fresh = stats(
        &m,
        &context(),
        &["amount", "note"],
        &["note"],
        counts("note", 4),
    )
    .await;
    assert_eq!((fresh["amount"].nulls, fresh["note"].nulls), (5, 4));
}

#[tokio::test(start_paused = true)]
async fn a_slow_background_refresh_cannot_overwrite_the_next_load() {
    let m = store(
        1,
        &[
            ("hive.metastore-cache-ttl", "30s"),
            ("hive.metastore-refresh-interval", "1s"),
        ],
    );
    databases(&m, &context(), "initial").await;
    advance(Duration::from_secs(2)).await;
    let (release, gate) = oneshot::channel();
    let old = m
        .one(
            &context(),
            (),
            |l| &l.databases,
            |_| true,
            move |_, _, _| async move {
                gate.await.unwrap();
                Ok(vec!["late".into()])
            },
        )
        .await
        .unwrap();
    assert_eq!(old, ["initial"]);
    m.invalidate_all();
    assert_eq!(databases(&m, &context(), "fresh").await, ["fresh"]);
    release.send(()).unwrap();
    assert_eq!(finish_refreshes(&m).await, 1);
    assert_eq!(databases(&m, &context(), "wrong").await, ["fresh"]);
}
