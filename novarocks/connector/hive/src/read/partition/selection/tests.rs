// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_connector_types::ConnectorValueType;

fn integers() -> Plan {
    super::super::tests::plan(KeyType::Integer)
}

impl MetadataPartitions {
    pub(in crate::read) fn integer_names(names: Vec<String>) -> Self {
        Self {
            plan: integers(),
            origin: Origin::Metastore(names),
            effective: Domains::all(),
        }
    }
}

#[test]
fn metadata_keeps_both_spellings_and_checks_the_exact_domain_after_compaction() {
    let mut rows = MetadataPartitions::integer_names(
        ["p=001", "p=1", "p=2", "p=3", "p=__HIVE_DEFAULT_PARTITION__"]
            .map(String::from)
            .to_vec(),
    );
    rows.effective = set(&[1, 3], true);
    let stop = FileCancellation::new();
    assert_eq!(
        rows.rows(&stop)
            .map(|row| row.unwrap().remove(0))
            .collect::<Vec<_>>(),
        ["001", "1", "3", "__HIVE_DEFAULT_PARTITION__"]
    );
    stop.cancel();
    assert!(rows.rows(&stop).next().unwrap().is_err());
}

fn projected_storage() -> Storage {
    Storage {
        location: Some("s3://warehouse/orders/".into()),
        columns: None,
        input_format: None,
        output_format: None,
        compressed: None,
        serde: None,
        bucket_count: None,
        bucket_columns: None,
        sort_columns: None,
        parameters: None,
        skew: None,
        stored_as_subdirectories: None,
    }
}

#[test]
fn metadata_projection_iterates_names_even_without_any_file_format() {
    let plan = integers();
    let storage = projected_storage();
    let exact = set(&[1, 3], false);
    let projection = Projection::bind(
        &plan.keys,
        &Parameters::from([
            ("projection.p.type".into(), "integer".into()),
            ("projection.p.range".into(), "1,3".into()),
            ("projection.p.digits".into(), "3".into()),
        ]),
        &storage,
        &simplify(&exact, 1).unwrap(),
        "2026-01-01T00:00:00".parse().unwrap(),
    )
    .unwrap();
    let rows = MetadataPartitions {
        plan,
        origin: Origin::Projected(Box::new(projection)),
        effective: exact,
    };
    assert_eq!(
        rows.rows(&FileCancellation::new())
            .map(|row| row.unwrap().remove(0))
            .collect::<Vec<_>>(),
        ["001", "003"]
    );
}

fn set(values: &[i32], null: bool) -> Domains {
    let values = ValueSet::of_values(
        ConnectorValueType::Integer,
        values.iter().copied().map(Value::Integer).collect(),
    )
    .unwrap();
    Domains::with_column_domains(BTreeMap::from([("p".into(), Domain::new(values, null))])).unwrap()
}

#[test]
fn single_string_and_promised_integer_are_the_only_exact_parts_here() {
    let plan = integers();
    assert_eq!(plan.parts(&Domains::all(), true), None);
    assert_eq!(plan.parts(&set(&[7], false), false).unwrap(), [""]);
    assert_eq!(plan.parts(&set(&[7], false), true).unwrap(), ["7"]);
    for domain in [set(&[], true), set(&[7], true), set(&[7, 8], false)] {
        assert_eq!(plan.parts(&domain, true).unwrap(), [""]);
    }
    let text = super::super::tests::plan(KeyType::String);
    let raw = Domain::single_value(Value::Varchar("a/b +雪".into())).unwrap();
    let domain = Domains::with_column_domains(BTreeMap::from([("p".into(), raw)])).unwrap();
    assert_eq!(text.parts(&domain, false).unwrap(), ["a/b +雪"]);
    let date = Domain::single_value(Value::Date(20454)).unwrap();
    assert_eq!(spelling(&date, true).as_deref(), Some("2026-01-01"));
    assert_eq!(spelling(&date, false), None);
}

#[test]
fn abandon_the_eager_prefix_and_replay_only_the_compact_domain() {
    let stop = FileCancellation::new();
    let exact = set(&[1, 3], true);
    let compact = simplify(&exact, 1).unwrap();
    assert_eq!(simplify(&exact, 2).unwrap(), exact);
    let filter = PartitionFilter {
        split_predicate: None,
        summary: exact.clone(),
        predicate: Some(Arc::new(|values| Ok(values["p"].is_some()))),
    };
    for (eager, want) in [
        (2, vec!["p=001", "p=3"]),
        (
            1,
            vec!["p=001", "p=2", "p=3", "p=__HIVE_DEFAULT_PARTITION__"],
        ),
    ] {
        let plan = integers();
        let names = [
            "p=0",
            "p=001",
            "p=2",
            "p=3",
            "p=__HIVE_DEFAULT_PARTITION__",
            "p=4",
        ]
        .map(String::from)
        .to_vec();
        let origin = Origin::Metastore(names);
        let source = plan
            .select_names(
                &origin,
                exact.clone(),
                compact.clone(),
                &filter,
                eager,
                &stop,
            )
            .unwrap();
        let prepared = Prepared {
            plan,
            source,
            origin,
            limit: 2,
        };
        assert_eq!(
            prepared
                .names(&stop)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            want
        );
        assert_eq!(prepared.validate([1; 16], &[]).is_ok(), eager == 2);
        let discrete = prepared
            .discrete([1; 16], &[&Key([1; 16], Some(0))], &stop)
            .unwrap();
        assert_eq!(
            discrete.map(|d| d.rows),
            (eager == 2)
                .then(|| vec![vec![Some(Value::Integer(1))], vec![Some(Value::Integer(3))],])
        );
        assert!(
            prepared
                .validate([1; 16], &[&Key([1; 16], Some(0))])
                .is_ok()
        );
    }
}

#[test]
fn malformed_values_fail_when_the_matching_pass_reaches_them() {
    let stop = FileCancellation::new();
    let filter = PartitionFilter {
        split_predicate: None,
        summary: Domains::all(),
        predicate: None,
    };
    let names = ["p=1", "p=2", "p=broken"].map(String::from).to_vec();
    let plan = integers();
    let origin = Origin::Metastore(names);
    let run = |limit| {
        plan.select_names(
            &origin,
            Domains::all(),
            Domains::all(),
            &filter,
            limit,
            &stop,
        )
    };
    assert!(run(2).is_err());
    let source = run(1).unwrap();
    let prepared = Prepared {
        plan,
        source,
        origin,
        limit: 3,
    };
    let mut next = prepared.names(&stop);
    assert_eq!(next.next().unwrap().unwrap(), "p=1");
    assert_eq!(next.next().unwrap().unwrap(), "p=2");
    assert!(next.next().unwrap().is_err());
}

#[test]
fn a_queued_partition_is_checked_again_even_without_projected_keys() {
    let selected = Selected {
        name: "p=07".into(),
        directory: Directory::Data("s3://bucket/p=07".into()),
        values: Default::default(),
        sources: Default::default(),
        splittable: true,
    };
    let prepared = Prepared::queued_integer(&selected.name);
    assert!(prepared.allows(&selected, &set(&[7], false)).unwrap());
    assert!(!prepared.allows(&selected, &set(&[8], false)).unwrap());
    assert!(!prepared.allows(&selected, &Domains::none()).unwrap());
}

impl Prepared {
    // Static selection {1, 3} exceeds both thresholds. At enumeration
    // time the projected source replays the compact range [1, 3].
    pub(in crate::read) fn deferred_integer(limit: usize) -> (Self, Domains) {
        let plan = integers();
        let exact = set(&[1, 3], false);
        let compact = simplify(&exact, 1).unwrap();
        let projection = Projection::bind(
            &plan.keys,
            &Parameters::from([
                ("projection.p.type".into(), "integer".into()),
                ("projection.p.range".into(), "1,3".into()),
            ]),
            &Storage {
                location: Some("s3://one/orders/".into()),
                columns: Some(Vec::new()),
                input_format: Some("parquet.hive.MapredParquetInputFormat".into()),
                serde: Some(novarocks_hive_metastore::Serde {
                    library: Some("parquet.hive.serde.ParquetHiveSerDe".into()),
                    name: None,
                    parameters: None,
                }),
                ..projected_storage()
            },
            &compact,
            "2026-01-01T00:00:00".parse().unwrap(),
        )
        .unwrap();
        let origin = Origin::Projected(Box::new(projection));
        let filter = PartitionFilter {
            summary: exact.clone(),
            predicate: None,
            split_predicate: None,
        };
        let source = plan
            .select_names(
                &origin,
                exact.clone(),
                compact,
                &filter,
                1,
                &FileCancellation::new(),
            )
            .unwrap();
        assert!(matches!(source, Source::Deferred { .. }));
        (
            Self {
                plan,
                origin,
                source,
                limit,
            },
            exact,
        )
    }

    pub(in crate::read) fn queued_integer(name: &str) -> Self {
        Self {
            plan: integers(),
            limit: 1,
            origin: Origin::Metastore(vec![name.to_owned()]),
            source: Source::Deferred {
                compact: Domains::all(),
            },
        }
    }
}

// Observe the private distinction between a complete selection with no rows
// and a selection for which one requested key has no fixed value.
#[test]
fn discrete_predicates_preserve_key_pairs_order_nulls_and_empty_selections() {
    let stop = FileCancellation::new();
    let mut plan = integers();
    plan.keys.push(FieldRead {
        name: "q".into(),
        ordinal: 1,
        ..plan.keys[0].clone()
    });
    let origin = Origin::Metastore(vec![
        "p=1/q=7".into(),
        "p=2/q=__HIVE_DEFAULT_PARTITION__".into(),
    ]);
    let filter = PartitionFilter {
        summary: Domains::all(),
        predicate: None,
        split_predicate: None,
    };
    let source = plan
        .select_names(&origin, Domains::all(), Domains::all(), &filter, 2, &stop)
        .unwrap();
    let mut selection = Prepared {
        plan,
        origin,
        source,
        limit: 2,
    };
    let id = [2; 16];
    let p = Key(id, Some(0));
    let q = Key(id, Some(1));
    let data = Key(id, Some(2));
    let values = |s: &Prepared| s.discrete(id, &[&q, &p], &stop).unwrap().map(|d| d.rows);
    assert_eq!(
        values(&selection),
        Some(vec![
            vec![Some(Value::Integer(7)), Some(Value::Integer(1))],
            vec![None, Some(Value::Integer(2))],
        ])
    );
    let Source::Complete { tuples, .. } = &mut selection.source else {
        panic!("expected eager keys")
    };
    tuples[1].1.remove("q");
    assert!(values(&selection).is_none());
    selection.source = Source::Complete {
        tuples: vec![],
        enforced: Domains::none(),
    };
    assert_eq!(values(&selection), Some(vec![]));
    assert!(selection.discrete(id, &[&data], &stop).unwrap().is_none());
}
