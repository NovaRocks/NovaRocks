// SPDX-License-Identifier: Apache-2.0

//! Check the projection against the unprojected file, before creating the decoder.
use super::*;
use arrow_array::RecordBatch;
use novarocks_connector_types::{Bound, ConnectorValueType, Domain, Range, ValueSet};
use novarocks_fs::ParquetLeafPredicate;
use std::collections::BTreeMap;

fn requested(columns: &[FieldRead]) -> Requested<'_> {
    Requested {
        columns,
        split: Box::new(FileSplit {
            weight: SplitWeight::STANDARD,
            modified_ms: -123,
            partition: None,
            id: [1; 16],
            path: "s3://one/orders//new/f".into(),
            size: 100,
            start: 0,
            length: 100,
        }),
        by_name: true,
        zone: Zone::UTC,
    }
}

fn domains(entries: impl IntoIterator<Item = (usize, Domain)>) -> TupleDomain<Key> {
    TupleDomain::with_column_domains(
        entries
            .into_iter()
            .map(|(ordinal, domain)| (Key([1; 16], Some(ordinal)), domain))
            .collect(),
    )
    .unwrap()
}

struct AtOpen {
    covered: BTreeSet<Key>,
    current: TupleDomain<Key>,
}

impl DynamicFilter<Key> for AtOpen {
    fn columns_covered(&self) -> &BTreeSet<Key> {
        &self.covered
    }

    fn current_predicate(&self) -> TupleDomain<Key> {
        self.current.clone()
    }

    fn is_complete(&self) -> bool {
        false
    }

    fn is_awaitable(&self) -> bool {
        panic!("Hive must not wait again on the worker")
    }

    fn bounds_may_match(&self, key: &Key, bounds: &ColumnValueBounds) -> BoundsMatch {
        assert!(self.covered.contains(key));
        assert!(bounds.bounds_are_exact);
        assert_eq!(bounds.min, bounds.max);
        assert_eq!(bounds.value_count, Some(1));
        assert_eq!(bounds.null_count, Some(u64::from(bounds.min.is_none())));
        match &bounds.min {
            Some(ConnectorValue::Integer(2)) => BoundsMatch::Impossible,
            Some(ConnectorValue::Integer(1 | 3)) => BoundsMatch::Possible,
            _ => BoundsMatch::Unknown,
        }
    }
}

#[test]
fn opening_uses_the_prefilled_point_even_between_members_or_for_null() {
    let columns = [FieldRead {
        ordinal: 5,
        name: "day".into(),
        ty: PhysicalType::Partition(Scalar::Integer),
        paths: vec![],
    }];
    let check = |raw: &str, filter: &AtOpen| {
        let mut split = requested(&columns).split;
        split.partition = Some(partition::Selected {
            name: format!("day={raw}"),
            directory: Directory::Data("s3://one/orders".into()),
            splittable: true,
            values: BTreeMap::from([(5, raw.into())]),
            sources: BTreeMap::new(),
        });
        dynamic::before_open(&split, &columns, filter).map(|result| result.is_some())
    };
    let ty = ConnectorValueType::Integer;
    let range = Range::try_new(
        ty,
        Bound::Inclusive(ConnectorValue::Integer(1)),
        Bound::Inclusive(ConnectorValue::Integer(3)),
    )
    .unwrap();
    let mut filter = AtOpen {
        covered: BTreeSet::from([Key([1; 16], Some(5))]),
        current: domains([(
            5,
            Domain::new(ValueSet::of_ranges(ty, vec![range]).unwrap(), false),
        )]),
    };
    assert!(check("001", &filter).unwrap());
    assert!(!check("002", &filter).unwrap());
    assert!(!check("004", &filter).unwrap());
    assert!(!check(r"\N", &filter).unwrap());
    assert!(check("invalid", &filter).is_err());
    filter.current = domains([(5, Domain::only_null(ty))]);
    assert!(check(r"\N", &filter).unwrap());
    assert!(check("__HIVE_DEFAULT_PARTITION__", &filter).unwrap());
    assert!(!check("1", &filter).unwrap());
    filter.current = domains([(5, Domain::single_value(ConnectorValue::BigInt(1)).unwrap())]);
    assert!(check("2", &filter).unwrap());
    filter.current = TupleDomain::none();
    assert!(!check("3", &filter).unwrap());
    filter.current = TupleDomain::all();
    // A snapshot may lack an enclosing domain even though the membership
    // index can still answer point queries on this scan.
    assert!(!check("002", &filter).unwrap());
    filter.covered = BTreeSet::from([Key([2; 16], Some(5))]);
    assert!(check("002", &filter).unwrap());
}

#[test]
fn dynamic_domains_follow_bound_scalar_leaves_and_skip_unsafe_conversions() {
    let schema = SchemaDescriptor::new(Arc::new(
        parquet::schema::parser::parse_message_type(
            "message t {
                optional group prefix { optional int32 a; optional int32 b; }
                optional int32 amount;
                optional binary code (UTF8);
                optional binary old_number (UTF8);
                optional int64 label;
            }",
        )
        .unwrap(),
    ));
    let field = |ordinal, name: &str, scalar| FieldRead {
        paths: vec![],
        name: name.into(),
        ordinal,
        ty: PhysicalType::File(HiveType::Scalar(scalar)),
    };
    let amount = field(0, "amount", Scalar::Bigint);
    let columns = [
        field(1, "added", Scalar::Bigint),
        field(2, "code", Scalar::Varchar(3)),
        field(3, "old_number", Scalar::Bigint),
        field(4, "label", Scalar::String),
        amount.clone(),
        amount,
    ];
    let mut input = requested(&columns);
    input.split.partition = Some(partition::Selected {
        name: "day=1".into(),
        directory: Directory::Data("s3://one/orders".into()),
        splittable: true,
        values: BTreeMap::new(),
        sources: BTreeMap::from([
            (0, HiveType::Scalar(Scalar::Integer)),
            (3, HiveType::Scalar(Scalar::String)),
        ]),
    });
    let projection = Projection::bind(&schema, input).unwrap();
    let number = Domain::single_value(ConnectorValue::BigInt(8)).unwrap();
    let text = Domain::single_value(ConnectorValue::Varchar("123".into())).unwrap();
    let current = domains([
        (0, number.clone()),
        (1, number.clone()),
        (2, text.clone()),
        // Invalid text can become NULL even when every stored value is non-null.
        (3, Domain::only_null(ConnectorValueType::BigInt)),
        (4, text.clone()),
    ]);
    assert_eq!(
        projection
            .leaf_predicates([1; 16], &columns, &current)
            .as_ref(),
        [ParquetLeafPredicate::new(2, number)]
    );
    assert!(
        projection
            .leaf_predicates([1; 16], &columns, &domains([(0, text)]))
            .is_empty()
    );
}

fn hidden(column: Hidden) -> FieldRead {
    FieldRead {
        ordinal: 3 + Hidden::fields(true)
            .iter()
            .position(|h| *h == column)
            .unwrap(),
        name: column.name().into(),
        paths: Vec::new(),
        ty: PhysicalType::Hidden(column),
    }
}

#[test]
fn file_prefill_rejects_mismatched_or_out_of_range_facts() {
    let schema = SchemaDescriptor::new(Arc::new(
        parquet::schema::parser::parse_message_type("message t { optional int64 id; }").unwrap(),
    ));
    let mut property = hidden(Hidden::Path);
    property.ty = PhysicalType::Property;
    assert!(Projection::bind(&schema, requested(&[property])).is_err());
    let mut file = requested(&[]).split;
    assert!(file.hidden(Hidden::Partition).is_err());
    file.size = i64::MAX as u64 + 1;
    assert!(file.hidden(Hidden::Size).is_err());
    for time in [i64::MAX, 1 << 51] {
        file.modified_ms = time;
        assert!(file.hidden(Hidden::Modified).is_err());
    }
}
#[test]
fn projected_roots_are_unique_and_output_order_is_preserved() {
    let schema = SchemaDescriptor::new(Arc::new(
        parquet::schema::parser::parse_message_type(
            "message orders {optional int64 amount; optional binary NOTE (UTF8);}",
        )
        .unwrap(),
    ));
    let note = FieldRead {
        paths: Vec::new(),
        name: "note".into(),
        ordinal: 0,
        ty: PhysicalType::File(HiveType::Scalar(Scalar::String)),
    };
    let amount = FieldRead {
        paths: Vec::new(),
        name: "amount".into(),
        ordinal: 1,
        ty: PhysicalType::File(HiveType::Scalar(Scalar::Bigint)),
    };
    let p = Projection::bind(&schema, requested(&[note.clone(), amount.clone(), note])).unwrap();
    assert_eq!(p.leaves, [0, 1]);
    assert!(matches!(
        p.output.as_slice(),
        [
            Output::File(nested::Node::Leaf(1, _)),
            Output::File(nested::Node::Leaf(0, _)),
            Output::File(nested::Node::Leaf(1, _))
        ]
    ));
    assert!(
        Projection::bind(&schema, requested(&[]))
            .unwrap()
            .leaves
            .is_empty()
    );
    let wrong = FieldRead {
        paths: Vec::new(),
        ty: PhysicalType::File(HiveType::Scalar(Scalar::Boolean)),
        ..amount
    };
    assert!(Projection::bind(&schema, requested(&[wrong])).is_err());
}

use novarocks_connector_api::connector::{
    ConnectorReservationBackend, ConnectorResourceCheckpoint, ConnectorResourceLedger,
};
use novarocks_connector_types::ConnectorError;
use std::sync::atomic::{AtomicU64, Ordering};

struct Ledger {
    retained: Arc<AtomicU64>,
}

impl ConnectorResourceLedger for Ledger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(9))
    }

    fn try_reserve(
        &self,
        _class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        self.retained.fetch_add(bytes, Ordering::AcqRel);
        Ok(Box::new(TestReservation {
            bytes,
            retained: Arc::clone(&self.retained),
        }))
    }
}

struct TestReservation {
    bytes: u64,
    retained: Arc<AtomicU64>,
}

impl ConnectorReservationBackend for TestReservation {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        self.retained.fetch_add(additional, Ordering::AcqRel);
        self.bytes += additional;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        let released = self.bytes - bytes;
        self.retained.fetch_sub(released, Ordering::AcqRel);
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for TestReservation {
    fn drop(&mut self) {
        self.retained.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[tokio::test]
async fn a_real_file_preserves_duplicates_nulls_and_the_physical_count() {
    use arrow_array::{Array, Int64Array, StringArray, StringViewArray};
    use novarocks_connector_types::StorageAccessDomainId;
    use novarocks_fs::{FileReadContext, FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};
    use parquet::arrow::ArrowWriter;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders");
    let path = path.to_str().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("amount", DataType::Int64, false),
        Field::new("note", DataType::Utf8, true),
    ]));
    let mut data = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut data, schema.clone(), None).unwrap();
    for (amount, notes) in [
        (vec![3, 3], vec![None, None]),
        (vec![8], vec![Some("NULL")]),
    ] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(amount)),
                Arc::new(StringArray::from(notes)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    let meta = writer.close().unwrap();
    let boundary = meta.row_group(1).column(0).byte_range().0;
    let size = data.len() as u64;
    let data = bytes::Bytes::from(data);
    std::fs::write(path, &data).unwrap();
    let access = FsAccessResolver::new()
        .resolve_location(StorageAccessDomainId::from_bytes([7; 32]), path, None)
        .unwrap();
    let file = access
        .bind(0, FileIdentity::new(path, size, Some(-123)))
        .unwrap();
    let rt = tokio::runtime::Handle::current();
    let cx = FileReadContext {
        runtime: Arc::new(TokioFileIoRuntime::new(rt.clone())),
        io_spawner: Arc::new(TokioFileIoSpawner::new(rt)),
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: None,
        range: None,
    };
    let retained = Arc::<AtomicU64>::default();
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger {
        retained: retained.clone(),
    }));
    let amount = FieldRead {
        paths: Vec::new(),
        name: "amount".into(),
        ordinal: 0,
        ty: PhysicalType::File(HiveType::Scalar(Scalar::Bigint)),
    };
    let note = FieldRead {
        paths: Vec::new(),
        name: "note".into(),
        ordinal: 1,
        ty: PhysicalType::File(HiveType::Scalar(Scalar::String)),
    };
    let file_columns = Hidden::fields(true)
        .iter()
        .copied()
        .map(hidden)
        .collect::<Vec<_>>();
    let mut with_amount = file_columns.clone();
    with_amount.push(amount.clone());
    for columns in [
        vec![],
        vec![note.clone()],
        vec![note.clone(), amount.clone(), amount.clone()],
        file_columns,
        with_amount,
    ] {
        let mut total = 0;
        for (start, len, expected) in [(0, boundary, 2), (boundary, size - boundary, 1)] {
            let progress = Mutex::new(Progress::default());
            let mut input = requested(&columns);
            input.split.path = path.into();
            input.split.size = size;
            input.split.start = start;
            input.split.length = len;
            if columns
                .iter()
                .any(|c| matches!(c.ty, PhysicalType::Hidden(_)))
            {
                input.zone = Zone::parse(Some("Asia/Shanghai")).unwrap();
                input.split.partition = Some(partition::Selected {
                    name: "p=007".into(),
                    directory: Directory::Data(dir.path().to_str().unwrap().into()),
                    splittable: true,
                    values: Default::default(),
                    sources: Default::default(),
                });
            }
            let mut reader = Reader::open(
                file.clone(),
                FileReadRange::bounded(start, len).unwrap(),
                ParquetSettings::parse(&Default::default()).unwrap(),
                cx.clone(),
                input,
                TupleDomain::all(),
                &resources,
            )
            .await
            .unwrap();
            let mut seen = 0;
            while let Some(page) = reader.next(&resources, &progress).await.unwrap() {
                let n = page.position_count();
                seen += n;
                if columns.is_empty() {
                    let count = page
                        .block(0)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    assert_eq!(count.len(), n);
                    assert_eq!(count.null_count(), 0);
                } else if matches!(columns[0].ty, PhysicalType::Hidden(_)) {
                    assert_eq!(reader.projection.leaves.len(), columns.len() - 4);
                    let paths = page
                        .block(0)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    let sizes = page
                        .block(1)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let times = page
                        .block(2)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<FixedSizeBinaryArray>()
                        .unwrap();
                    let parts = page
                        .block(3)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    for row in 0..n {
                        assert_eq!(paths.value(row), path);
                        assert_eq!(sizes.value(row), size as i64);
                        assert_eq!(parts.value(row), "p=007");
                        assert_eq!(
                            TemporalValue::from_fixed_carrier(
                                Hidden::modified_type(),
                                times.value(row)
                            )
                            .unwrap(),
                            TemporalValue::TimestampWithTimeZone {
                                instant: TemporalMicros::whole_micros(-123_000),
                                zone: TimeZoneKey::UTC,
                            }
                        );
                    }
                    if columns.len() == 5 {
                        let values = page
                            .block(4)
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        assert!(
                            values
                                .values()
                                .iter()
                                .all(|&v| v == if start == 0 { 3 } else { 8 })
                        );
                    }
                } else {
                    let note = page
                        .block(0)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    if start == 0 {
                        assert_eq!(note.null_count(), n);
                    } else {
                        assert_eq!(note.value(0), "NULL");
                    }
                    if columns.len() == 3 {
                        for i in [1, 2] {
                            let a = page
                                .block(i)
                                .unwrap()
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap();
                            assert!(
                                a.values()
                                    .iter()
                                    .all(|&value| value == if start == 0 { 3 } else { 8 })
                            );
                        }
                    }
                }
            }
            assert_eq!(seen, expected);
            total += seen;
            let metrics = progress.into_inner().unwrap().metrics;
            assert!(metrics.completed_bytes > 0);
            assert_eq!(metrics.completed_positions, expected as u64);
            drop(reader);
            assert_eq!(retained.load(Ordering::Acquire), 0);
        }
        assert_eq!(total, 3);
    }
    // Both row groups belong to this range. Only the opening predicate can
    // remove one. A later change to the driver cannot replace the reader.
    let columns = [note, amount];
    for (current, positions, groups) in [
        (TupleDomain::all(), 3, 2),
        (
            domains([(0, Domain::single_value(ConnectorValue::BigInt(8)).unwrap())]),
            1,
            1,
        ),
        (
            domains([(1, Domain::only_null(ConnectorValueType::Varchar))]),
            2,
            1,
        ),
    ] {
        let mut filter = AtOpen {
            covered: BTreeSet::from([Key([1; 16], Some(0)), Key([1; 16], Some(1))]),
            current,
        };
        let input = requested(&columns);
        let selected = dynamic::before_open(&input.split, &columns, &filter)
            .unwrap()
            .unwrap();
        let mut reader = Reader::open(
            file.clone(),
            FileReadRange::WholeFile,
            ParquetSettings::parse(&Default::default()).unwrap(),
            cx.clone(),
            input,
            selected,
            &resources,
        )
        .await
        .unwrap();
        filter.current = TupleDomain::none();
        assert!(
            dynamic::before_open(&requested(&columns).split, &columns, &filter)
                .unwrap()
                .is_none()
        );
        let progress = Mutex::new(Progress::default());
        let mut seen = 0;
        while let Some(page) = reader.next(&resources, &progress).await.unwrap() {
            seen += page.position_count();
        }
        assert_eq!(seen, positions);
        let metrics = progress.into_inner().unwrap().metrics.file;
        assert_eq!(metrics.row_groups_read, groups);
        assert_eq!(metrics.row_groups_pruned, 2 - groups);
    }
    std::fs::write(path, vec![0; data.len()]).unwrap();
    assert!(
        Reader::open(
            file,
            FileReadRange::WholeFile,
            ParquetSettings::parse(&Default::default()).unwrap(),
            cx,
            requested(&[]),
            TupleDomain::all(),
            &resources
        )
        .await
        .is_err()
    );
    assert_eq!(retained.load(Ordering::Acquire), 0);
}

#[test]
fn exact_name_wins_and_missing_columns_retain_the_target_layout() {
    let schema=SchemaDescriptor::new(Arc::new(parquet::schema::parser::parse_message_type(
        "message orders {optional boolean AMOUNT; optional int32 other; optional int64 amount;}"
    ).unwrap()));
    let columns = [
        FieldRead {
            paths: Vec::new(),
            name: "amount".into(),
            ordinal: 1,
            ty: PhysicalType::File(HiveType::Scalar(Scalar::Bigint)),
        },
        FieldRead {
            paths: Vec::new(),
            name: "added".into(),
            ordinal: 3,
            ty: PhysicalType::File(HiveType::Scalar(Scalar::Decimal(8, 2))),
        },
    ];
    let by_name = Projection::bind(&schema, requested(&columns)).unwrap();
    assert_eq!(by_name.leaves, [2]);
    assert!(matches!(
        by_name.output[1],
        Output::File(nested::Node::Missing(DataType::Decimal128(8, 2)))
    ));
    let positional = Projection::bind(
        &schema,
        Requested {
            by_name: false,
            ..requested(&columns)
        },
    )
    .unwrap();
    assert_eq!(positional.leaves, [1]);
}

#[test]
fn nested_names_are_rebound_per_footer_even_with_positional_roots() {
    let field = |paths| FieldRead {
        ordinal: 0,
        name: "customer".into(),
        paths,
        ty: PhysicalType::File(
            HiveType::parse(
                "struct<id:bigint,location:struct<city:string,region:string>>",
                "MILLISECONDS",
            )
            .unwrap()
            .unwrap(),
        ),
    };
    for (message, id, city, region) in [
        (
            "message t {optional group old {optional boolean ID; optional group Location {optional binary REGION;optional binary city;} optional int64 id;}}",
            3,
            2,
            1,
        ),
        (
            "message t {optional group old {optional int32 ID;optional group location {optional binary CITY;optional binary region;}}}",
            0,
            1,
            2,
        ),
    ] {
        let schema = SchemaDescriptor::new(Arc::new(
            parquet::schema::parser::parse_message_type(message).unwrap(),
        ));
        let selected = |columns: &[FieldRead]| {
            Projection::bind(
                &schema,
                Requested {
                    by_name: false,
                    ..requested(columns)
                },
            )
            .unwrap()
            .leaves
        };
        let narrow = field(vec![vec![1, 0]]);
        assert_eq!(selected(&[narrow.clone(), narrow.clone()]), [city]);
        assert_eq!(selected(&[field(vec![vec![0]])]), [id]);
        let mut siblings = vec![city, region];
        siblings.sort_unstable();
        assert_eq!(selected(&[narrow, field(vec![vec![1]])]), siblings);
        let mut all = vec![id, city, region];
        all.sort_unstable();
        assert_eq!(selected(&[field(vec![])]), all);
    }
}

#[test]
fn static_file_domains_preserve_edges_and_nulls_across_transport_and_dynamic_intersection() {
    use crate::read::predicate::FileDomains;
    let ty = ConnectorValueType::BigInt;
    let range = Range::try_new(
        ty,
        Bound::Exclusive(ConnectorValue::BigInt(5)),
        Bound::Inclusive(ConnectorValue::BigInt(9)),
    )
    .unwrap();
    let allowed = Domain::new(ValueSet::of_ranges(ty, vec![range]).unwrap(), true);
    let summary = TupleDomain::with_column_domains(BTreeMap::from([
        ("amount".to_owned(), allowed.clone()),
        (
            "short".to_owned(),
            Domain::only_null(ConnectorValueType::Varchar),
        ),
    ]))
    .unwrap();
    let field = |ordinal, name: &str, scalar| FieldRead {
        ordinal,
        name: name.into(),
        paths: vec![],
        ty: PhysicalType::File(HiveType::Scalar(scalar)),
    };
    let columns = [
        field(3, "short", Scalar::Varchar(4)),
        field(8, "amount", Scalar::Bigint),
    ];
    let projected = FileDomains::project(&columns, &summary);
    let delivered: FileDomains =
        serde_json::from_slice(&serde_json::to_vec(&projected).unwrap()).unwrap();
    let combine = |domain| {
        delivered
            .intersect([1; 16], domains([(8, domain)]))
            .unwrap()
    };
    assert_eq!(
        delivered.intersect([1; 16], TupleDomain::all()).unwrap(),
        domains([(8, allowed)])
    );
    assert!(combine(Domain::single_value(ConnectorValue::BigInt(5)).unwrap()).is_none());
    for keep in [
        Domain::single_value(ConnectorValue::BigInt(9)).unwrap(),
        Domain::only_null(ty),
    ] {
        assert_eq!(combine(keep.clone()), domains([(8, keep)]));
    }
}
