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

//! Which leaf a table condition is judged on, and which row groups a split
//! then prepares, reads and leaves alone.
//!
//! The reads are observed through the bytes that reach storage. Every row
//! group of the fixture has its own size, so a sum names the groups in it.

use arrow::array::{Date32Array, Int32Array};
use novarocks_connector_api::connector::{ConnectorIoBytes, ConnectorRequestContext};
use novarocks_connector_types::{Range, ValueSet};

use super::super::super::schema_binding::take_scan_column_bindings;
use super::*;
use crate::iceberg::spec::Literal;

const PAYLOAD: i32 = 1;
const ID: i32 = 2;
const DAY: i32 = 3;

fn days_schema() -> IcebergSchema {
    let field = |id, name, ty| Arc::new(NestedField::optional(id, name, Type::Primitive(ty)));
    IcebergSchema::builder()
        .with_fields(vec![
            field(PAYLOAD, "payload", PrimitiveType::String),
            field(ID, "id", PrimitiveType::Long),
            field(DAY, "d_dom", PrimitiveType::Int),
        ])
        .build()
        .expect("table schema")
}

fn identified(field: Field, id: i32) -> Field {
    field.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())])
}

/// Four row groups of three rows, whose `id` is the row's file position. Only
/// the second and the fourth can hold a day in 1..=3 or 25..=28.
fn write_days(path: &Path, payload_bytes: [usize; 4]) -> u64 {
    let schema = Arc::new(ArrowSchema::new(vec![
        identified(Field::new("payload", DataType::Utf8, true), PAYLOAD),
        identified(Field::new("id", DataType::Int64, true), ID),
        identified(Field::new("d_dom", DataType::Int32, true), DAY),
    ]));
    let days = [
        [Some(10), Some(15), Some(20)],
        [Some(1), Some(3), Some(4)],
        [None; 3],
        [Some(24), Some(25), Some(28)],
    ];
    let groups = days.iter().zip(payload_bytes).enumerate();
    let groups = groups.map(|(group, (days, payload))| {
        let first = 3 * group as i64;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["x".repeat(payload); 3])),
            Arc::new(Int64Array::from_iter_values(first..first + 3)),
            Arc::new(Int32Array::from(days.to_vec())),
        ];
        RecordBatch::try_new(Arc::clone(&schema), columns).expect("row group")
    });
    write_groups(path, &groups.collect::<Vec<_>>())
}

fn write_groups(path: &Path, groups: &[RecordBatch]) -> u64 {
    let properties = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    let file = fs::File::create(path).expect("create data file");
    let mut writer =
        ArrowWriter::try_new(file, groups[0].schema(), Some(properties)).expect("parquet writer");
    for group in groups {
        writer.write(group).expect("write row group");
        writer.flush().expect("close row group");
    }
    writer.close().expect("close parquet writer");
    fs::metadata(path).expect("stat data file").len()
}

fn ranges(ty: ConnectorValueType, bounds: Vec<(Bound, Bound)>) -> Domain {
    let ranges = bounds
        .into_iter()
        .map(|(low, high)| Range::try_new(ty, low, high).expect("range"))
        .collect();
    Domain::new(ValueSet::of_ranges(ty, ranges).expect("value set"), false)
}

fn between(low: i32, high: i32) -> (Bound, Bound) {
    let bound = |day| Bound::Inclusive(ConnectorValue::Integer(day));
    (bound(low), bound(high))
}

fn on(
    schema: &IcebergSchema,
    field_id: i32,
    domain: Domain,
) -> (IcebergColumnHandle, TupleDomain<IcebergColumnHandle>) {
    let column = IcebergColumnHandle::base_column_of(schema, field_id).expect("column");
    let predicate = TupleDomain::with_column_domains([(column.clone(), domain)].into())
        .expect("satisfiable predicate");
    (column, predicate)
}

fn columns_of(schema: &IcebergSchema, ids: &[i32]) -> Vec<IcebergColumnHandle> {
    ids.iter()
        .map(|&id| IcebergColumnHandle::base_column_of(schema, id).expect("column"))
        .collect()
}

/// The days file read under the condition of the row-group example.
struct Days {
    harness: Harness,
    schema: IcebergSchema,
    accepted: ConnectorIoBytes,
    storage: ConnectorIoBytes,
    seen: std::cell::Cell<u64>,
    /// Bytes of the projected chunks of each row group, payload first.
    chunks: Vec<[u64; 3]>,
}

impl Days {
    fn large() -> Self {
        Self::of([20_000, 30_000, 41_000, 53_000])
    }

    fn small() -> Self {
        Self::of([200, 300, 410, 530])
    }

    fn of(payload_bytes: [usize; 4]) -> Self {
        Self::from_file(
            harness_of(|path| write_days(path, payload_bytes)),
            days_schema(),
        )
    }

    fn from_file(mut harness: Harness, schema: IcebergSchema) -> Self {
        let storage = ConnectorIoBytes::default();
        let accepted = ConnectorIoBytes::default();
        let request = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request")
        .with_physical_read_bytes(
            accepted.child_with_read_sources(ConnectorIoBytes::default(), storage.clone()),
        );
        harness.binding = harness.binding.for_request(request);
        let spawner = Arc::clone(&harness.context.io_spawner);
        route_through(&mut harness, spawner);
        let file = fs::File::open(&harness.file_name).expect("open data file");
        let reader =
            parquet::file::reader::SerializedFileReader::new(file).expect("parquet footer");
        let chunks = parquet::file::reader::FileReader::metadata(&reader)
            .row_groups()
            .iter()
            .map(|group| std::array::from_fn(|leaf| group.column(leaf).byte_range().1))
            .collect();
        Self {
            harness,
            schema,
            accepted,
            storage,
            seen: std::cell::Cell::new(0),
            chunks,
        }
    }

    /// Bytes read from storage since the last call.
    fn read(&self) -> u64 {
        let total = self.storage.snapshot().expect("complete byte count");
        total - self.seen.replace(total)
    }

    fn group(&self, group: usize) -> u64 {
        self.chunks[group].iter().sum()
    }

    fn bound(&self, split: &IcebergSplit, relation: &IcebergReadRelation) -> BoundFile {
        let h = &self.harness;
        h._runtime
            .block_on(h.footers.bind_data(
                &h.binding,
                &h.context,
                &h.file_name,
                h.file_size,
                relation.live_file(split),
            ))
            .unwrap()
    }

    fn footer(&self) -> ParquetMetadataInspection {
        let harness = &self.harness;
        let access = harness.binding.resolve_access(&harness.file_name).unwrap();
        let footer = harness.footers.footer_async(
            &access,
            &harness.context,
            &harness.file_name,
            harness.file_size,
            SCAN_POLICY,
        );
        harness._runtime.block_on(footer).expect("footer")
    }

    fn handle(&self) -> IcebergTableHandle {
        self.handle_for(ranges(
            ConnectorValueType::Integer,
            vec![between(1, 3), between(25, 28)],
        ))
    }

    fn handle_for(&self, days: Domain) -> IcebergTableHandle {
        table_handle_with_predicate(&self.schema, on(&self.schema, DAY, days).1)
    }

    /// `id` first, for reading results; the file stores the payload first.
    fn columns(&self) -> Vec<IcebergColumnHandle> {
        columns_of(&self.schema, &[ID, PAYLOAD, DAY])
    }

    fn whole_file(&self) -> IcebergSplit {
        self.with_deletes(Vec::new())
    }

    fn with_deletes(&self, deletes: Vec<IcebergDeleteFile>) -> IcebergSplit {
        build_split(
            &self.harness.file_name,
            SplitOptions {
                deletes,
                ..SplitOptions::whole_file(self.harness.file_size, 12)
            },
        )
    }

    /// The split that owns exactly the given row groups.
    fn range_of(&self, first: usize, last: usize) -> IcebergSplit {
        let start = self.harness.offsets[first];
        let end = self.harness.offsets.get(last + 1).copied();
        let end = end.unwrap_or(self.harness.file_size);
        build_split(
            &self.harness.file_name,
            SplitOptions {
                start: start as i64,
                length: (end - start) as i64,
                ..SplitOptions::whole_file(self.harness.file_size, 12)
            },
        )
    }

    /// Prepare the split's first input the way a waiting split does.
    fn first_input(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
    ) -> Option<PreparedFileInput> {
        self.first_input_for(split, handle, &self.columns())
    }

    fn first_input_for(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        columns: &[IcebergColumnHandle],
    ) -> Option<PreparedFileInput> {
        let relation = IcebergReadRelation::of_table(handle, 0).expect("relation");
        let verified = self
            .harness
            ._runtime
            .block_on(relation.prepare_deletes(split, &self.harness.context))
            .expect("verified keys");
        let file = self.bound(split, &relation);
        let h = &self.harness;
        let footer = h
            ._runtime
            .block_on(
                h.footers
                    .bound_footer(file.clone(), &h.context, SCAN_POLICY),
            )
            .unwrap();
        let planned = plan_iceberg_prepared_input(PreparedInputRequest {
            verified: &verified,
            relation: &relation,
            split,
            columns,
            delete_mode: &DeleteEvaluationMode::ExcludeDeleted,
            footer: &footer,
            file,
            context: self.harness.context.clone(),
            budget: crate::file_reader::default_reader_sizing(),
            reader_options: exact_reads(),
            parquet_policy: SCAN_POLICY,
        })
        .expect("plan first input")?;
        Some(self.fetch(planned))
    }

    fn fetch(&self, planned: PlannedInput) -> PreparedFileInput {
        let planned = Mutex::new(Some(planned));
        let planner = Arc::new(move |_| Ok(planned.lock().expect("planned input").take()));
        let mut candidate = PreparedRangeCandidate::new(self.harness.context.clone(), planner)
            .expect("a range service");
        wait_until_ready(|| candidate.advance(PREPARATION_CAPACITY));
        candidate.take_ready().expect("prepared").expect("input")
    }

    fn open(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        opening: Opening,
    ) -> DrivenStream<'_> {
        self.harness
            .open_page_source(split, handle, &self.columns(), opening)
            .expect("page source")
    }

    /// The split's reader itself, for the facts a page stream does not report.
    fn reader(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        opening: Opening,
    ) -> IcebergDataPageSource {
        let relation = IcebergReadRelation::of_table(handle, 0).expect("relation");
        let columns = self.columns();
        let request = self.harness.request(&relation, split, &columns, opening);
        let admitted = admit_split(&request).expect("admitted split");
        DataSplitRequest::of(request).into_source(
            admitted,
            None,
            Arc::new(SuccessorPreparationGroup::new()),
        )
    }

    fn filter(&self) -> Arc<TestDynamicFilter> {
        TestDynamicFilter::new(ID, &self.schema)
    }
}

const PREPARATION_CAPACITY: u64 = 2 * 1024 * 1024;

/// Nearby ranges stay apart, so that a read names the group it is for.
fn exact_reads() -> FileReaderOptions {
    FileReaderOptions {
        coalesce_reads: false,
        ..FileReaderOptions::default()
    }
}

fn opening(filter: &Arc<TestDynamicFilter>, prepared_input: Option<PreparedFileInput>) -> Opening {
    Opening {
        reader_options: exact_reads(),
        dynamic_filter: Arc::clone(filter) as Arc<IcebergDynamicFilter>,
        prepared_input,
        ..Opening::default()
    }
}

fn wait_until_ready(
    mut advance: impl FnMut() -> Result<ConnectorPreparationProgress, ConnectorError>,
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while advance().expect("preparation") != ConnectorPreparationProgress::Ready {
        assert!(Instant::now() < deadline, "preparation did not finish");
        std::thread::yield_now();
    }
}

fn next_ids(source: &mut DrivenStream<'_>) -> Vec<i64> {
    page_ids(source.next_page().expect("page").expect("another page"))
}

// ------------------------------------------------ the leaf of a condition

fn bound_predicates(
    footer: &ParquetMetadataInspection,
    schema: &IcebergSchema,
    column: IcebergColumnHandle,
    predicate: &TupleDomain<IcebergColumnHandle>,
) -> Vec<ParquetLeafPredicate> {
    let binding = bind_scan_columns(IcebergSchemaBindingRequest {
        table_version: Some(crate::iceberg::spec::FormatVersion::V3),
        table_schema: schema,
        file_schema: footer.schema(),
        name_mapping: None,
        partition_spec: None,
        partition_values: None,
        columns: &[column],
    })
    .expect("binding");
    binding.leaf_predicates(
        predicate,
        footer.raw_metadata().file_metadata().schema_descr(),
    )
}

#[test]
fn a_condition_carries_its_leaf_and_whole_domain_and_selects_row_groups() {
    let days = Days::large();
    let footer = days.footer();
    let ty = ConnectorValueType::Integer;
    let sides = ranges(ty, vec![between(1, 3), between(25, 28)]);
    let sides_or_null = Domain::new(sides.values().clone(), true);
    let null_only = Domain::new(ValueSet::none(ty), true);
    for (domain, expected) in [
        (sides, vec![1, 3]),
        (sides_or_null, vec![1, 2, 3]),
        (null_only, vec![2]),
    ] {
        let (column, predicate) = on(&days.schema, DAY, domain.clone());
        let predicates = bound_predicates(&footer, &days.schema, column, &predicate);
        assert_eq!(predicates, [ParquetLeafPredicate::new(2, domain)]);
        let candidates = footer
            .candidate_row_groups(FileReadRange::WholeFile, &predicates)
            .expect("candidates");
        assert_eq!(candidates, expected, "{predicates:?}");
    }
}

#[test]
fn a_renamed_column_is_judged_on_its_own_leaf_in_epoch_days() {
    // `renamed` was `day` when the file was written. Another column has taken
    // the old name since, and its values would exclude the matching group.
    let stored = Arc::new(ArrowSchema::new(vec![
        identified(Field::new("renamed", DataType::Date32, true), 8),
        identified(Field::new("day", DataType::Date32, true), 7),
        identified(Field::new("id", DataType::Int64, true), 1),
    ]));
    let group = |decoy: i32, days: [i32; 2], first: i64| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Date32Array::from(vec![decoy; 2])),
            Arc::new(Date32Array::from(days.to_vec())),
            Arc::new(Int64Array::from(vec![first, first + 1])),
        ];
        RecordBatch::try_new(Arc::clone(&stored), columns).expect("row group")
    };
    let groups = [
        group(30_000, [19_998, 19_999], 0),
        group(1, [19_999, 20_000], 2),
    ];
    let harness = harness_of(|path| write_groups(path, &groups));
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                7,
                "renamed",
                Type::Primitive(PrimitiveType::Date),
            )),
        ])
        .build()
        .expect("table schema");
    let from = Bound::Inclusive(ConnectorValue::Date(20_000));
    let domain = ranges(ConnectorValueType::Date, vec![(from, Bound::Unbounded)]);
    let (column, predicate) = on(&schema, 7, domain);
    let handle = table_handle_with_predicate(&schema, predicate);
    let split = build_split(
        &harness.file_name,
        SplitOptions::whole_file(harness.file_size, 4),
    );
    let columns = [columns_of(&schema, &[1]), vec![column]].concat();
    let mut source = harness.page_source(&split, &handle, &columns).unwrap();
    assert_eq!(drain_ids(&mut source), [3]);
    let file = source.metrics().file;
    assert_eq!((file.row_groups_read, file.row_groups_pruned), (1, 1));
}

#[test]
fn a_file_without_field_ids_is_judged_through_the_name_mapping() {
    let stored = Arc::new(ArrowSchema::new(vec![
        Field::new("other", DataType::Int64, true),
        Field::new("legacy_id", DataType::Int64, true),
    ]));
    let group = |ids: [i64; 2]| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![-1; 2])),
            Arc::new(Int64Array::from(ids.to_vec())),
        ];
        RecordBatch::try_new(Arc::clone(&stored), columns).expect("row group")
    };
    let harness = harness_of(|path| write_groups(path, &[group([1, 2]), group([3, 4])]));
    let schema = iceberg_schema();
    let four = Domain::single_value(ConnectorValue::BigInt(4)).unwrap();
    let handle = table_handle_with_predicate(&schema, on(&schema, 1, four).1);
    let mut relation = IcebergReadRelation::of_table(&handle, 0).expect("relation");
    relation.name_mapping = parse_name_mapping(Some(
        r#"[{"field-id":1,"names":["id","legacy_id"]},{"field-id":2,"names":["region"]}]"#,
    ))
    .expect("name mapping");
    let split = build_split(
        &harness.file_name,
        SplitOptions::whole_file(harness.file_size, 4),
    );
    let (host, turn) = connector_test_turn();
    let columns = id_column(&schema);
    let request = harness.request(&relation, &split, &columns, Opening::default());
    let stream = create_iceberg_page_stream(request, &turn).expect("page stream");
    let mut source = DrivenStream::new(&harness._runtime, stream, host);
    assert_eq!(drain_ids(&mut source), [4]);
    let file = source.metrics().file;
    assert_eq!((file.row_groups_read, file.row_groups_pruned), (1, 1));
}

/// Dropping a column and adding one of the same name makes a new field that
/// the old files do not store, whatever their statistics say of the old one.
#[test]
fn a_readded_column_is_not_judged_by_the_old_column_of_its_name() {
    let stored = Arc::new(ArrowSchema::new(vec![
        identified(Field::new("id", DataType::Int64, true), 1),
        identified(Field::new("v", DataType::Int32, true), 2),
    ]));
    let group = |ids: [i64; 2]| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int32Array::from(vec![100; 2])),
        ];
        RecordBatch::try_new(Arc::clone(&stored), columns).expect("row group")
    };
    let harness = harness_of(|path| write_groups(path, &[group([0, 1]), group([2, 3])]));
    let ty = ConnectorValueType::Integer;
    let added = || NestedField::optional(3, "v", Type::Primitive(PrimitiveType::Int));
    for (field, domain) in [
        (added(), Domain::new(ValueSet::none(ty), true)),
        (
            added().with_initial_default(Literal::int(7)),
            Domain::single_value(ConnectorValue::Integer(7)).unwrap(),
        ),
    ] {
        let schema = IcebergSchema::builder()
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(field),
            ])
            .build()
            .expect("table schema");
        let (column, predicate) = on(&schema, 3, domain);
        let handle = table_handle_with_predicate(&schema, predicate);
        let columns = [columns_of(&schema, &[1]), vec![column]].concat();
        for start in [0, 1] {
            let split = build_split(
                &harness.file_name,
                SplitOptions {
                    start,
                    length: harness.file_size as i64 - start,
                    ..SplitOptions::whole_file(harness.file_size, 4)
                },
            );
            let mut source = harness.page_source(&split, &handle, &columns).unwrap();
            assert_eq!(drain_ids(&mut source), [0, 1, 2, 3], "from byte {start}");
        }
    }
}

// ------------------------------------------ preparing and reading in step

#[cfg(unix)]
#[test]
fn hot_large_file_preparation_reuses_authorized_pages_for_both_row_groups() {
    let mut days = Days::large();
    let h = &mut days.harness;
    assert!(h.file_size > novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    h.binding = h.binding.clone().for_disk_test(&h._directory);
    let split = build_split_at(
        &h.file_name,
        SplitOptions::whole_file(h.file_size, 12),
        Some(9),
    );
    let handle = days.handle();
    for cold in [true, false] {
        let before = days.accepted.snapshot().unwrap();
        let input = days
            .first_input(&split, &handle)
            .expect("prepared first group");
        let mut source = days.open(&split, &handle, opening(&days.filter(), Some(input)));
        assert_eq!(next_ids(&mut source), [3, 4]);
        wait_until_ready(|| source.advance_successor_preparation(PREPARATION_CAPACITY, 1));
        assert_eq!(drain_ids(&mut source), [10, 11]);
        assert!(days.accepted.snapshot().unwrap() > before);
        assert_eq!(days.read() > 0, cold);
    }
}

#[test]
fn parquet_date_conversion_uses_the_same_table_version_with_and_without_prefetch() {
    use arrow::array::{Date32Array, TimestampMicrosecondArray};
    let schema = IcebergSchema::builder()
        .with_fields([
            Arc::new(NestedField::optional(
                PAYLOAD,
                "payload",
                PrimitiveType::String.into(),
            )),
            Arc::new(NestedField::optional(ID, "id", PrimitiveType::Long.into())),
            Arc::new(NestedField::optional(
                DAY,
                "d_dom",
                PrimitiveType::Timestamp.into(),
            )),
        ])
        .build()
        .unwrap();
    let days = Days::from_file(
        harness_of(|path| {
            let source = Arc::new(ArrowSchema::new(vec![
                identified(Field::new("payload", DataType::Utf8, true), PAYLOAD),
                identified(Field::new("id", DataType::Int64, true), ID),
                identified(Field::new("d_dom", DataType::Date32, true), DAY),
            ]));
            let batch = RecordBatch::try_new(
                source,
                vec![
                    Arc::new(StringArray::from(vec!["x".repeat(8192); 12])),
                    Arc::new(Int64Array::from_iter_values(0..12)),
                    Arc::new(Date32Array::from_iter_values(-6..6)),
                ],
            )
            .unwrap();
            write_groups(path, &[batch])
        }),
        schema,
    );
    let handle = versioned_table_handle(&days.schema, false, TupleDomain::all(), 3);
    let split = days.whole_file();
    assert!(days.harness.file_size > novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    let prepared = days.first_input(&split, &handle).unwrap();
    for input in [None, Some(prepared)] {
        let mut source = days.open(&split, &handle, opening(&days.filter(), input));
        let mut ticks = vec![];
        while let Some(page) = source.next_page().unwrap() {
            let (_, columns) = page.into_columns().unwrap();
            let values = columns[2]
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            ticks.extend(values.values().iter().copied());
        }
        assert_eq!(
            ticks,
            (-6_i64..6)
                .map(|day| day * 86_400_000_000)
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn preparation_and_reading_follow_the_same_row_groups() {
    let days = Days::large();
    let (split, handle) = (days.whole_file(), days.handle());
    days.footer();
    days.read();

    let before = days.accepted.snapshot().unwrap();
    let input = days.first_input(&split, &handle).expect("first input");
    assert_eq!(days.accepted.snapshot(), Some(before));
    assert_eq!(days.read(), days.chunks[1][0], "prepared for G1");
    let filter = days.filter();
    let mut source = days.open(&split, &handle, opening(&filter, Some(input)));
    assert_eq!(next_ids(&mut source), [3, 4]);
    assert_eq!(days.read(), days.group(1) - days.chunks[1][0]);

    wait_until_ready(|| source.advance_successor_preparation(PREPARATION_CAPACITY, 1));
    assert_eq!(days.read(), days.chunks[3][0], "prepared for G3");
    assert_eq!(days.accepted.snapshot(), Some(before + days.group(1)));
    assert_eq!(drain_ids(&mut source), [10, 11]);
    assert_eq!(days.read(), days.group(3) - days.chunks[3][0]);
    assert_eq!(
        days.accepted.snapshot(),
        Some(before + days.group(1) + days.group(3))
    );
}

#[test]
fn a_predicate_on_the_stored_int_cannot_borrow_a_narrow_assignment() {
    use crate::scalar_integer_domain::ScalarIntegerDomain;

    let schema = days_schema();
    let (full, predicate) = on(&schema, DAY, Domain::only_null(ConnectorValueType::Integer));
    let narrow = full
        .clone()
        .with_scalar_integer_domain(Some(ScalarIntegerDomain::Int16))
        .unwrap();
    let layout = ScanLayout::new(vec![narrow], &[full]);
    assert!(
        layout
            .predicate_checks(&TupleDomain::all())
            .unwrap()
            .is_empty()
    );
    assert!(layout.predicate_checks(&predicate).is_err());
}

#[test]
fn preparation_and_demand_share_scan_order_and_unique_equality_keys() {
    let days = Days::large();
    let harness = &days.harness;
    let id = identified(Field::new("id", DataType::Int64, true), ID);
    let payload = identified(Field::new("payload", DataType::Utf8, true), PAYLOAD);
    let pair = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![payload, id.clone()])),
        vec![
            Arc::new(StringArray::from(vec!["x".repeat(30_000)])),
            Arc::new(Int64Array::from(vec![3])),
        ],
    )
    .unwrap();
    let single = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![id])),
        vec![Arc::new(Int64Array::from(vec![10]))],
    )
    .unwrap();
    let one_path = harness._directory.path().join("one.parquet");
    let two_path = harness._directory.path().join("two.parquet");
    write_groups(&one_path, &[single]);
    write_groups(&two_path, &[pair]);
    let split = days.with_deletes(vec![
        equality_delete(&one_path, 1, vec![ID]),
        equality_delete(&two_path, 1, vec![PAYLOAD, ID]),
    ]);
    let handle = days.handle();
    let relation = IcebergReadRelation::of_table(&handle, 0).unwrap();
    let columns = columns_of(&days.schema, &[ID, ID, DAY]);

    // Warm the delete artifacts and footer before counting data ranges.
    let filter = harness
        ._runtime
        .block_on(harness.delete_manager.open_split(
            &split,
            &days.schema,
            &relation.delete_domains,
            DeleteEvaluationMode::ExcludeDeleted,
        ))
        .unwrap();
    let layout = ScanLayout::new(columns.clone(), filter.required_hidden_columns());
    assert_eq!(layout.prefix_len(), 3);
    assert_eq!(
        layout.handles(),
        columns_of(&days.schema, &[ID, ID, DAY, PAYLOAD, ID])
    );
    let checks = layout
        .predicate_checks(&relation.effective_predicate)
        .unwrap();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].channel, 2);
    let id_only = on(
        &days.schema,
        ID,
        Domain::single_value(ConnectorValue::BigInt(4)).unwrap(),
    )
    .1;
    assert_eq!(layout.predicate_checks(&id_only).unwrap()[0].channel, 0);
    let footer = days.footer();
    let binding = bind_scan_columns(IcebergSchemaBindingRequest {
        table_version: Some(crate::iceberg::spec::FormatVersion::V3),
        table_schema: &days.schema,
        file_schema: footer.schema(),
        name_mapping: None,
        partition_spec: None,
        partition_values: None,
        columns: layout.handles(),
    })
    .unwrap();
    assert_eq!(binding.root_projection(), &[0, 1, 2]);
    days.read();

    for prepare in [false, true] {
        let input = prepare.then(|| {
            days.first_input_for(&split, &handle, &columns)
                .expect("payload")
        });
        let prepared = days.read();
        // The first physical column occurs only in the suffix.
        assert_eq!(prepared, if prepare { days.chunks[1][0] } else { 0 });
        let mut source = harness
            .open_page_source(&split, &handle, &columns, opening(&days.filter(), input))
            .unwrap();
        assert_eq!(
            drain_i64_columns(&mut source, 2),
            [vec![4, 11], vec![4, 11]]
        );
        assert_eq!(days.read() + prepared, days.group(1) + days.group(3));
    }
}

#[test]
fn a_filter_that_rejects_the_prepared_group_leaves_the_rest_intact() {
    let days = Days::large();
    let (split, handle) = (days.whole_file(), days.handle());
    let input = days.first_input(&split, &handle).expect("first input");
    days.read();
    let filter = days.filter();
    filter.reject_row_groups_starting_at(&[3]);
    let mut source = days.open(&split, &handle, opening(&filter, Some(input)));
    assert_eq!(drain_ids(&mut source), [10, 11]);
    assert_eq!(days.read(), days.group(3));
}

#[test]
fn a_range_split_of_excluded_groups_reads_no_data() {
    let days = Days::large();
    let handle = days.handle();
    days.footer();
    days.read();
    for (first, last, expected, groups) in [
        (0, 0, vec![], 0),
        (2, 2, vec![], 0),
        (0, 1, vec![3, 4], days.group(1)),
        (2, 3, vec![10, 11], days.group(3)),
    ] {
        let split = days.range_of(first, last);
        assert_eq!(
            days.first_input(&split, &handle).is_some(),
            !expected.is_empty()
        );
        let prepared = days.read();
        let mut source = days.open(&split, &handle, opening(&days.filter(), None));
        assert_eq!(drain_ids(&mut source), expected, "G{first}..=G{last}");
        assert_eq!(days.read(), groups, "G{first}..=G{last}");
        assert_eq!(
            source.metrics().file.rows_decoded,
            expected.len() as u64 / 2 * 3
        );
        assert!(prepared <= groups);
    }
}

#[test]
fn a_split_whose_every_group_is_excluded_accounts_for_them_and_reads_nothing() {
    let days = Days::large();
    let split = days.whole_file();
    days.footer();
    let (_host, turn) = connector_test_turn();
    let drained = |source: &mut IcebergDataPageSource| {
        let page = source.produce_page_async(&turn);
        assert!(days.harness._runtime.block_on(page).unwrap().is_none());
    };
    let nowhere = days.handle_for(ranges(ConnectorValueType::Integer, vec![between(5, 9)]));

    // The condition excludes everything: nothing is prepared or opened.
    days.read();
    assert!(days.first_input(&split, &nowhere).is_none());
    let mut source = days.reader(&split, &nowhere, opening(&days.filter(), None));
    drained(&mut source);
    assert_eq!(source.metrics().file.row_groups_pruned, 4);
    assert!(source.pruned_row_groups().is_empty());
    assert_eq!(days.read(), 0);

    // A filter that is already exhaustive decides before any column is bound,
    // so a file the table schema cannot bind is not reported either.
    let filter = days.filter();
    filter.reject_everything();
    let mut source = days.reader(&split, &days.handle(), opening(&filter, None));
    source.table_schema = Arc::new(iceberg_schema());
    drained(&mut source);
    assert_eq!(source.pruned_row_groups().len(), 4);
    assert_eq!(days.read(), 0);

    // A filter that is exhausted after the split is bound accounts only for
    // the groups the condition had left.
    let before = days.accepted.snapshot();
    let input = days.first_input(&split, &days.handle()).expect("input");
    days.read();
    let filter = days.filter();
    let mut source = days.reader(&split, &days.handle(), opening(&filter, Some(input)));
    let relation = IcebergReadRelation::of_table(&days.handle(), 0).unwrap();
    source
        .open_with_footer(days.bound(&split, &relation), days.footer())
        .expect("bound split");
    filter.reject_everything();
    drained(&mut source);
    let pruned = source.pruned_row_groups().iter();
    assert_eq!(
        pruned
            .map(|group| group.row_group_ordinal)
            .collect::<Vec<_>>(),
        [1, 3]
    );
    assert_eq!(source.metrics().file.rows_decoded, 0);
    assert_eq!(days.read(), 0);
    source.close_reader().expect("close");
    assert_eq!(days.accepted.snapshot(), before);
    assert!(source.prepared_input.is_none());
    assert_eq!(source.prepared_retained_capacity, 0);
}

#[test]
fn successor_preparation_reuses_the_columns_the_split_bound() {
    let days = Days::large();
    let split = days.whole_file();
    // A condition that keeps every row group, so that only the file is bound.
    let any_day = ranges(ConnectorValueType::Integer, vec![between(1, 28)]);
    let handle = days.handle_for(Domain::new(any_day.values().clone(), true));
    days.footer();
    take_scan_column_bindings();
    let input = days.first_input(&split, &handle);
    assert_eq!(take_scan_column_bindings(), 1, "first input");
    let mut source = days.open(&split, &handle, opening(&days.filter(), input));
    let mut ids = next_ids(&mut source);
    for _ in 1..4 {
        wait_until_ready(|| source.advance_successor_preparation(PREPARATION_CAPACITY, 1));
        ids.extend(next_ids(&mut source));
    }
    assert!(source.next_page().expect("end").is_none());
    assert_eq!(ids, (0..12).collect::<Vec<_>>());
    assert_eq!(take_scan_column_bindings(), 1, "four row groups");
}

#[test]
fn a_small_file_is_read_once_however_many_groups_are_opened() {
    let every_day = || Domain::new(ValueSet::all(ConnectorValueType::Integer), true);
    let sides = || {
        ranges(
            ConnectorValueType::Integer,
            vec![between(1, 4), between(24, 28)],
        )
    };
    let sides_or_null = Domain::new(sides().values().clone(), true);
    for (domain, expected) in [
        (
            every_day(),
            vec![vec![0, 1, 2], vec![3, 4, 5], vec![6, 7, 8], vec![9, 10, 11]],
        ),
        (
            sides_or_null,
            vec![vec![3, 4, 5], vec![6, 7, 8], vec![9, 10, 11]],
        ),
    ] {
        let days = Days::small();
        assert!(days.harness.file_size <= novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
        let (split, handle) = (days.whole_file(), days.handle_for(domain));
        let file = days
            .harness
            .binding
            .resolve_access(&days.harness.file_name)
            .unwrap()
            .bind_location(
                &days.harness.file_name,
                FileIdentity::new(&days.harness.file_name, days.harness.file_size, None),
            )
            .unwrap();
        // The footer phase of a small file holds the whole file.
        let input = days.fetch(PlannedInput {
            file: file.clone(),
            range: FileReadRange::WholeFile,
        });
        let footer = novarocks_fs::inspect_parquet_metadata_from_prepared(
            file,
            input.clone(),
            days.harness.context.clone(),
            SCAN_POLICY,
        );
        days.harness.footers.remember(footer.unwrap()).unwrap();
        assert_eq!(days.read(), days.harness.file_size);

        let mut source = days.open(&split, &handle, opening(&days.filter(), Some(input)));
        let mut groups = vec![next_ids(&mut source)];
        // A successor has nothing to fetch, and must not take the input away.
        wait_until_ready(|| source.advance_successor_preparation(PREPARATION_CAPACITY, 1));
        while let Some(page) = source.next_page().expect("page") {
            groups.push(page_ids(page));
        }
        assert_eq!(groups, expected);
        assert_eq!(days.read(), 0, "every group comes from the held file");
    }
}

#[test]
fn deletes_and_positions_keep_naming_file_rows_when_groups_are_skipped() {
    let days = Days::large();
    let split = days.with_deletes(vec![deletion_vector_of(&days.harness, &[10])]);
    let position = metadata_handle(IcebergMetadataColumn::RowPosition);
    let columns = [
        columns_of(&days.schema, &[ID]),
        vec![position],
        columns_of(&days.schema, &[DAY]),
    ]
    .concat();
    let handle = days.handle();
    let mut source = days
        .harness
        .open_page_source(&split, &handle, &columns, opening(&days.filter(), None))
        .expect("page source");
    assert_eq!(
        drain_i64_columns(&mut source, 2),
        [vec![3, 4, 11], vec![3, 4, 11]]
    );
}

/// Two splits of one file that both read the footer still load its page
/// indexes once: together they cost one footer more than one after the other.
#[test]
fn splits_that_open_together_load_one_page_index() {
    let with_index = |days: &Days| Opening {
        reader_options: FileReaderOptions {
            enable_parquet_reader_page_index: true,
            ..exact_reads()
        },
        ..opening(&days.filter(), None)
    };
    let days = Days::large();
    let footer = days.footer().storage_bytes_read();
    let handle = days.handle();
    for (split, expected) in [
        (days.range_of(0, 1), [3, 4]),
        (days.range_of(2, 3), [10, 11]),
    ] {
        let mut source = days.open(&split, &handle, with_index(&days));
        assert_eq!(drain_ids(&mut source), expected);
        assert_eq!(source.metrics().file.page_index_attempts, 1);
    }
    let one_after_the_other = days.read();

    let mut days = Days::large();
    let spawner = GatedFileIoSpawner::closed(days.harness._runtime.handle().clone());
    route_through(&mut days.harness, spawner.clone());
    let splits = [days.range_of(0, 1), days.range_of(2, 3)];
    let relation = IcebergReadRelation::of_table(&handle, 0).expect("relation");
    let columns = days.columns();
    let mut hosts = Vec::new();
    let mut streams = splits.each_ref().map(|split| {
        let (host, turn) = connector_test_turn();
        hosts.push(host);
        let request = days
            .harness
            .request(&relation, split, &columns, with_index(&days));
        create_iceberg_page_stream(request, &turn).expect("page stream")
    });
    let both_wait_for_the_footer = async {
        while spawner.started() < 2 {
            tokio::task::yield_now().await;
        }
        assert!(days.harness.footers.is_empty().unwrap());
        spawner.release(1_000);
    };
    let [first, second] = &mut streams;
    let (first, second, ()) = days.harness._runtime.block_on(async {
        use futures::StreamExt;
        futures::join!(first.next(), second.next(), both_wait_for_the_footer)
    });
    let ids = |page: Option<Result<SourcePage, _>>| page_ids(page.unwrap().unwrap());
    assert_eq!([ids(first), ids(second)], [[3, 4], [10, 11]]);
    assert_eq!(days.harness.footers.len().unwrap(), 1);
    assert_eq!(days.read(), one_after_the_other + footer);
}

#[test]
fn orc_stripe_counters_merge_across_readers_without_counting_parquet_groups() {
    use novarocks_fs::FileMetricsSnapshot;
    let read = |considered, pruned, opened| FileMetricsSnapshot {
        orc_stripes_considered: considered,
        orc_stripes_pruned: pruned,
        orc_stripes_opened: opened,
        ..Default::default()
    };
    let metrics = novarocks_connector_api::connector::read_stack::PageSourceFileMetrics::from(
        file_metrics_saturating_add(read(4, 1, 3), read(5, 3, 2)),
    );
    assert_eq!(metrics.orc_stripes_considered, 9);
    assert_eq!(metrics.orc_stripes_pruned, 4);
    assert_eq!(metrics.orc_stripes_opened, 5);
    assert_eq!((metrics.row_groups_read, metrics.row_groups_pruned), (0, 0));
    let large = read(u64::MAX, u64::MAX, u64::MAX);
    let saturated = file_metrics_saturating_add(large, read(2, 1, 1));
    assert_eq!(saturated.orc_stripes_considered, u64::MAX);
    assert_eq!(saturated.orc_stripes_pruned, u64::MAX);
    assert_eq!(saturated.orc_stripes_opened, u64::MAX);
}
