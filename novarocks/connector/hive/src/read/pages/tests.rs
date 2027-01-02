// SPDX-License-Identifier: Apache-2.0

//! Check the projection against the unprojected file, before creating the decoder.
use super::*;
use arrow_array::RecordBatch;
fn requested(columns: &[FieldRead]) -> Requested<'_> {
    Requested {
        columns,
        partition: None,
        by_name: true,
        zone: Zone::UTC,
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
    let file = access.bind(0, FileIdentity::new(path, size, None)).unwrap();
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
    for columns in [
        vec![],
        vec![note.clone()],
        vec![note, amount.clone(), amount],
    ] {
        let mut total = 0;
        for (start, len, expected) in [(0, boundary, 2), (boundary, size - boundary, 1)] {
            let progress = Mutex::new(Progress::default());
            let mut reader = Reader::open(
                file.clone(),
                FileReadRange::bounded(start, len).unwrap(),
                FileReaderOptions::default(),
                cx.clone(),
                requested(&columns),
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
    std::fs::write(path, vec![0; data.len()]).unwrap();
    assert!(
        Reader::open(
            file,
            FileReadRange::WholeFile,
            FileReaderOptions::default(),
            cx,
            requested(&[]),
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
