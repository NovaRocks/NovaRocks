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

use super::*;
use arrow::array::{Array, DictionaryArray, StringViewArray};
use arrow::datatypes::Int32Type;
use futures::StreamExt;

#[test]
fn the_same_iceberg_view_scan_preserves_a_proven_dictionary_or_ordinary_view() {
    use crate::typed_read::reader_test_fixture::{
        FIRST_VALUE, SECOND_VALUE, open_view_scan_with_batch_size,
    };
    use std::num::NonZeroUsize;

    for (keep_dictionary, batch_rows) in [(false, 4), (true, 4), (true, 2)] {
        let runtime = tokio_runtime();
        let dir = tempfile::tempdir().unwrap();
        let (mut host, turn) = connector_test_turn();
        let mut stream = open_view_scan_with_batch_size(
            &dir.path().join("real-file.parquet"),
            runtime.handle(),
            &turn,
            keep_dictionary,
            NonZeroUsize::new(batch_rows).unwrap(),
        );
        let mut previous: Option<ArrayRef> = None;
        for value in [FIRST_VALUE, SECOND_VALUE] {
            let group = [Some(value), None, Some(value), Some(value)].repeat(2);
            for (batch, expected) in group.chunks_exact(batch_rows).enumerate() {
                begin_test_turn(&mut host);
                let page = runtime.block_on(stream.next()).unwrap().unwrap();
                let (rows, columns) = page.into_columns().unwrap();
                assert_eq!(rows, batch_rows);
                if keep_dictionary {
                    let dictionary = columns[0]
                        .as_any()
                        .downcast_ref::<DictionaryArray<Int32Type>>()
                        .unwrap();
                    let values = dictionary
                        .values()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    let actual = dictionary.keys_iter().map(|key| {
                        key.map(|index| {
                            assert!(values.is_valid(index));
                            values.value(index)
                        })
                    });
                    assert_eq!(actual.collect::<Vec<_>>(), expected);
                    if let Some(previous) = &previous {
                        assert_eq!(Arc::ptr_eq(previous, dictionary.values()), batch != 0);
                    }
                    previous = Some(dictionary.values().clone());
                } else {
                    let values = columns[0]
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    assert_eq!(values.iter().collect::<Vec<_>>(), expected);
                }
            }
        }
        let read = stream.first_file_batch().unwrap();
        assert_eq!(
            (
                read.max_read_rows,
                read.max_read_bytes,
                read.reader_batch_rows,
                read.decoded_rows
            ),
            (batch_rows, 1 << 20, batch_rows, batch_rows)
        );
        begin_test_turn(&mut host);
        assert!(runtime.block_on(stream.next()).is_none());
        runtime.block_on(stream.close()).unwrap();
    }
}

#[test]
fn decoder_cooperation_is_local_to_the_polling_source() {
    use crate::typed_read::reader_test_fixture::open_view_scan;
    use std::task::Poll;

    let runtime = tokio_runtime();
    let dir = tempfile::tempdir().unwrap();
    let (mut first_host, first_turn) = connector_test_turn();
    let (second_host, second_turn) = connector_test_turn();
    let mut first = open_view_scan(
        &dir.path().join("first.parquet"),
        runtime.handle(),
        &first_turn,
        false,
    );
    let mut second = open_view_scan(
        &dir.path().join("second.parquet"),
        runtime.handle(),
        &second_turn,
        false,
    );
    first_host.begin(Instant::now());
    let first_observation = first_host.observation();
    let second_observation = second_host.observation();
    runtime.block_on(async {
        std::future::poll_fn(|cx| {
            assert!(first.poll_next_unpin(cx).is_pending());
            if first_observation.yields() == 0 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        assert_eq!(first_observation.yields(), 1);
        assert_eq!(second.next().await.unwrap().unwrap().position_count(), 4);
        assert_eq!(second_observation.yields(), 0);
        assert_eq!(first_observation.yields(), 1);
        first.close().await.unwrap();
        second.close().await.unwrap();
    });
}

#[test]
fn ordinary_connector_preserves_only_proven_full_dictionaries() {
    use crate::typed_read::reader_test_fixture::fixture_table_split;
    use crate::typed_read::runtime::{IcebergExecutionReadRuntime, IcebergReadExecution};
    use crate::typed_read::{IcebergPageSourceProvider, IcebergReadSplit, IcebergRuntimeRelation};
    use arrow::array::{BinaryArray, BinaryViewArray};
    use novarocks_connector_api::connector::read_stack::{
        Assignment, CompleteAllDynamicFilter, ConnectorSession,
        adapter::TypedConnectorPageSourceProvider,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::Encoding;
    use std::fs::File;
    use std::time::SystemTime;

    let runtime = tokio_runtime();
    let fixture = tempfile::tempdir().unwrap();
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, "label", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(2, "payload", Type::Primitive(PrimitiveType::Binary)).into(),
        ])
        .build()
        .unwrap();
    let field = |name, data_type, id: &str| {
        Field::new(name, data_type, true)
            .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_owned())])
    };
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        field("label", DataType::Utf8, "1"),
        field("payload", DataType::Binary, "2"),
    ]));
    let labels = [
        Some("Brighton Marina"),
        None,
        Some("Björk Harbour"),
        Some("Brighton Marina"),
    ]
    .map(|value| value.map(str::to_owned));
    let mixed_labels = (0..256)
        .map(|index| {
            (index != 1)
                .then(|| format!("value-{index:02} long enough to overflow the small dictionary"))
        })
        .collect::<Vec<_>>();
    let payloads = [
        Some(b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c".as_slice()),
        None,
        Some(b"\xff\x00".as_slice()),
        Some(b"".as_slice()),
    ];
    let write = |path: &Path, labels: &[Option<String>], dictionary: bool, mixed: bool| {
        let mut props = WriterProperties::builder().set_dictionary_enabled(dictionary);
        if mixed {
            // The FS oracle uses these limits to put both dictionary and
            // plain data pages in the same Parquet column chunk.
            props = props
                .set_dictionary_page_size_limit(96)
                .set_data_page_row_count_limit(2)
                .set_write_batch_size(1);
        }
        let mut writer = ArrowWriter::try_new(
            File::create(path).unwrap(),
            arrow_schema.clone(),
            Some(props.build()),
        )
        .unwrap();
        writer
            .write(
                &RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(StringArray::from(labels.to_vec())),
                        Arc::new(BinaryArray::from(
                            payloads
                                .into_iter()
                                .cycle()
                                .take(labels.len())
                                .collect::<Vec<_>>(),
                        )),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
        let encodings = reader
            .metadata()
            .row_group(0)
            .column(0)
            .page_encoding_stats_mask()
            .unwrap();
        assert_eq!(encodings.is_set(Encoding::RLE_DICTIONARY), dictionary);
        assert_eq!(encodings.is_set(Encoding::PLAIN), !dictionary || mixed);
        fixture_table_split(path, &schema, labels.len() as i64)
    };
    let (dictionary_table, dictionary_split) = write(
        &fixture.path().join("dictionary.parquet"),
        &labels,
        true,
        false,
    );
    let (mixed_table, mixed_split) = write(
        &fixture.path().join("mixed.parquet"),
        &mixed_labels,
        true,
        true,
    );
    let (plain_table, plain_split) =
        write(&fixture.path().join("plain.parquet"), &labels, false, false);

    let connector = IcebergPageSourceProvider::new(
        read_binding(&runtime),
        read_context(&runtime),
        Default::default(),
    );
    let session =
        ConnectorSession::try_new("q", "u", "UTC", "en_US", SystemTime::UNIX_EPOCH).unwrap();
    let columns = [
        Assignment::try_new(
            "label",
            IcebergColumnHandle::base_column_of(&schema, 1).unwrap(),
            ConnectorValueType::Varchar,
        )
        .unwrap(),
        Assignment::try_new(
            "payload",
            IcebergColumnHandle::base_column_of(&schema, 2).unwrap(),
            ConnectorValueType::Varbinary,
        )
        .unwrap(),
    ];
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));

    let connector: &dyn TypedConnectorPageSourceProvider<IcebergExecutionReadRuntime> = &connector;
    let mut execution = IcebergReadExecution::default();
    execution.sizing.max_read_rows = 128;
    for (table, split, expected, dictionary) in [
        (
            &dictionary_table,
            &dictionary_split,
            labels.as_slice(),
            true,
        ),
        (&mixed_table, &mixed_split, mixed_labels.as_slice(), false),
        (&plain_table, &plain_split, labels.as_slice(), false),
    ] {
        let relation = IcebergRuntimeRelation::Table(table.clone());
        let (mut host, turn) = connector_test_turn();
        let mut stream = connector
            .create_page_stream(
                &session,
                &relation,
                Some(&execution),
                &IcebergReadSplit::Data(split.clone()),
                1,
                &columns,
                &filter,
                &turn,
            )
            .unwrap();
        runtime.block_on(async {
            let mut offset = 0;
            loop {
                begin_test_turn(&mut host);
                let Some(page) = stream.next().await else {
                    break;
                };
                let (rows, columns) = page.unwrap().into_columns().unwrap();
                assert_eq!(rows, (expected.len() - offset).min(128));
                assert_eq!(columns.len(), 2);
                let labels = if dictionary {
                    let keys = columns[0]
                        .as_any()
                        .downcast_ref::<DictionaryArray<Int32Type>>()
                        .unwrap();
                    let values = keys
                        .values()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    keys.keys()
                        .iter()
                        .map(|key| key.map(|key| values.value(key as usize)))
                        .collect::<Vec<_>>()
                } else {
                    let values = columns[0]
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    values.iter().collect()
                };
                let binary = columns[1]
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                for (row, (label, payload)) in labels.into_iter().zip(binary.iter()).enumerate() {
                    assert_eq!(label, expected[offset + row].as_deref());
                    assert_eq!(payload, payloads[(offset + row) % payloads.len()]);
                }
                offset += rows;
            }
            assert_eq!(offset, expected.len());
            stream.close().await.unwrap();
        });
    }
}
