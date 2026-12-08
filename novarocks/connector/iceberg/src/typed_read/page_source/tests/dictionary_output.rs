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
    use crate::typed_read::reader_test_fixture::{FIRST_VALUE, SECOND_VALUE, open_view_scan};
    for keep_dictionary in [false, true] {
        let runtime = tokio_runtime();
        let dir = tempfile::tempdir().unwrap();
        let budget = ConnectorPollBudget::new();
        let mut stream = open_view_scan(
            &dir.path().join("real-file.parquet"),
            runtime.handle(),
            &budget,
            keep_dictionary,
        );
        let mut previous: Option<ArrayRef> = None;
        for (batch, expected) in [FIRST_VALUE, FIRST_VALUE, SECOND_VALUE, SECOND_VALUE]
            .into_iter()
            .enumerate()
        {
            budget.refill(64);
            let page = runtime.block_on(stream.next()).unwrap().unwrap();
            let (rows, columns) = page.into_columns().unwrap();
            assert_eq!(rows, 4);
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
                assert_eq!(values.value(dictionary.keys().value(0) as usize), expected);
                assert!(dictionary.is_null(1));
                if let Some(previous) = &previous {
                    assert_eq!(Arc::ptr_eq(previous, dictionary.values()), batch % 2 != 0);
                }
                previous = Some(dictionary.values().clone());
            } else {
                let values = columns[0]
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                assert_eq!(values.value(0), expected);
                assert!(values.is_null(1));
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
            (4, 1 << 20, 4, 4)
        );
        budget.refill(64);
        assert!(runtime.block_on(stream.next()).is_none());
        runtime.block_on(stream.close()).unwrap();
    }
}

#[test]
fn decoder_budget_exhaustion_is_local_to_the_polling_source() {
    use crate::typed_read::reader_test_fixture::open_view_scan;
    use std::task::Poll;

    let runtime = tokio_runtime();
    let dir = tempfile::tempdir().unwrap();
    let first_budget = ConnectorPollBudget::new();
    let second_budget = ConnectorPollBudget::new();
    let mut first = open_view_scan(
        &dir.path().join("first.parquet"),
        runtime.handle(),
        &first_budget,
        false,
    );
    let mut second = open_view_scan(
        &dir.path().join("second.parquet"),
        runtime.handle(),
        &second_budget,
        false,
    );
    second_budget.refill(64);
    runtime.block_on(async {
        std::future::poll_fn(|cx| {
            assert!(first.poll_next_unpin(cx).is_pending());
            if first_budget.exhaustions() == 0 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        assert_eq!(first_budget.exhaustions(), 1);
        assert_eq!(second_budget.remaining(), 64);
        assert_eq!(second.next().await.unwrap().unwrap().position_count(), 4);
        assert_eq!(second_budget.exhaustions(), 0);
        assert_eq!(first_budget.remaining(), 0);
        first.close().await.unwrap();
        second.close().await.unwrap();
    });
}

#[cfg(all(novarocks_dev_controls, unix))]
#[test]
fn mixed_page_output_keeps_utf8_and_binary_views_without_partial_dictionary() {
    use crate::catalog_config::{PARQUET_MAX_READ_BLOCK_ROW_COUNT, parse_catalog_configuration};
    use crate::catalog_control::IcebergCatalogControlState;
    use crate::metadata_context::IcebergMetadataContext;
    use crate::resources::IcebergMetadataResources;
    use crate::test_observation::IcebergObservationSlot;
    use crate::testkit::rest_catalog::RestTestCatalog;
    use crate::typed_boundary::{IcebergTypedBoundary, IcebergTypedRequestControlFactory};
    use crate::typed_read::reader_test_fixture::fixture_table_split;
    use crate::typed_read::{
        HiveTransactionHandle, IcebergPageSourceProvider, IcebergReadSplit, IcebergRuntimeRelation,
    };
    use arrow::array::{BinaryArray, BinaryViewArray};
    use novarocks_failpoint::{
        liveness::{PreparedRoleSession, RunnerSession},
        scope::ProcessBinding,
        session::{DECLARATION_VERSION, DomainGrant, SessionDeclaration, SessionRole},
        target_binding::{StatementInputNomination, StatementWorkNomination},
    };
    use novarocks_spi::connector::read_stack::adapter::{
        ProviderReadPageSourceProvider, ReadRuntimeAdapter,
    };
    use novarocks_spi::connector::read_stack::{
        Assignment, CompleteAllDynamicFilter, ConnectorReadRelationKind,
        ConnectorReadRequestControlFactory, ConnectorSession,
    };
    use novarocks_spi::connector::{
        CatalogHandle, CatalogVersion, ConnectorInstanceDescriptor, ConnectorInstanceId,
        ConnectorPlanningContext, ConnectorProviderId, ConnectorRequestContext, ConnectorStopOwner,
        ProviderBindingEpoch,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::Encoding;
    use std::fs::File;
    use std::time::SystemTime;

    let runtime = tokio_runtime();
    let fixture = RestTestCatalog::start();
    let liveness = tempfile::Builder::new()
        .prefix("s4e-dict-")
        .tempdir_in("/tmp")
        .unwrap();
    let instance_id = ConnectorInstanceId::parse("ice").unwrap();
    let configuration = parse_catalog_configuration(
        "ice",
        &fixture
            .catalog_properties()
            .into_iter()
            .chain([(
                PARQUET_MAX_READ_BLOCK_ROW_COUNT.to_owned(),
                "128".to_owned(),
            )])
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let slot = IcebergObservationSlot::default();
    let resources = IcebergMetadataResources::new(read_binding(&runtime), runtime.handle().clone())
        .with_test_observation(slot.clone());
    let metadata =
        IcebergMetadataContext::try_new(IcebergCatalogControlState::new(configuration), resources)
            .expect("local REST control generation");
    let boundary = Arc::new(IcebergTypedBoundary::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: instance_id.clone(),
        },
        ProviderBindingEpoch::new(),
        CatalogHandle::new(instance_id, CatalogVersion::from_bytes([1; 32])),
        HiveTransactionHandle::new(true, [2; 16]),
        Arc::new(metadata),
    ));
    let adapter = ReadRuntimeAdapter::new(boundary.clone());
    let control_factory = IcebergTypedRequestControlFactory::new(boundary);

    let declaration = SessionDeclaration {
        schema_version: DECLARATION_VERSION,
        session_id: "dictionary-session".into(),
        launch_id: "dictionary-launch".into(),
        role: SessionRole::Fe,
        lifetime_millis: 30_000,
        liveness_socket: liveness.path().join("live.sock"),
        handshake_secret: "abcdefghijklmnopqrstuvwxyz0123456789".into(),
        domain_grants: [("enable-dictionary", true), ("disable-dictionary", false)]
            .into_iter()
            .map(|(token, selected)| DomainGrant {
                domain: IcebergObservationSlot::DOMAIN.into(),
                grant_id: token.into(),
                parameters: serde_json::json!({
                    "action": "read-dictionary",
                    "statement_run_token": token,
                    "dictionary_output": selected,
                }),
            })
            .collect(),
    };
    let path = liveness.path().join("declaration.json");
    declaration.write_private(&path).unwrap();
    let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Fe).unwrap();
    let mut runner = RunnerSession::start(declaration).unwrap();
    let frontend = novarocks_types::FrontendProcessId::new_v7();
    let mut role = prepared.bind(ProcessBinding::Frontend(frontend)).unwrap();
    slot.activate(role.scope().grants_for(IcebergObservationSlot::DOMAIN))
        .unwrap();

    let nomination = |token: &str| {
        let input = StatementInputNomination {
            target_session_id: "dictionary-session".to_owned(),
            target_launch_id: "dictionary-launch".to_owned(),
            statement_run_token: token.to_owned(),
            frontend_process_id: frontend.to_string(),
            session_key: 1,
            sql_sha256: [1; 32],
        };
        let selected = StatementWorkNomination {
            target_session_id: input.target_session_id.clone(),
            statement_run_token: input.statement_run_token.clone(),
            frontend_process_id: input.frontend_process_id.clone(),
            session_key: input.session_key,
            statement_generation: 3,
        };
        slot.pin_statement_input(&input).unwrap();
        slot.nominate_writer_statement(&input, &selected).unwrap();
        selected
    };
    let enabled = nomination("enable-dictionary");
    let disabled = nomination("disable-dictionary");
    let sibling = StatementWorkNomination {
        statement_generation: 4,
        ..enabled.clone()
    };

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
    let write = |path: &Path, labels: &[Option<String>], mixed: bool| {
        let mut props = WriterProperties::builder();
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
        assert!(encodings.is_set(Encoding::RLE_DICTIONARY));
        assert_eq!(encodings.is_set(Encoding::PLAIN), mixed);
        fixture_table_split(path, &schema, labels.len() as i64)
    };
    let (dictionary_table, dictionary_split) =
        write(&fixture.path().join("dictionary.parquet"), &labels, false);
    let (mixed_table, mixed_split) =
        write(&fixture.path().join("mixed.parquet"), &mixed_labels, true);

    let provider = IcebergPageSourceProvider::new(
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

    for (statement, table, split, expected, dictionary) in [
        (
            None,
            &dictionary_table,
            &dictionary_split,
            labels.as_slice(),
            false,
        ),
        (
            Some(&sibling),
            &dictionary_table,
            &dictionary_split,
            labels.as_slice(),
            false,
        ),
        (
            Some(&disabled),
            &dictionary_table,
            &dictionary_split,
            labels.as_slice(),
            false,
        ),
        (
            Some(&enabled),
            &dictionary_table,
            &dictionary_split,
            labels.as_slice(),
            true,
        ),
        (
            Some(&enabled),
            &mixed_table,
            &mixed_split,
            mixed_labels.as_slice(),
            false,
        ),
    ] {
        let request = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(15),
            ConnectorStopOwner::new().view(),
            1 << 20,
            1 << 22,
        )
        .unwrap();
        if let Some(statement) = statement {
            request.request_scope_extension_or_insert_with(|| statement.clone());
        }
        let control = control_factory
            .for_planning(&ConnectorPlanningContext::try_from_request(request).unwrap())
            .unwrap();
        let relation = IcebergRuntimeRelation::Table(table.clone());
        let opaque = control
            .metadata()
            .relation(
                &session,
                ConnectorReadRelationKind::Table,
                adapter.wrap_table(relation.clone()),
            )
            .unwrap();
        let execution = adapter.read_execution(&opaque).unwrap().unwrap();
        assert_eq!(
            execution.preserve_top_level_dictionary,
            statement == Some(&enabled)
        );
        let budget = ConnectorPollBudget::new();
        let mut stream = <IcebergPageSourceProvider as ProviderReadPageSourceProvider<
            IcebergTypedBoundary,
        >>::create_page_stream(
            &provider,
            &session,
            &relation,
            Some(execution),
            &IcebergReadSplit::Data(split.clone()),
            1,
            &columns,
            &filter,
            &budget,
        )
        .unwrap();
        runtime.block_on(async {
            let mut offset = 0;
            loop {
                budget.refill(64);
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
    assert_eq!(
        role.scope()
            .observations()
            .iter()
            .filter(|event| event.event == "hit")
            .map(|event| event.grant_id.as_str())
            .collect::<Vec<_>>(),
        ["disable-dictionary", "enable-dictionary"],
    );
    role.close_and_join().unwrap();
    slot.close();
    runner.end_and_join().unwrap();
}
