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

//! Governed LIKE reads through the actual metadata and column projection owners.

use super::*;
use crate::like_source_read::LikeSourceRead;
use crate::table_property_computation::LikeColumnsCpuInput;
use novarocks_catalog_types::schema::{ColumnDefault, SqlType};
use novarocks_connector_types::{
    ConnectorColumnDefinition, ConnectorDataType, ConnectorDefaultValue, CreatePolicy,
};
use novarocks_query::api::CatalogTableReadBinding;
use novarocks_sql::semantic::TableColumnDef;
use std::{future::poll_fn, pin::pin};

const WAIT: Duration = Duration::from_secs(10);

fn source_table(selected_catalog_name: &CatalogName) -> ConnectorTableIdentity {
    ConnectorTableIdentity {
        catalog_name: selected_catalog_name.clone(),
        namespace: "atomic".into(),
        table: "like_source".into(),
    }
}

fn seed_source(setup: &ConnectorCatalogMutationSession, selected_catalog_name: &CatalogName) {
    let columns = vec![
        ConnectorColumnDefinition {
            comment: None,
            name: "id".into(),
            data_type: ConnectorDataType::BigInt,
            nullable: false,
            default: Some(ConnectorDefaultValue::Int(7)),
        },
        ConnectorColumnDefinition {
            comment: None,
            name: "narrow".into(),
            data_type: ConnectorDataType::SmallInt,
            nullable: true,
            default: None,
        },
        ConnectorColumnDefinition {
            comment: None,
            name: "bytes".into(),
            data_type: ConnectorDataType::Binary,
            nullable: false,
            default: None,
        },
        ConnectorColumnDefinition {
            comment: None,
            name: "items".into(),
            data_type: ConnectorDataType::Array(Box::new(ConnectorDataType::BigInt)),
            nullable: true,
            default: None,
        },
    ];
    let outcome = setup
        .execute_operation(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            ConnectorCatalogMutationOperation::CreateTable {
                replacement: None,
                table: source_table(selected_catalog_name),
                columns,
                comment: None,
                properties: vec![
                    ("format".into(), DdlPropertyValue::Varchar("PARQUET".into())),
                    ("format_version".into(), DdlPropertyValue::Integer(3)),
                    (
                        "partitioning".into(),
                        DdlPropertyValue::ArrayVarchar(vec![]),
                    ),
                ],
                policy: CreatePolicy::FailIfExists,
            },
            crate::test_support::test_request_context(),
        )
        .unwrap();
    assert!(matches!(
        outcome,
        ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            finalization: ExternalMutationFinalization::Complete,
            cleanup: ExternalMutationFinalization::Complete,
            ..
        }
    ));
}

fn original_read(fixture: &Fixture) -> LikeSourceRead {
    let pin = fixture
        .host
        .acquire_current(&fixture.key.catalog_name)
        .unwrap();
    assert_eq!(pin.binding().incarnation(), fixture.key.incarnation);
    let binding =
        CatalogTableReadBinding::try_new(source_table(&fixture.key.catalog_name), pin).unwrap();
    LikeSourceRead::try_new(
        binding,
        fixture.command.as_ref().unwrap().clone(),
        None,
        fixture.creator.runtime(),
        fixture.query_cancellation.clone(),
        tokio::runtime::Handle::current(),
    )
    .unwrap()
}

fn poll_read(
    fixture: &mut Fixture,
    read: &mut LikeSourceRead,
    cx: &mut Context<'_>,
) -> Poll<Result<ConnectorTableMetadata, QueryServiceError>> {
    let mut context = fixture.owner.action_context(fixture.window.as_ref());
    read.poll_read(&mut context, cx)
}

async fn drop_borrowed_wait_during_capture(fixture: &mut Fixture, read: &mut LikeSourceRead) {
    tokio::time::timeout(
        WAIT,
        poll_fn(|cx| {
            {
                let mut borrowed = pin!(poll_fn(|cx| poll_read(fixture, read, cx)));
                assert!(
                    borrowed.as_mut().poll(cx).is_pending(),
                    "observe a live capture before dropping its borrowed waiter"
                );
            }
            assert!(read.local_health_failure().is_none());
            if read.capture_in_flight_for_test() {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        }),
    )
    .await
    .expect("the original LIKE capture must start");
    fixture.retire_current();
    fixture.assert_original_generation_retained();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_like_capture_survives_borrowed_wait_drop_and_projects_on_original_planning_cpu() {
    let mut fixture = Fixture::new_with_connector_setup(seed_source);
    let mut read = original_read(&fixture);
    drop_borrowed_wait_during_capture(&mut fixture, &mut read).await;

    let metadata = tokio::time::timeout(
        WAIT,
        poll_fn(|cx| {
            let result = poll_read(&mut fixture, &mut read, cx);
            assert!(read.local_health_failure().is_none());
            if result.is_pending() {
                cx.waker().wake_by_ref();
            }
            result
        }),
    )
    .await
    .expect("the original LIKE capture must finish")
    .unwrap();
    assert_eq!(metadata.identity, source_table(&fixture.key.catalog_name));
    assert_eq!(
        crate::connector::connector_write_default_at(&metadata.planning_facts, 0),
        Some(ColumnDefault::Int64(7))
    );
    // Read delivery requires actual capture, metadata CPU and installed I/O close.
    assert!(
        read.poll_close(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    assert!(read.local_health_failure().is_none());
    fixture.assert_original_generation_retained();
    drop(read);

    let witness = Arc::new(CpuWitness {
        cancellation: fixture.query_cancellation.clone(),
        first_thread: Mutex::new(None),
    });
    let planning = fixture.planning.as_ref().unwrap();
    let input = LikeColumnsCpuInput {
        metadata,
        control: SqlCompileControl::new(None, witness.clone()),
    };
    let columns = tokio::time::timeout(WAIT, planning.evaluate(move || input.run()))
        .await
        .expect("LIKE columns must exit their actual planning CPU task")
        .unwrap()
        .unwrap();
    let expected = vec![
        TableColumnDef {
            comment: None,
            name: "id".into(),
            data_type: SqlType::BigInt,
            nullable: false,
            default: Some(novarocks_sql::semantic::DefaultLiteral::Int(7)),
        },
        TableColumnDef {
            comment: None,
            name: "narrow".into(),
            data_type: SqlType::SmallInt,
            nullable: true,
            default: None,
        },
        TableColumnDef {
            comment: None,
            name: "bytes".into(),
            data_type: SqlType::Binary,
            nullable: false,
            default: None,
        },
        TableColumnDef {
            comment: None,
            name: "items".into(),
            data_type: SqlType::Array(Box::new(SqlType::BigInt)),
            nullable: true,
            default: None,
        },
    ];
    assert_eq!(columns, expected);
    assert_ne!(
        witness
            .first_thread
            .lock()
            .unwrap()
            .expect("LIKE CPU checkpoint"),
        std::thread::current().id()
    );
    drop(witness);
    tokio::time::timeout(WAIT, planning.close())
        .await
        .expect("the original LIKE planning CPU source must close")
        .unwrap();
    assert!(planning.local_health_failure().is_none());
    fixture.close_retired_resources(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn like_columns_and_create_publish_with_one_original_metadata_admission() {
    let mut fixture = Fixture::new_with_connector_setup(seed_source);
    let mut read = original_read(&fixture);
    let metadata = tokio::time::timeout(
        WAIT,
        poll_fn(|cx| {
            let result = poll_read(&mut fixture, &mut read, cx);
            if result.is_pending() {
                cx.waker().wake_by_ref();
            }
            result
        }),
    )
    .await
    .expect("source metadata must actually exit")
    .unwrap();
    let io = read
        .take_completed_io()
        .expect("one original positive I/O Source");
    let original_io = Arc::downgrade(&io);
    assert!(read.take_completed_io().is_none());
    drop(read);
    let input = LikeColumnsCpuInput {
        metadata,
        control: SqlCompileControl::unbounded(),
    };
    let columns = tokio::time::timeout(
        WAIT,
        fixture
            .planning
            .as_ref()
            .unwrap()
            .evaluate(move || input.run()),
    )
    .await
    .expect("the original planning CPU must actually exit")
    .unwrap()
    .unwrap();
    let (mut action, _) = fixture
        .action_for(
            "CREATE TABLE ice.atomic.events (LIKE ice.atomic.like_source) WITH (format_version = 3)",
            Some(columns),
            Some(io),
        )
        .await;
    assert!(matches!(
        fixture.finish_action(&mut action).await.unwrap(),
        StatementActionValue::Ok(StatementCommandCompletion::Empty)
    ));
    {
        let original = original_io
            .upgrade()
            .expect("same I/O Source is still retained");
        let target = action.source.as_ref().unwrap().io.as_ref().unwrap();
        assert!(Arc::ptr_eq(&original, target));
    }
    let (location, metadata) = fixture.catalog.load_table("atomic", "events").await;
    assert_published_metadata_file(&location, &metadata);
    let schema = metadata.current_schema();
    let fields = schema.as_struct().fields();
    assert_eq!(
        fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "narrow", "bytes", "items"]
    );
    assert!(fields[0].required);
    assert_eq!(fields[0].write_default, Some(super::Literal::long(7)));
    fixture.close(action, false).await;
    assert!(original_io.upgrade().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_like_capture_settles_original_cpu_and_io_after_root_cancellation() {
    let mut fixture = Fixture::new_with_connector_setup(seed_source);
    let mut read = original_read(&fixture);
    drop_borrowed_wait_during_capture(&mut fixture, &mut read).await;
    fixture
        .owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancel(CancellationReason::DeadlineExceeded);
    assert_eq!(
        fixture.owner.cancellation().reason(),
        Some(CancellationReason::DeadlineExceeded)
    );
    tokio::time::timeout(
        WAIT,
        poll_fn(|cx| {
            let closed = read.poll_close(cx);
            assert!(read.local_health_failure().is_none());
            if closed.is_pending() {
                cx.waker().wake_by_ref();
            }
            closed
        }),
    )
    .await
    .expect("the cancelled LIKE source must retain every original until close");
    assert!(!read.capture_in_flight_for_test());
    fixture.assert_original_generation_retained();
    drop(read);
    fixture.close_retired_resources(true).await;
}
