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

use arrow::datatypes::TimeUnit;
use novarocks_connector_iceberg::typed_read::{
    TableChangesFunctionHandle, TableChangesFunctionHandleParams, TableChangesReadIdentity,
};
use novarocks_type_contract::{TemporalPrecision, TemporalType};

#[test]
fn table_changes_describes_wide_ordered_columns_and_reads_a_narrow_projection() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let configuration = parse_catalog_configuration(
        "ice",
        &[(
            "iceberg.catalog.warehouse".into(),
            warehouse.path().display().to_string(),
        )],
    )
    .unwrap();
    let io = runtime.handle().clone();
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(io.clone())),
        TokioRefreshExecutor::shared(io.clone()),
        Arc::new(TokioFileIoSpawner::new(io.clone())),
    );
    let context = IcebergMetadataContext::try_new(
        IcebergCatalogControlState::new(configuration),
        IcebergMetadataResources::new(binding, io),
    )
    .unwrap();
    let instance_id = ConnectorInstanceId::parse("ice").unwrap();
    let adapter = Arc::new(IcebergTypedBoundary::new(
        ConnectorInstanceDescriptor {
            instance_id: instance_id.clone(),
            provider_id: ConnectorProviderId::parse(novarocks_connector_iceberg::PROVIDER_ID)
                .unwrap(),
        },
        ProviderBindingEpoch::new(),
        CatalogHandle::new(instance_id, CatalogVersion::from_bytes([1; 32])),
        HiveTransactionHandle::new(true, [2; 16]),
        Arc::new(context),
    ))
    .read_runtime_adapter();
    let schema = Schema::builder()
        .with_fields((1..=4093).map(|id| {
            let name = if id == 1 {
                "_change_type".into()
            } else {
                format!("c{id}")
            };
            Arc::new(NestedField::optional(
                id,
                name,
                Type::Primitive(PrimitiveType::String),
            ))
        }))
        .build()
        .unwrap();
    let table = adapter.wrap_table(IcebergRuntimeRelation::TableFunction(
        TableChangesFunctionHandle::try_new(TableChangesFunctionHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").unwrap(),
            table_schema_json: serde_json::to_string(&schema).unwrap(),
            name_mapping_json: None,
            read_identity: TableChangesReadIdentity::try_new(
                uuid::Uuid::from_u128(1),
                [7; 32],
                100,
                90,
            )
            .unwrap(),
        })
        .unwrap(),
    ));
    let session =
        ConnectorSession::try_new("q", "u", "UTC", "en_US", std::time::SystemTime::UNIX_EPOCH)
            .unwrap();

    let columns = adapter.get_column_bindings(&session, &table).unwrap();
    assert_eq!(columns.len(), 4097);
    assert!(columns.iter().all(|column| !column.is_hidden()));
    assert_eq!(columns[0].name(), "_change_type");
    assert_eq!(
        columns[4093..].iter().map(|c| c.name()).collect::<Vec<_>>(),
        [
            "_change_type",
            "_change_version_id",
            "_change_timestamp",
            "_change_ordinal"
        ],
    );
    let handles: Vec<_> = columns
        .iter()
        .map(|column| column.column().clone())
        .collect();
    let mut request = |_| Ok(());
    let mut work = |_| Ok(());
    let mut creation =
        ConnectorReadSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut work);
    let all = adapter
        .read_public_schema(&session, &table, &handles, &mut creation)
        .unwrap();
    let execution = all.execution_schema().unwrap();
    assert_eq!(execution.bindings().len(), 4097);
    assert!(execution.bindings()[0].nullable());
    let event = &execution.bindings()[4093..];
    assert!(event.iter().all(|binding| !binding.nullable()));
    assert_eq!(event[0].data_type(), &DataType::Utf8View);
    assert_eq!(event[1].data_type(), &DataType::Int64);
    assert_eq!(
        event[2].value_type().temporal(),
        Some(TemporalType::TimestampWithTimeZone(
            TemporalPrecision::new(3).unwrap()
        )),
    );
    assert_eq!(event[2].data_type(), &DataType::FixedSizeBinary(14));
    assert_eq!(event[3].data_type(), &DataType::Int32);
    let source = all.source_schema_facts().unwrap();
    assert_eq!(source.field_fact(&[0]).unwrap().field_id(), Some(1));
    assert!(
        source.field_facts()[4093..]
            .iter()
            .all(|fact| fact.field_id().is_none())
    );
    assert_eq!(
        source.shape().schema().field(4095).data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
    );

    let selected = adapter
        .read_public_schema(&session, &table, &handles[4096..], &mut creation)
        .unwrap();
    assert_eq!(selected.schema().fields().len(), 1);
    assert_eq!(selected.schema().field(0).name(), "_change_ordinal");
}
