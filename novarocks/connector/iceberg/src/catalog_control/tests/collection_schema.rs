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

//! Which columns ANALYZE measures when the table schema is newer than its
//! snapshot. White-box: the read version leaves the connector only inside a
//! collection that a catalog table with real data files has started.

use super::super::*;
use super::{connector, context};
use crate::fixtures::statistics::{linear, schema, table_metadata};
use crate::iceberg::spec::{PrimitiveType, TableMetadata};

const LOCATION: &str = "file:///collection-schema";

fn loaded(connector: &IcebergMetadata, metadata: &TableMetadata) -> crate::iceberg::table::Table {
    crate::iceberg::table::Table::builder()
        .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
        .metadata(Arc::new(metadata.clone()))
        .file_io(crate::iceberg::io::FileIO::new_with_memory())
        .runtime(
            connector
                .runtime()
                .resources()
                .catalog_runtime()
                .iceberg_runtime()
                .clone(),
        )
        .build()
        .unwrap()
}

#[test]
fn a_collection_measures_the_columns_the_statement_resolved() {
    let (_executor, _warehouse, connector) = connector();
    let id = (1, "id", PrimitiveType::Int);
    let added = (2, "added", PrimitiveType::Int);
    let later = (3, "later", PrimitiveType::Int);
    // Snapshot 1 was written before `added` existed.
    let resolved = table_metadata(
        LOCATION,
        &[
            schema(std::slice::from_ref(&id)),
            schema(&[id.clone(), added.clone()]),
        ],
        &linear(1),
        Vec::new(),
    );
    let table = connector
        .staged_write_table_handle(
            &loaded(&connector, &resolved),
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            &context(),
        )
        .unwrap();
    let payload = connector.table_payload(&table).unwrap();
    // Another writer adds a column before the collection loads the table.
    let reloaded = resolved
        .into_builder(None)
        .add_current_schema(schema(&[id, added, later]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let collect = |selection| {
        connector.collection_session(
            StatisticsCollectionStartRequest {
                operation_id: novarocks_connector_types::testkit::connector_mutation_operation_id(),
                table: table.clone(),
                data_version: StatisticsDataVersion::new(Bytes::from_static(b"snapshot-1")),
                selection,
                context: context(),
            },
            payload.clone(),
            loaded(&connector, &reloaded),
        )
    };
    let explicit =
        |column: &str| StatisticsColumnSelection::explicit(vec![Arc::from(column)]).unwrap();
    for (selection, expected) in [
        (StatisticsColumnSelection::Default, vec![1, 2]),
        (explicit("added"), vec![2]),
    ] {
        let (_, _, read_version, requirements, _) = collect(selection).unwrap();
        assert_eq!(
            read_version,
            Some(StatisticsReadVersion {
                version_ordinal: 1,
                schema_id: 1,
            })
        );
        let measured = requirements
            .iter()
            .map(|requirement| requirement.artifact().input_fields()[0])
            .collect::<Vec<_>>();
        assert_eq!(measured, expected);
    }
    let error = collect(explicit("later")).err().unwrap();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}
