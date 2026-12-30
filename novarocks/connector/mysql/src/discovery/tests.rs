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
use crate::config::{TypeOptions, tests::column};
use novarocks_connector_types::LocalConnectorBindingEpoch;
use novarocks_scalar_types::ValueTypeStorageLifetime;
#[test]
fn one_definition_produces_the_same_typed_columns_for_show_and_planning() {
    let options = TypeOptions {
        decimals: "MAP_TO_NUMBER",
        scale: 0,
        rounding: "UNNECESSARY",
        unsupported: "IGNORE",
    };
    let catalog_name = CatalogName::parse("orders").unwrap();
    let binding = || Binding {
        query: None,
        pushdown: novarocks_connector_types::RelationPushdown::Automatic,
        row_count: "$rows".into(),
        key: LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([3; 16]),
        },
        identity: ConnectorTableIdentity {
            catalog_name: catalog_name.clone(),
            namespace: "shop".into(),
            table: "orders".into(),
        },
        remote: ("Shop".into(), "Orders".into()),
        raw: Arc::from([]),
        columns: [
            "decimal",
            "bigint",
            "int",
            "json",
            "date",
            "time",
            "datetime",
            "timestamp",
            "varbinary",
        ]
        .into_iter()
        .enumerate()
        .map(|(i, kind)| {
            let mut raw = column(
                kind,
                if kind == "bigint" {
                    "bigint unsigned"
                } else {
                    kind
                },
            );
            raw.name = format!("C{i}");
            raw.bind(options, &Default::default(), true)
                .unwrap()
                .unwrap()
        })
        .collect(),
    };
    let mut allocate = |_| Ok(());
    let mut work = |_| Ok(());
    let mut creation = Creation::new(ValueTypeStorageLifetime::pure(), &mut allocate, &mut work);
    let discovered = binding()
        .discover(
            DiscoveryProjection {
                columns: Some(DiscoveryColumnProjection {
                    data_type: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &mut creation,
        )
        .unwrap();
    let metadata = binding().metadata(&mut creation).unwrap();
    assert_eq!(discovered.columns.len(), 9);
    assert!(metadata.source_read_facts().is_some());
    for (ordinal, (column, field)) in discovered
        .columns
        .iter()
        .zip(metadata.schema().fields())
        .enumerate()
    {
        assert_eq!(column.name.as_ref(), field.name());
        assert_eq!(column.nullable, field.is_nullable());
        assert_eq!(
            column.data_type.as_ref(),
            metadata.execution_schema().binding(ordinal)
        );
    }
    assert_eq!(
        metadata.schema().field(1).data_type(),
        &DataType::Decimal128(20, 0)
    );
}
