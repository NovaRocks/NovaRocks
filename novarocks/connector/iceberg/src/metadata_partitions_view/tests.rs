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
use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, Schema, SortOrder, TableMetadataBuilder,
};
use crate::metadata_batch_reader::{
    MetadataTableType, metadata_output_execution_schema, metadata_table_output_columns,
};
use novarocks_scalar_types::{ValueKind, ValueLogicalType, ValueTypeStorageLifetime};
use std::collections::HashMap;

#[test]
fn generated_partitions_round_trips_quoted_source_and_metric_types() {
    let extra = [
        ("select", PrimitiveType::Uuid),
        ("mixed\"name", PrimitiveType::Fixed(6)),
        ("utc_ns", PrimitiveType::TimestamptzNs),
    ];
    for (partitioned, report_metrics) in [(true, true), (true, false), (false, true)] {
        let mut columns = vec![
            NestedField::required(1, "identity_id", Type::Primitive(PrimitiveType::Int)).into(),
        ];
        if report_metrics {
            columns.extend(extra.iter().enumerate().map(|(index, (name, ty))| {
                Arc::new(NestedField::optional(
                    index as i32 + 2,
                    *name,
                    Type::Primitive(ty.clone()),
                ))
            }));
        }
        let schema = Schema::builder().with_fields(columns).build().unwrap();
        let spec = if partitioned {
            PartitionSpec::builder(Arc::new(schema.clone()))
                .add_partition_field("identity_id", "identity_id", Transform::Identity)
                .unwrap()
                .build()
                .unwrap()
        } else {
            PartitionSpec::unpartition_spec()
        };
        let metadata = TableMetadataBuilder::new(
            schema,
            spec.into_unbound(),
            SortOrder::unsorted_order(),
            "file:///partitions-view-test".into(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
        let columns =
            metadata_table_output_columns(MetadataTableType::Files, &metadata, &mut creation)
                .unwrap();
        let files = metadata_output_execution_schema(&columns, &mut creation).unwrap();
        let derived = definition(
            "ice",
            "warehouse",
            "a\"table",
            &metadata,
            &files,
            &mut creation,
        )
        .unwrap();
        assert_eq!(derived.name.as_ref(), "a\"table$partitions");
        let body = novarocks_sql_parser::parser::parse_query(&derived.definition.raw_sql).unwrap();
        let ast::SetExpr::Select(select) = body.body.as_ref() else {
            panic!("partitions SELECT");
        };
        let Some(ast::Relation::Table(files)) = &select.from else {
            panic!("source Files relation");
        };
        assert!(files.name.parts.iter().all(|part| part.quoted));
        assert_eq!(
            files
                .name
                .parts
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>(),
            ["ice", "warehouse", "a\"table$files"]
        );
        assert!(files.query_period.is_none());
        assert!(select.selection.is_none());
        assert_eq!(select.group_by.is_some(), partitioned);
        assert!(select.having.is_none());
        let names = derived
            .definition
            .columns
            .iter()
            .map(|column| column.name.as_ref())
            .collect::<Vec<_>>();
        let mut expected = vec!["record_count", "file_count", "total_size"];
        if partitioned {
            expected.insert(0, "partition");
        }
        if report_metrics {
            expected.push("data");
        }
        assert_eq!(names, expected);
        if report_metrics {
            let data = derived
                .definition
                .columns
                .last()
                .unwrap()
                .value_type
                .value_type();
            assert!(!data.nullable());
            let ValueKind::Struct(fields) = data.kind() else {
                panic!("named data row");
            };
            let expected_names = extra.iter().map(|(name, _)| *name).collect::<Vec<_>>();
            let names = fields.iter().map(|field| field.name()).collect::<Vec<_>>();
            if partitioned {
                assert_eq!(names, expected_names);
            } else {
                assert_eq!(&names[1..], expected_names);
            }
            let at = usize::from(!partitioned);
            let min_type = |index: usize| {
                let stats = fields[at + index].value_type();
                assert!(stats.nullable());
                let ValueKind::Struct(metrics) = stats.kind() else {
                    panic!("one field's statistic row");
                };
                assert_eq!(
                    metrics.iter().map(|field| field.name()).collect::<Vec<_>>(),
                    ["min", "max", "null_count", "nan_count"]
                );
                metrics[0].value_type()
            };
            assert_eq!(min_type(0).domain(), Some(ValueLogicalType::Uuid));
            assert!(matches!(min_type(1).kind(), ValueKind::Binary));
            assert_eq!(
                min_type(2).temporal(),
                crate::temporal::declaration(&PrimitiveType::TimestamptzNs)
            );
        }
    }
}
