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

use super::super::{ConnectorColumnPath, prepare_schema_updates};
use super::*;
use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadataBuilder, Type,
};

#[test]
fn rename_guards_an_initially_absent_main_and_only_updates_existing_mappings() {
    for mapped in [false, true] {
        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let mut properties = HashMap::new();
        if mapped {
            properties.insert(
                PROPERTY.to_owned(),
                r#"[{"field-id":1,"names":["a","old"]}]"#.to_owned(),
            );
        }
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory://warehouse/test".to_owned(),
            FormatVersion::V2,
            properties,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let change = ConnectorSchemaChange::RenameColumn {
            path: ConnectorColumnPath {
                segments: vec!["a".into()],
            },
            to: "b".into(),
        };
        let mut prepared = prepare_schema_updates(&metadata, &change).unwrap();
        let mappings = stage(&metadata, &change, &mut prepared).unwrap();
        assert!(prepared.requirements.iter().any(|req| matches!(req,
            TableRequirement::RefSnapshotIdMatch{r#ref:name,snapshot_id:None} if name=="main")));
        assert!(prepared.updates.iter().any(|update| matches!(update,
            TableUpdate::AddSchema{schema} if schema.field_by_id(1).unwrap().name=="b")));
        let value = prepared.updates.iter().find_map(|update| match update {
            TableUpdate::SetProperties { updates } => updates.get(PROPERTY),
            _ => None,
        });
        if mapped {
            let (_, after) = mappings.unwrap();
            assert_eq!(after.fields()[0].names(), ["a", "old", "b"]);
            assert_eq!(parse_name_mapping(value.unwrap()).unwrap(), after);
        } else {
            assert!(value.is_none());
            assert!(mappings.is_none());
        }
    }
}
