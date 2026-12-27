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

//! Check how the internal statistics requirements bind integer declarations by field ID.

use super::super::{StatisticsColumnSelection, collection_requirements};
use super::execution_fixture;
use crate::iceberg::spec::{PrimitiveType, Type};
use arrow::datatypes::DataType;
use std::sync::Arc;

#[test]
fn collection_preserves_actual_property_domains_and_plain_carriers() {
    let schema = crate::iceberg::spec::Schema::builder()
        .with_fields(vec![
            Arc::new(crate::iceberg::spec::NestedField::optional(
                1,
                "tiny",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(crate::iceberg::spec::NestedField::optional(
                2,
                "small",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(crate::iceberg::spec::NestedField::optional(
                3,
                "n",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(crate::iceberg::spec::NestedField::optional(
                4,
                "raw",
                Type::Primitive(PrimitiveType::Binary),
            )),
            Arc::new(crate::iceberg::spec::NestedField::optional(
                5,
                "fixed",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
        ])
        .build()
        .unwrap();
    let properties = [(
        crate::schema_mapping::nominal_declaration::PROPERTY.into(),
        r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"},{"id":2,"domain":"smallint"}]}"#
            .into(),
    )]
    .into();
    let execution = execution_fixture(&schema, properties);
    let requirements =
        collection_requirements(&schema, &execution, &StatisticsColumnSelection::Default).unwrap();
    use novarocks_scalar_types::ValueLogicalType;
    assert_eq!(
        requirements
            .iter()
            .map(|requirement| requirement.input().value_type().logical_type())
            .collect::<Vec<_>>(),
        vec![
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
            ValueLogicalType::Physical
        ]
    );
    assert_eq!(
        requirements
            .iter()
            .map(|requirement| requirement.input().data_type().clone())
            .collect::<Vec<_>>(),
        vec![
            DataType::Int8,
            DataType::Int16,
            DataType::BinaryView,
            DataType::BinaryView,
            DataType::BinaryView
        ]
    );
    assert_eq!(
        requirements
            .iter()
            .map(|requirement| requirement.artifact().input_fields().to_vec())
            .collect::<Vec<_>>(),
        vec![vec![1], vec![2], vec![3], vec![4], vec![5]]
    );
}
