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

//! Check the private mapping of nullable and annotated source fields.

use super::super::project_column;
use super::{definitions, projected, record_declaration};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_types::ConnectorTableDefinitionType as D;

#[test]
fn m07_connector_variant_refuses_nullable_and_annotation_contradictions() {
    let original = Field::new("v", DataType::LargeBinary, true);
    let facts = definitions(&original, D::Variant);
    assert!(project_column(&facts, 0, &original.clone().with_nullable(false)).is_err());
    for marker in ["unknown", "uuid", "json"] {
        let field =
            original
                .clone()
                .with_metadata(std::collections::HashMap::<String, String>::from([(
                    novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_string(),
                    marker.to_string(),
                )]));
        assert!(project_column(&facts, 0, &field).is_err());
        let child =
            Field::new("id", DataType::Int32, false).with_metadata(std::collections::HashMap::<
                String,
                String,
            >::from([(
                novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_string(),
                marker.to_string(),
            )]));
        let record = Field::new(
            "r",
            DataType::Struct(vec![child, original.clone()].into()),
            true,
        );
        assert!(projected(&record, record_declaration()).is_err());
    }
}
