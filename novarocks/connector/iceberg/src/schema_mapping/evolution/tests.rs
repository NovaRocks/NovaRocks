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
use crate::iceberg::spec::{NestedField, PrimitiveType, StructType, Type};
use crate::schema_mapping::{mapped_path_id, parse_name_mapping};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

fn column(id: i32, name: &str) -> Arc<NestedField> {
    Arc::new(NestedField::optional(
        id,
        name,
        Type::Primitive(PrimitiveType::Int),
    ))
}

fn physical(names: &[&str]) -> SchemaRef {
    Arc::new(ArrowSchema::new(
        names
            .iter()
            .map(|name| Field::new(*name, DataType::Int32, true))
            .collect::<Vec<_>>(),
    ))
}

#[test]
fn rename_preserves_old_path_but_cannot_capture_an_ignored_column() {
    let original =
        parse_name_mapping(r#"[{"field-id":1,"names":["a"]},{"names":["unused"]}]"#).unwrap();
    let schema = Schema::builder()
        .with_fields([column(1, "b")])
        .build()
        .unwrap();
    let renamed = evolve(&original, &schema, 1, false).unwrap();
    assert_eq!(renamed.fields()[0].names(), ["a", "b"]);
    assert_eq!(renamed.fields()[1], original.fields()[1]);
    check_retained_file(&physical(&["a"]), &original, &renamed).unwrap();
    for other in ["b", "B"] {
        assert!(check_retained_file(&physical(&["a", other]), &original, &renamed).is_err());
    }
    let schema = Schema::builder()
        .with_fields([column(1, "b"), column(2, "a")])
        .build()
        .unwrap();
    let reused = evolve(&renamed, &schema, 2, true).unwrap();
    assert!(check_retained_file(&physical(&["a"]), &renamed, &reused).is_err());
    check_retained_file(&physical(&["b"]), &renamed, &reused).unwrap();
    assert_eq!(mapped_path_id(&reused, &["a".into()]).unwrap(), Some(2));
}

#[test]
fn added_field_cannot_revive_old_bytes_or_override_a_placeholder() {
    let previous =
        parse_name_mapping(r#"[{"field-id":1,"names":["a"]},{"names":["unused"]}]"#).unwrap();
    for name in ["unused", "A", "future"] {
        let schema = Schema::builder()
            .with_fields([column(1, "a"), column(2, name)])
            .build()
            .unwrap();
        let result = evolve(&previous, &schema, 2, true);
        if name == "future" {
            assert!(
                check_retained_file(&physical(&["a", "future"]), &previous, &result.unwrap())
                    .is_err()
            );
        } else {
            assert!(result.is_err());
        }
    }
}

#[test]
fn sibling_scopes_stay_separate_and_java_dot_collisions_are_detected() {
    let parent = |id, name: &str| {
        Arc::new(NestedField::optional(
            id,
            name,
            Type::Struct(StructType::new(vec![column(id + 1, "city")])),
        ))
    };
    let original = parse_name_mapping(r#"[{"field-id":1,"names":["info"],"fields":[{"field-id":2,"names":["town"]}]},{"field-id":3,"names":["other"],"fields":[{"field-id":4,"names":["city"]}]}]"#).unwrap();
    let schema = Schema::builder()
        .with_fields([parent(1, "info"), parent(3, "other")])
        .build()
        .unwrap();
    let next = evolve(&original, &schema, 2, false).unwrap();
    assert_eq!(next.fields()[1], original.fields()[1]);
    assert!(check_retained_file(&physical(&["info.city"]), &original, &next).is_err());
    check_retained_file(&physical(&["free.name"]), &original, &next).unwrap();
}
