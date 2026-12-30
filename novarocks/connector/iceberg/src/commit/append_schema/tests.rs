// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::iceberg::spec::{Literal, PrimitiveType};
use std::sync::Arc;

fn column(id: i32) -> NestedField {
    NestedField::optional(id, format!("f{id}"), Type::Primitive(PrimitiveType::Long))
}

#[test]
fn registered_files_keep_their_own_missing_column_semantics() {
    let old = column(2);
    let mut new = old.clone();
    new.initial_default = Some(Literal::long(10));
    let file = |ids| FileBinding {
        version: FormatVersion::V3,
        bound_leaves: Some(ids),
    };
    file(&[1, 2]).field(&old, &new).unwrap();
    assert!(file(&[1]).field(&old, &new).is_err());
    new.initial_default = None;
    new.write_default = Some(Literal::long(20));
    file(&[1]).field(&old, &new).unwrap();
    let original = StructType::new(vec![Arc::new(column(1))]);
    new.required = true;
    let extended = |extra| StructType::new(vec![Arc::new(column(1)), Arc::new(extra)]);
    assert!(
        file(&[1])
            .structure(&original, &extended(new.clone()))
            .is_err()
    );
    new.initial_default = Some(Literal::long(30));
    file(&[1]).structure(&original, &extended(new)).unwrap();
}

#[test]
fn nested_fields_can_be_renamed_but_cannot_be_moved_between_parents() {
    let parent = |id, child| {
        Arc::new(NestedField::optional(
            id,
            format!("f{id}"),
            Type::Struct(StructType::new(vec![Arc::new(child)])),
        ))
    };
    let original = StructType::new(vec![parent(1, column(2)), parent(3, column(4))]);
    let mut renamed = column(2);
    renamed.name = "new_name".into();
    let ordered = StructType::new(vec![parent(3, column(4)), parent(1, renamed)]);
    let moved = StructType::new(vec![parent(3, column(2)), parent(1, column(4))]);
    for bound_leaves in [None, Some([2].as_slice())] {
        let file = FileBinding {
            version: FormatVersion::V2,
            bound_leaves,
        };
        file.structure(&original, &ordered).unwrap();
        assert!(file.structure(&original, &moved).is_err());
    }
}

#[test]
fn missing_registered_values_follow_the_promoted_initial_default() {
    let mut old = NestedField::optional(2, "rating", Type::Primitive(PrimitiveType::Int));
    old.initial_default = Some(Literal::int(9));
    let mut new = column(2);
    new.initial_default = Some(Literal::long(9));
    new.write_default = Some(Literal::long(16));
    let absent = FileBinding {
        version: FormatVersion::V3,
        bound_leaves: Some(&[1]),
    };
    absent.field(&old, &new).unwrap();
    new.initial_default = Some(Literal::long(16));
    assert!(absent.field(&old, &new).is_err());
    FileBinding {
        version: FormatVersion::V3,
        bound_leaves: Some(&[1, 2]),
    }
    .field(&old, &new)
    .unwrap();
}

#[test]
fn registered_file_without_a_date_column_requires_the_same_midnight_in_v3() {
    let old = NestedField::optional(2, "d", Type::Primitive(PrimitiveType::Date))
        .with_initial_default(Literal::date(-1));
    for (target, midnight) in [
        (PrimitiveType::Timestamp, -86_400_000_000),
        (PrimitiveType::TimestampNs, -86_400_000_000_000),
    ] {
        let mut new = NestedField::optional(2, "d", Type::Primitive(target))
            .with_initial_default(Literal::timestamp(midnight));
        let mut file = FileBinding {
            version: FormatVersion::V2,
            bound_leaves: Some(&[1]),
        };
        assert!(file.field(&old, &new).is_err());
        file.version = FormatVersion::V3;
        file.field(&old, &new).unwrap();
        new.initial_default = Some(Literal::timestamp(midnight + 1));
        assert!(file.field(&old, &new).is_err());
    }
}
