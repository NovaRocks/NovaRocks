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

use super::super::*;
use crate::analysis::{JoinKind, OutputColumn};
use arrow::datatypes::DataType;

fn c(name: &str, nullable: bool) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::UNSET,
        name: name.into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, nullable),

        is_internal: false,
    }
}

#[test]
fn inner_preserves_nullability() {
    let out = widen_for_join_kind(JoinKind::Inner, vec![c("a", false)], vec![c("b", false)]);
    assert_eq!(out.len(), 2);
    assert!(!out[0].value_type.nullable());
    assert!(!out[1].value_type.nullable());
}

#[test]
fn left_outer_widens_right() {
    let out = widen_for_join_kind(
        JoinKind::LeftOuter,
        vec![c("a", false)],
        vec![c("b", false)],
    );
    assert!(!out[0].value_type.nullable(), "left side preserved");
    assert!(out[1].value_type.nullable(), "right side widened");
}

#[test]
fn right_outer_widens_left() {
    let out = widen_for_join_kind(
        JoinKind::RightOuter,
        vec![c("a", false)],
        vec![c("b", false)],
    );
    assert!(out[0].value_type.nullable(), "left side widened");
    assert!(!out[1].value_type.nullable(), "right side preserved");
}

#[test]
fn full_outer_widens_both() {
    let out = widen_for_join_kind(
        JoinKind::FullOuter,
        vec![c("a", false)],
        vec![c("b", false)],
    );
    assert!(out[0].value_type.nullable());
    assert!(out[1].value_type.nullable());
}

#[test]
fn left_semi_returns_left_only() {
    let out = widen_for_join_kind(JoinKind::LeftSemi, vec![c("a", false)], vec![c("b", false)]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].name, "a");
    assert!(!out[0].value_type.nullable());
}

#[test]
fn right_anti_returns_right_only() {
    let out = widen_for_join_kind(
        JoinKind::RightAnti,
        vec![c("a", false)],
        vec![c("b", false)],
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].name, "b");
}

#[test]
fn inner_with_nullable_source_column_preserves_flags() {
    // Inner join does not widen. If the source column was nullable, it stays nullable.
    // If not, it stays non-nullable. The Inner arm is a pure concatenation.
    let out = widen_for_join_kind(
        JoinKind::Inner,
        vec![c("a", true), c("a2", false)],
        vec![c("b", false)],
    );
    assert_eq!(out.len(), 3);
    assert!(
        out[0].value_type.nullable(),
        "nullable source stays nullable"
    );
    assert!(
        !out[1].value_type.nullable(),
        "non-nullable source stays non-nullable"
    );
    assert!(
        !out[2].value_type.nullable(),
        "non-nullable source on right stays non-nullable"
    );
}
