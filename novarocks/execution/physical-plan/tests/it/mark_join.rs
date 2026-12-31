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

use arrow_schema::DataType;
use novarocks_physical_plan::testkit::mark_join::mark_fragment;
use novarocks_physical_plan::*;

#[test]
fn left_mark_preserves_probe_and_declares_nullable_boolean_origin() {
    let fragment = mark_fragment(
        ValueType::new(DataType::Boolean, true),
        NodeId::new(3),
        true,
        false,
        true,
    )
    .unwrap();
    validate_fragment(&fragment, &FragmentCuts::default()).unwrap();
    for side in [JoinSide::Left, JoinSide::Right] {
        assert!(!JoinKind::LeftMark.key_filter_reaches_side(side));
        assert!(!JoinKind::LeftMark.side_only_loses_rows(side));
    }
}

#[test]
fn left_mark_rejects_wrong_origin_type_and_outputs() {
    for (ty, owner, probe, build, hash) in [
        (
            ValueType::new(DataType::Boolean, false),
            NodeId::new(3),
            true,
            false,
            true,
        ),
        (
            ValueType::new(DataType::Int64, true),
            NodeId::new(3),
            true,
            false,
            true,
        ),
        (
            ValueType::new(DataType::Boolean, true),
            NodeId::new(1),
            true,
            false,
            true,
        ),
        (
            ValueType::new(DataType::Boolean, true),
            NodeId::new(3),
            false,
            false,
            true,
        ),
        (
            ValueType::new(DataType::Boolean, true),
            NodeId::new(3),
            true,
            true,
            true,
        ),
        (
            ValueType::new(DataType::Boolean, true),
            NodeId::new(3),
            false,
            false,
            false,
        ),
    ] {
        assert!(mark_fragment(ty, owner, probe, build, hash).is_err());
    }
}

#[test]
fn existence_requires_non_nullable_boolean_for_both_algorithms() {
    for hash in [true, false] {
        for nullable in [true, false] {
            let fragment = novarocks_physical_plan::testkit::mark_join::mark_fragment_with_member(
                ValueType::new(DataType::Boolean, nullable),
                NodeId::new(3),
                true,
                false,
                hash,
                false,
            );
            assert_eq!(fragment.is_ok(), !nullable);
        }
    }
}
