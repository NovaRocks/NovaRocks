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

use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::optimizer::rewrite::rules::predicate_pushdown::predicate_group::PredicateGroup;

#[derive(Clone, Debug, Default)]
#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) struct ClassifiedPredicates {
    pub(crate) left_pushdown: Vec<PredicateGroup>,
    pub(crate) right_pushdown: Vec<PredicateGroup>,
    pub(crate) join_residual: Vec<PredicateGroup>,
    pub(crate) remain_above_join: Vec<PredicateGroup>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
enum SideTarget {
    Left,
    Right,
    Both,
    Neither,
    Outside,
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn classify_predicate_groups(
    join_type: JoinKind,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    groups: Vec<PredicateGroup>,
) -> ClassifiedPredicates {
    let mut out = ClassifiedPredicates::default();
    for group in groups {
        match classify_group(&group, left_ids, right_ids) {
            SideTarget::Left if may_push_left(join_type) => out.left_pushdown.push(group),
            SideTarget::Left => out.remain_above_join.push(group),
            SideTarget::Right if may_push_right(join_type) => out.right_pushdown.push(group),
            SideTarget::Right => out.remain_above_join.push(group),
            SideTarget::Both if may_place_cross_side_in_join(join_type) => {
                out.join_residual.push(group)
            }
            SideTarget::Both => out.remain_above_join.push(group),
            SideTarget::Neither if may_push_left(join_type) => out.left_pushdown.push(group),
            SideTarget::Neither => out.remain_above_join.push(group),
            SideTarget::Outside => out.remain_above_join.push(group),
        }
    }
    out
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn classify_group(
    group: &PredicateGroup,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
) -> SideTarget {
    if group.referenced_ids.is_empty() {
        return SideTarget::Neither;
    }
    let mut left = false;
    let mut right = false;
    for id in &group.referenced_ids {
        match (left_ids.contains(id), right_ids.contains(id)) {
            (true, false) => left = true,
            (false, true) => right = true,
            (true, true) => return SideTarget::Outside,
            (false, false) => return SideTarget::Outside,
        }
    }
    match (left, right) {
        (true, false) => SideTarget::Left,
        (false, true) => SideTarget::Right,
        (true, true) => SideTarget::Both,
        (false, false) => SideTarget::Neither,
    }
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn may_push_left(join_type: JoinKind) -> bool {
    matches!(
        join_type,
        JoinKind::Inner
            | JoinKind::Cross
            | JoinKind::LeftOuter
            | JoinKind::LeftSemi
            | JoinKind::LeftAnti
            | JoinKind::NullAwareLeftAnti
    )
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn may_push_right(join_type: JoinKind) -> bool {
    matches!(
        join_type,
        JoinKind::Inner
            | JoinKind::Cross
            | JoinKind::RightOuter
            | JoinKind::RightSemi
            | JoinKind::RightAnti
    )
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn may_place_cross_side_in_join(join_type: JoinKind) -> bool {
    matches!(join_type, JoinKind::Inner | JoinKind::Cross)
}

#[cfg(test)]
mod tests;
