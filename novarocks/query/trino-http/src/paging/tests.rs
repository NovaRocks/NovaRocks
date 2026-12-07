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

use super::{
    PAGE_TARGET, PIPELINE_ENVELOPE_HEADROOM, PagePipeline, ResultSourceBacking, ResultWindowAlias,
    StageTreeNode, StageTreeUnavailable, stage_json_bound, try_stage_tree,
};
use novarocks_result_types::BorrowedPayloadSpan;
use novarocks_workload_control::{
    ResultCapacityConfig, ResultWindowClass, WorkClass, WorkRequest, WorkloadConfig,
    WorkloadControl,
};
use serde::{Serialize, Serializer, ser::SerializeStruct};
use serde_json::json;
use std::{cell::Cell, num::NonZeroU32};

fn with_window(budget: u64, run: impl FnOnce(ResultWindowAlias)) {
    let workload = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    let capacity = workload
        .configure_result_capacity(ResultCapacityConfig {
            all_objects_bytes: [budget; 4],
            ..ResultCapacityConfig::V1
        })
        .unwrap();
    workload.mark_ready().unwrap();
    let (root, window) = workload
        .root_admission()
        .try_begin_root_with_result(
            WorkRequest::new(WorkClass::Management),
            ResultWindowClass::Local,
        )
        .unwrap();
    run(window.retain_alias());
    drop(window);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    root.owner.complete();
    root.business.release();
}

struct Stage<'a> {
    fields: StageFields<'a>,
    upstream: &'a [usize],
}

struct StageFields<'a> {
    id: &'a str,
    encodes: Cell<usize>,
}

impl Serialize for StageFields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.encodes.set(self.encodes.get() + 1);
        let mut fields = serializer.serialize_struct("StageStats", 2)?;
        fields.serialize_field("stageId", self.id)?;
        fields.serialize_field("nodes", &u64::MAX)?;
        fields.end()
    }
}

impl<'a> Stage<'a> {
    fn new(id: &'a str, upstream: &'a [usize]) -> Self {
        Self {
            fields: StageFields {
                id,
                encodes: Cell::new(0),
            },
            upstream,
        }
    }
}

impl<'a> StageTreeNode for Stage<'a> {
    type Fields = StageFields<'a>;

    fn fields(&self) -> &Self::Fields {
        &self.fields
    }

    fn upstream(&self) -> &[usize] {
        self.upstream
    }

    fn stage_id(&self) -> &str {
        self.fields.id
    }
}

#[test]
fn shared_stage_is_encoded_once_after_full_reservation_and_replay_keeps_its_charge() {
    let budget = 64 * 1024;
    let stages = [
        Stage::new("root", &[2, 1]),
        Stage::new("right", &[3, 4]),
        Stage::new("left\0", &[3]),
        Stage::new("shared", &[4]),
        Stage::new("leaf", &[]),
        Stage::new("unreachable", &[]),
    ];
    let bound = stages[..5]
        .iter()
        .map(|stage| stage_json_bound(stage).unwrap() as u64)
        .sum::<u64>();
    with_window(budget, |window| {
        let blocker = window
            .reserve_payload_bytes(budget - PIPELINE_ENVELOPE_HEADROOM - bound + 1)
            .unwrap();
        assert_eq!(
            try_stage_tree(
                0,
                &stages,
                &window.replay_budget(),
                PIPELINE_ENVELOPE_HEADROOM
            ),
            Err(StageTreeUnavailable::InsufficientCapacity)
        );
        assert!(stages.iter().all(|stage| stage.fields.encodes.get() == 0));
        assert_eq!(window.retained_payload_bytes(), blocker.bytes());
        drop(blocker);

        let tree = try_stage_tree(
            0,
            &stages,
            &window.replay_budget(),
            PIPELINE_ENVELOPE_HEADROOM,
        )
        .unwrap();
        let node =
            |id: &str, stages| json!({"stageId": id, "nodes": u64::MAX, "subStages": stages});
        let leaf = node("leaf", vec![]);
        let shared = node("shared", vec![leaf]);
        let left = node("left\0", vec![shared]);
        let right = node("right", vec![]);
        let expected = node("root", vec![left, right]);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&tree).unwrap(),
            expected
        );
        assert!(
            stages[..5]
                .iter()
                .all(|stage| stage.fields.encodes.get() == 1)
        );
        assert_eq!(stages[5].fields.encodes.get(), 0);
        let replay = tree.clone();
        let frame = replay.slice(1..);
        drop((tree, replay));
        assert_eq!(window.retained_payload_bytes(), bound);
        drop(frame);
        assert_eq!(window.retained_payload_bytes(), 0);
    });
}

#[test]
fn a_deep_output_chain_uses_the_same_iterative_encoder() {
    let depth = 1024;
    let upstream: Vec<_> = (1..depth).collect();
    let stages: Vec<_> = (0..depth)
        .map(|index| Stage::new("stage", upstream.get(index..index + 1).unwrap_or_default()))
        .collect();
    with_window(2 * PAGE_TARGET as u64, |window| {
        let tree = try_stage_tree(
            0,
            &stages,
            &window.replay_budget(),
            PIPELINE_ENVELOPE_HEADROOM,
        )
        .unwrap();
        assert_eq!(
            tree.iter()
                .rev()
                .take_while(|&&c| c == b']' || c == b'}')
                .count(),
            2 * depth
        );
        assert!(stages.iter().all(|stage| stage.fields.encodes.get() == 1));
    });
}

#[test]
fn lazy_rows_leave_headroom_then_grow_to_the_existing_row_limit_after_replay_exits() {
    with_window((3 * PAGE_TARGET) as u64, |window| {
        let source = ResultSourceBacking::Local { retained_bytes: 1 };
        let mut pipeline = PagePipeline::new(window.clone(), 0, source).unwrap();
        let limit = pipeline.row_limit();
        pipeline
            .append(BorrowedPayloadSpan {
                starts_row: NonZeroU32::new(3),
                bytes: b"[1]",
                completes_row: true,
            })
            .unwrap();
        assert_eq!(
            window.retained_payload_bytes(),
            (PAGE_TARGET + 1) as u64 + PIPELINE_ENVELOPE_HEADROOM
        );
        let tree = try_stage_tree(
            0,
            &[Stage::new("stage", &[])],
            &window.replay_budget(),
            pipeline.stage_tree_headroom(),
        )
        .unwrap();
        assert!(!pipeline.prepare_row(Some(limit)).unwrap());
        assert!(pipeline.ready());
        let (row_page, count) = pipeline.take_rows().unwrap();
        assert_eq!(count, 1);
        assert_eq!(row_page.as_ref(), b"[1]");
        let frame = row_page.clone();
        drop(row_page);
        assert!(!pipeline.prepare_row(Some(limit)).unwrap());
        drop(frame);
        assert!(!pipeline.prepare_row(Some(limit)).unwrap());
        assert!(matches!(
            try_stage_tree(
                0,
                &[Stage::new("stage", &[])],
                &window.replay_budget(),
                pipeline.stage_tree_headroom(),
            ),
            Err(StageTreeUnavailable::InsufficientCapacity)
        ));
        drop(tree);
        assert!(pipeline.prepare_row(Some(limit)).unwrap());
        assert_eq!(
            window.retained_payload_bytes(),
            (limit + 1) as u64 + PIPELINE_ENVELOPE_HEADROOM
        );
        drop(pipeline);
        assert_eq!(window.retained_payload_bytes(), 0);
    });
}
