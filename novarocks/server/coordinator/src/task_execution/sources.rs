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

//! Exercise the Task index with actual frozen fragments and query manifests.
use novarocks_coordination::error::TaskExecutionError;
use novarocks_coordination::graph::TaskPlanSource;
use novarocks_query::preparation::artifact::{
    FragmentId, TaskManifestBinding, ValidatedSubmission,
};
use std::collections::BTreeMap;
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use std::num::NonZeroUsize;

    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_physical_plan::PipelineDopDomain;

    use novarocks_coordination::placement::{SchedulingPlan, TaskPlacement};
    use novarocks_query::preparation::frozen::FragmentArtifact;

    const ROOT: FragmentId = 1;
    const LEAF: FragmentId = 2;

    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(5, 6),
            AttemptId::new(1).expect("attempt one is nonzero"),
        )
        .expect("a nonzero query id")
    }

    fn task_key(fragment_id: FragmentId, instance_index: usize) -> UniqueId {
        // The fixture schedules one root first, followed by its leaf tasks.
        let (stage, id) = match fragment_id {
            ROOT => (1, 1),
            LEAF => (2, 2 + u32::try_from(instance_index).unwrap()),
            _ => panic!("unknown fixture fragment"),
        };
        execution_id().task_key(
            novarocks_execution_types::StageId::new(stage).unwrap(),
            novarocks_execution_types::TaskId::new(id).unwrap(),
        )
    }

    fn placement(fragment_id: FragmentId, instance_index: usize) -> TaskPlacement {
        TaskPlacement {
            fragment_id,
            instance_index,
            task_key: task_key(fragment_id, instance_index),
            worker_index: instance_index,
            endpoint: RuntimeEndpoint::new("127.0.0.1", 9000 + instance_index as i32)
                .expect("a valid endpoint"),
            scan_nodes: Vec::new(),
        }
    }

    /// One root instance and `leaves` leaf instances.
    fn schedule(leaves: usize) -> SchedulingPlan {
        let mut by_fragment = BTreeMap::new();
        by_fragment.insert(ROOT, vec![placement(ROOT, 0)]);
        by_fragment.insert(
            LEAF,
            (0..leaves).map(|index| placement(LEAF, index)).collect(),
        );
        SchedulingPlan {
            root_fragment_id: ROOT,
            by_fragment,
            root_task_key: task_key(ROOT, 0),
            root_worker_index: 0,
        }
    }

    fn artifact(fragment_id: FragmentId) -> Arc<FragmentArtifact> {
        crate::fixtures::static_fragments::frozen_package(
            fragment_id,
            0,
            [1; 16],
            PipelineDopDomain {
                min: 1,
                max: 16,
                requires_power_of_two: false,
            },
            None,
            0,
        )
    }

    fn submission_of(
        fragment: &Arc<FragmentArtifact>,
        instance_index: usize,
    ) -> ValidatedSubmission {
        let fragment_id = fragment.facts().fragment_id();
        ValidatedSubmission::new(
            instance_index,
            task_key(fragment_id, instance_index),
            execution_id(),
            Arc::clone(fragment),
            NonZeroUsize::new(2).expect("nonzero").into(),
        )
    }

    fn submission_fixture(
        leaves: usize,
    ) -> (
        Vec<ValidatedSubmission>,
        TaskManifestBinding,
        Arc<FragmentArtifact>,
    ) {
        let root = artifact(ROOT);
        let leaf = artifact(LEAF);
        let schedule = schedule(leaves);
        let mut processes = BTreeMap::new();
        for placement in schedule.by_fragment.values().flatten() {
            processes
                .entry(placement.worker_index)
                .or_insert_with(novarocks_cluster_types::testkit::worker_process_id);
        }
        let manifest = TaskManifestBinding::protocol_fixture_for_test(
            execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            &schedule,
            &[],
            &processes,
            [(ROOT, Arc::clone(&root)), (LEAF, Arc::clone(&leaf))].into(),
        )
        .expect("bind the original finite manifest");
        let mut all = vec![submission_of(&root, 0)];
        all.extend((0..leaves).map(|index| submission_of(&leaf, index)));
        (all, manifest, leaf)
    }

    #[test]
    fn each_instance_is_indexed_under_its_own_placement() {
        // Every instance of one fragment shares that fragment's frozen plan
        // and carries only its own assignment. Taking an instance moves its
        // facts out, so the index keeps no second copy of what a task owns.
        let (submissions, manifest, _) = submission_fixture(3);
        let mut plans = manifest
            .index_submissions(submissions)
            .expect("a full index");

        let first = plans.take_plan(LEAF, 0).expect("instance zero");
        let second = plans.take_plan(LEAF, 1).expect("instance one");
        assert!(
            Arc::ptr_eq(&first.fragment, &second.fragment),
            "two instances of one fragment share one frozen plan"
        );
        assert_eq!(first.width, NonZeroUsize::new(2).unwrap().into());
        assert_eq!(second.width, NonZeroUsize::new(2).unwrap().into());
        assert!(
            plans.take_plan(LEAF, 0).is_err(),
            "a taken instance is gone"
        );
        assert!(plans.take_plan(LEAF, 3).is_err(), "there is no fourth leaf");
    }

    #[test]
    fn a_submission_the_schedule_never_placed_is_refused() {
        // Catching this at indexing time is the point: a submission for an
        // unplaced instance means the encoder and the scheduler disagree, and
        // a graph built from it would address a task no backend was told to
        // expect.
        let (mut submissions, manifest, leaf) = submission_fixture(2);
        submissions.push(submission_of(&leaf, 7));
        let error = manifest
            .index_submissions(submissions)
            .expect_err("an unplaced instance is refused");
        let TaskExecutionError::Schedule(error) = error else {
            panic!("unplaced submission keeps the original schedule error category");
        };
        assert_eq!(
            error,
            format!(
                "fragment {LEAF} submission names instance {} absent from the Task manifest",
                task_key(LEAF, 7),
            ),
        );
    }

    #[test]
    fn a_placement_with_no_submission_is_refused() {
        // The opposite direction, and the more dangerous one: a missing
        // submission would silently produce a graph short one task, and the
        // query would wait forever for output nobody was asked to produce.
        let (mut submissions, manifest, _) = submission_fixture(3);
        submissions.truncate(2);
        let error = manifest
            .index_submissions(submissions)
            .expect_err("a missing submission is refused");
        let TaskExecutionError::Schedule(error) = error else {
            panic!("missing submission keeps the original schedule error category");
        };
        assert_eq!(
            error,
            "the Task manifest contains 4 tasks but 2 plans were submitted",
        );
    }
}
