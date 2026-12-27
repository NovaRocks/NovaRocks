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

//! Where one attempt's frozen facts come from.
//!
//! The graph builder and the node execution owners ask for facts by identity; this is
//! the one place that answers from what the planner and encoder already
//! produced. Nothing here plans, schedules, or encodes: it indexes sealed
//! output so a builder never has to know which artifact a fact came from.

use crate::query_execution::artifact::{FragmentId, TaskManifestBinding, ValidatedSubmission};
use novarocks_coordination::error::TaskExecutionError;
use novarocks_coordination::graph::{TaskPlanFacts, TaskPlanSource};
use std::collections::BTreeMap;
/// The sealed submissions of one attempt, indexed the way the graph asks.
///
/// The encoder emits one submission per fragment instance, each holding its
/// fragment's shared frozen plan and that instance's own assignment. Nothing
/// here parses a plan: the frozen fragment already carries the typed facts
/// the graph binds with. The graph builder asks by
/// `(fragment_id, instance_index)`, and the schedule is what maps an index to
/// the instance identity a submission names, so the two are correlated here
/// once rather than at every lookup.
#[derive(Debug)]
pub struct SubmissionTaskPlans {
    plans: BTreeMap<(FragmentId, usize), TaskPlanFacts>,
}

impl SubmissionTaskPlans {
    /// Indexes sealed plans against the exact Task manifest without consulting
    /// the scheduling plan that preceded it.
    pub(crate) fn index_manifest(
        submissions: Vec<ValidatedSubmission>,
        manifest: &TaskManifestBinding,
    ) -> Result<Self, TaskExecutionError> {
        let expected = manifest
            .tasks()
            .iter()
            .map(|task| (task.task_key(), (task.fragment_id(), task.instance_index())))
            .collect::<BTreeMap<_, _>>();
        let mut plans = BTreeMap::new();
        for submission in submissions {
            let task_key = submission.task_key();
            let fragment_id = submission.fragment_id();
            let &(scheduled_fragment, instance_index) = expected.get(&task_key).ok_or_else(|| {
                TaskExecutionError::Schedule(format!(
                    "fragment {fragment_id} submission names instance {task_key} absent from the Task manifest"
                ))
            })?;
            if scheduled_fragment != fragment_id {
                return Err(TaskExecutionError::Schedule(format!(
                    "manifest instance {task_key} belongs to fragment {scheduled_fragment} but its submission names {fragment_id}"
                )));
            }
            let execution = submission.execution_id();
            let (fragment, pipeline_dop) = submission.into_creation_parts();
            manifest
                .validate_submission_fragment(execution, &fragment)
                .map_err(|error| TaskExecutionError::Schedule(error.to_string()))?;
            if plans
                .insert(
                    (fragment_id, instance_index),
                    TaskPlanFacts {
                        fragment,
                        pipeline_dop,
                    },
                )
                .is_some()
            {
                return Err(TaskExecutionError::Schedule(format!(
                    "manifest fragment {fragment_id} instance {instance_index} was submitted twice"
                )));
            }
        }
        if plans.len() != expected.len() {
            return Err(TaskExecutionError::Schedule(format!(
                "the Task manifest contains {} tasks but {} plans were submitted",
                expected.len(),
                plans.len()
            )));
        }
        Ok(Self { plans })
    }
}

impl TaskPlanSource for SubmissionTaskPlans {
    fn take_plan(
        &mut self,
        fragment_id: FragmentId,
        instance_index: usize,
    ) -> Result<TaskPlanFacts, novarocks_coordination::creation::GraphError> {
        self.plans
            .remove(&(fragment_id, instance_index))
            .ok_or_else(|| {
                novarocks_coordination::creation::GraphError::Schedule(format!(
                    "fragment {fragment_id} instance {instance_index} has no submitted plan"
                ))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use std::num::NonZeroUsize;

    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_physical_plan::PipelineDopDomain;

    use crate::query_execution::schedule::{SchedulingPlan, TaskPlacement};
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
            NonZeroUsize::new(2).expect("nonzero"),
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
        let mut plans =
            SubmissionTaskPlans::index_manifest(submissions, &manifest).expect("a full index");

        let first = plans.take_plan(LEAF, 0).expect("instance zero");
        let second = plans.take_plan(LEAF, 1).expect("instance one");
        assert!(
            Arc::ptr_eq(&first.fragment, &second.fragment),
            "two instances of one fragment share one frozen plan"
        );
        assert_eq!(first.pipeline_dop.get(), 2);
        assert_eq!(second.pipeline_dop.get(), 2);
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
        let error = SubmissionTaskPlans::index_manifest(submissions, &manifest)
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
        let error = SubmissionTaskPlans::index_manifest(submissions, &manifest)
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
