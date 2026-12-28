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

//! Correlate the sealed manifest with the frozen plan for each Task.
use super::{FragmentId, GraphError, TaskPlanFacts, TaskPlanSource};
use crate::error::TaskExecutionError;
use novarocks_cluster_types::UniqueId;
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
    pub fn index_manifest<S>(
        tasks: &[crate::manifest::BoundManifestTask],
        submissions: impl IntoIterator<Item = (UniqueId, FragmentId, S)>,
        bind: impl Fn(S) -> Result<TaskPlanFacts, TaskExecutionError>,
    ) -> Result<Self, TaskExecutionError> {
        let expected = tasks
            .iter()
            .map(|task| (task.task_key(), (task.fragment_id(), task.instance_index())))
            .collect::<BTreeMap<_, _>>();
        let mut plans = BTreeMap::new();
        for (task_key, fragment_id, submission) in submissions {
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
            let facts = bind(submission)?;
            if plans.insert((fragment_id, instance_index), facts).is_some() {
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
    ) -> Result<TaskPlanFacts, GraphError> {
        self.plans
            .remove(&(fragment_id, instance_index))
            .ok_or_else(|| {
                GraphError::Schedule(format!(
                    "fragment {fragment_id} instance {instance_index} has no submitted plan"
                ))
            })
    }
}
