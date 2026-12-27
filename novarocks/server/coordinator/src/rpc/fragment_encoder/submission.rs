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

//! Attach the already frozen plan to each placement after activation.

use crate::query_execution::artifact::{
    SubmissionAttachment, SubmissionEncodingView, ValidatedSubmission,
};
use novarocks_query::preparation::contract::select_fragment_pipeline_dop;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Maps one attempt's placements onto the plan's frozen fragments.
///
/// Nothing here encodes a static plan: each placement shares its fragment's
/// frozen bytes and contributes only its own assignment.
pub(crate) fn encode_rpc_submission(
    view: &SubmissionEncodingView<'_>,
) -> Result<SubmissionAttachment, String> {
    let schedule = view.schedule();
    if schedule.root_fragment_id != view.root() {
        return Err(format!(
            "schedule roots at fragment {} but the plan was frozen with root {}",
            schedule.root_fragment_id,
            view.root()
        ));
    }
    let requested_dop = view.query_options().pipeline_dop.unwrap_or_default();
    let mut submissions_by_fragment = BTreeMap::new();
    for (&fragment_id, placements) in &schedule.by_fragment {
        let artifact = view
            .static_fragment(fragment_id)
            .ok_or_else(|| format!("fragment {fragment_id} is missing"))?;
        let pipeline_dop =
            select_fragment_pipeline_dop(artifact.facts().dop_domain(), requested_dop)?;
        let pipeline_dop = usize::try_from(pipeline_dop)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| {
                format!("fragment {fragment_id} selected a non-positive pipeline DOP")
            })?;
        let fragment_submissions = placements
            .iter()
            .map(|placement| {
                ValidatedSubmission::new(
                    placement.worker_index,
                    placement.task_key,
                    view.execution_id(),
                    Arc::clone(artifact),
                    pipeline_dop,
                )
            })
            .collect::<Vec<_>>();
        submissions_by_fragment.insert(fragment_id, fragment_submissions);
    }

    let mut submissions = Vec::new();
    for &fragment_id in view.topological_fragment_order().iter().rev() {
        let mut fragment_submissions = submissions_by_fragment
            .remove(&fragment_id)
            .ok_or_else(|| format!("assembled fragment {fragment_id} is missing"))?;
        submissions.append(&mut fragment_submissions);
    }
    if !submissions_by_fragment.is_empty() {
        return Err("assembled submissions contain unknown fragments".to_string());
    }
    view.seal(submissions)
        .map_err(|error| error.message().to_string())
}
