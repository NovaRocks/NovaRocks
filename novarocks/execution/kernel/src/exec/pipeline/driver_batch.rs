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

//! The runners of one Task between preparation and the executor's queue.

use super::*;

/// Each runner keeps its allocation while it moves between the batch, the
/// ready queue and the blocked table.
pub(crate) type Runners = Vec<Box<DriverRunner>>;

/// Wrap every driver as the last step of preparation. The checks run before
/// the first runner exists, so a refused preparation owns no driver group.
pub(crate) fn build(
    drivers: Vec<Driver>,
    ctx: &Arc<TaskContext>,
    time_slice: Duration,
) -> ExecutionResult<(Runners, Arc<DriverGroupCompletion>, SubmissionShare)> {
    let memory = ctx.runtime_state().query_memory();
    let mut runners = Vec::new();
    crate::exec::pipeline::executor::reserve_task_array::<Box<DriverRunner>>(
        memory,
        drivers.len(),
        runners.len(),
        runners.capacity(),
        "reserve Task driver runners",
        |additional| runners.try_reserve_exact(additional),
    )?;
    ctx.check_preparation()?;
    if let Some(binding) = memory {
        binding.check_publication()?;
    }
    let (completion, share) = DriverGroupCompletion::with_submission(
        drivers.len(),
        ctx.runtime_state().error_state(),
        ctx.event_scheduler(),
    );
    runners.extend(drivers.into_iter().map(|driver| {
        DriverRunner::new(driver, Arc::clone(&completion), Arc::clone(ctx), time_slice)
    }));
    Ok((runners, completion, share))
}

/// Advance runners the executor never accepted. Runners that left are
/// dropped. One that still waits does not delay the others.
pub(crate) fn poll_unstarted(runners: &mut Runners, cx: &mut Context<'_>) -> Poll<()> {
    runners.retain_mut(|runner| runner.exit_step(cx).is_pending());
    if runners.is_empty() {
        Poll::Ready(())
    } else {
        Poll::Pending
    }
}
