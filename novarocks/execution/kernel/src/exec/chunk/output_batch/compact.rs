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

//! Detach a small selected View from a known large, mostly unused body.

use super::{Chunk, QueryMemoryBinding, add, optionally_funded, wrap_output};
#[cfg(novarocks_dev_controls)]
use super::{OutputBatchObservation, OutputBatchPath};
use crate::{
    exec::{
        chunk::{
            ARROW_BUFFER_OWNER_METADATA_BOUND, ArrayNormalizationStep, selected_window::funded_vec,
        },
        pipeline::operator::InputConstructionFactory,
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use arrow::{
    array::{ArrayRef, BinaryViewArray, StringViewArray},
    buffer::Buffer,
};
use novarocks_functions::KernelEvaluationControl;
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_value_arrays::{ValueFailure, compact::CompactPlan};
use std::alloc::Layout;

pub(super) fn try_compact_view_window(
    window: &Chunk,
    policy: ScanOutputPolicy,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
    memory: Option<&QueryMemoryBinding>,
    #[cfg(novarocks_dev_controls)] observe: Option<&mut OutputBatchObservation>,
) -> ExecutionResult<Option<Chunk>> {
    let [source] = window.columns() else {
        return Ok(None);
    };
    // A validity buffer may pin the same original allocation as the body.
    // Only detach when the replacement can release its original body.
    if source.nulls().is_some() {
        return Ok(None);
    }
    let (buffers, wrapper) = if let Some(values) = source.as_any().downcast_ref::<StringViewArray>()
    {
        (values.data_buffers(), Layout::new::<StringViewArray>())
    } else if let Some(values) = source.as_any().downcast_ref::<BinaryViewArray>() {
        (values.data_buffers(), Layout::new::<BinaryViewArray>())
    } else {
        return Ok(None);
    };
    let visible_body = visible_bytes(buffers);
    let target = u128::from(policy.soft_target_new_column_bytes);
    if target == 0 || visible_body <= target {
        return Ok(None);
    }
    let scratch = factory.begin_input_construction(window)?;
    let retained = factory.begin_input_construction(window)?;
    let mut work = |units| -> ExecutionResult<()> {
        control.checkpoint(0)?;
        Ok(scratch.observe(0, &[], ArrayNormalizationStep::ValueWork { units })?)
    };
    let plan = CompactPlan::plan_observed(
        source,
        None,
        &mut |layout| Ok::<_, ExecutionFailure>(scratch.request(layout)?),
        &mut work,
    )
    .map_err(value_failure)?;
    if plan.facts().copied_bytes >= target {
        return Ok(None);
    }
    let allocations = plan.output_layouts();
    let mut peak = novarocks_scalar_types::owned_resources::layout::arc_layout(wrapper)
        .map_err(super::ConstructionFailure::from)?
        .size();
    for layout in allocations {
        peak = add(peak, layout.size())?;
        peak = add(peak, ARROW_BUFFER_OWNER_METADATA_BOUND)?;
    }

    let construct = || -> ExecutionResult<ArrayRef> {
        let output = plan
            .execute_observed(&mut |layout| Ok(retained.request(layout)?), &mut work)
            .map_err(value_failure)?;
        control.checkpoint(0)?;
        Ok(output.array)
    };
    let Some((mut array, backing)) = optionally_funded(memory, peak, construct)? else {
        return Ok(None);
    };
    if let Some(backing) = backing {
        array = factory.retain_decoded_source(array, backing, retained.as_ref())?;
    }
    let mut columns = funded_vec(retained.as_ref(), 1)?;
    columns.push(array);
    let output = wrap_output(window, columns, window.len(), retained.as_ref(), control)?;
    #[cfg(novarocks_dev_controls)]
    if let Some(observe) = observe {
        *observe = OutputBatchObservation {
            path: OutputBatchPath::Compacted,
            logical_bytes: observe.logical_bytes,
            copied_value_bytes: Some(plan.facts().copied_bytes),
            materialized_backing_upper_bytes: None,
        };
    }
    Ok(Some(output))
}

fn visible_bytes(buffers: &[Buffer]) -> u128 {
    buffers.iter().map(|buffer| buffer.len() as u128).sum()
}

fn value_failure(error: ValueFailure<ExecutionFailure>) -> ExecutionFailure {
    match error {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => ExecutionFailure::from_domain(cause),
    }
}
