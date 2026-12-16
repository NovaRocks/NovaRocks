// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Closed request facts for the original whole-invocation wrapper.
//! Only the audited prepared owner supplies a positive source; facts grant
//! no allocation authority.
//! Body, validation and concrete host callbacks retain their own authors.

use crate::json_object_resources::AllocationGeometry;
use crate::{
    EvaluatedArgument, KernelEvaluationControl, KernelFailure, ScalarInvocationActivation,
    ScalarResourceError, Selection,
};
use arrow_array::StringArray;
use arrow_buffer::Buffer;
use arrow_data::BufferSpec;
use std::alloc::Layout;
use std::sync::atomic::{AtomicBool, Ordering};

/// Numerical paths only. Ordinary contract failure is still published by the
/// original evaluator, with its original argument order, message and latch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InvocationRequestPath {
    EarlyFailure,
    ArgumentFailure,
    ValidateOnlyEmpty,
    Activated,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct InvocationInputResources {
    pub(crate) path: InvocationRequestPath,
    pub(crate) metadata: AllocationGeometry,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InvocationPreparationFailure {
    Source(ScalarResourceError),
    Kernel(KernelFailure),
}

/// Estimate Functions-owned cumulative requests for one evaluation.
/// A qualified concrete host composes its callback requests separately, only
/// when this original path can reach that host. These facts carry no grant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WholeInvocationRequestFacts {
    geometry: AllocationGeometry,
    requires_host_callback: bool,
}
impl WholeInvocationRequestFacts {
    pub const fn bytes(self) -> usize {
        self.geometry.requested_bytes
    }
    pub const fn requests(self) -> usize {
        self.geometry.requests
    }
    pub const fn peak_bytes(self) -> usize {
        self.geometry.peak_bytes
    }
    pub const fn requires_host_callback(self) -> bool {
        self.requires_host_callback
    }
}

/// Source selected by the SAME audited prepared whole-invocation owner.
/// This pure profile does not qualify arbitrary controllers or Arrow carriers.
#[derive(Clone, Debug)]
pub struct WholeInvocationResourceProfile {
    source: WholeInvocationSource,
    prepared: std::sync::Weak<dyn crate::PreparedInvocationScalarKernel>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WholeInvocationSource {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Retained as the isolated I3 source model for historical JSON_OBJECT evidence."
        )
    )]
    JsonObject,
}
impl WholeInvocationResourceProfile {
    /// The original bounded diagnostic potentially created during preparation.
    /// The qualified Runtime controller's refusals themselves are bare enums.
    pub fn preparation_prefix(&self) -> WholeInvocationRequestFacts {
        WholeInvocationRequestFacts {
            geometry: preparation_prefix_geometry(),
            requires_host_callback: false,
        }
    }
    /// Borrow the original instance contract, arguments and explicit demand.
    /// Preparation neither calls nor latches the instance. Ordinary argument
    /// errors remain with its ONE original evaluate and original validator.
    pub fn requests_for(
        &self,
        instance: &crate::InvocationScalarEvaluationInstance,
        selection: Selection<'_>,
        arguments: &[EvaluatedArgument<'_>],
        activation: ScalarInvocationActivation,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WholeInvocationRequestFacts, InvocationPreparationFailure> {
        if !self
            .prepared
            .upgrade()
            .is_some_and(|owner| instance.matches_resource_owner(&owner))
        {
            return Err(InvocationPreparationFailure::Source(
                ScalarResourceError::Invariant(
                    "whole-invocation profile differs from its exact prepared instance",
                ),
            ));
        }
        let resources = match self.source {
            WholeInvocationSource::JsonObject => json_object_invocation_resources(
                instance.is_failed(),
                activation,
                instance.contract().value_argument_types(),
                arguments,
                selection,
                control,
            )?,
        };
        Ok(WholeInvocationRequestFacts {
            geometry: resources.geometry,
            requires_host_callback: resources.path == InvocationRequestPath::Activated,
        })
    }
}
impl From<KernelFailure> for InvocationPreparationFailure {
    fn from(cause: KernelFailure) -> Self {
        Self::Kernel(cause)
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for InvocationPreparationFailure {
    fn from(_: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Source(ScalarResourceError::Invariant(
            "whole-invocation canonical type violates its prepared grammar",
        ))
    }
}
impl From<novarocks_scalar_types::owned_resources::hashmap::HashMapResourceError>
    for InvocationPreparationFailure
{
    fn from(cause: novarocks_scalar_types::owned_resources::hashmap::HashMapResourceError) -> Self {
        use novarocks_scalar_types::owned_resources::hashmap::HashMapResourceError;
        Self::Source(match cause {
            HashMapResourceError::SourceModel(detail) => ScalarResourceError::SourceModel(detail),
            HashMapResourceError::Arithmetic(_) => ScalarResourceError::Arithmetic,
        })
    }
}
impl From<novarocks_scalar_types::ControlResourceError> for InvocationPreparationFailure {
    fn from(cause: novarocks_scalar_types::ControlResourceError) -> Self {
        Self::Kernel(KernelFailure::from_domain(cause))
    }
}

fn source_sum(
    left: AllocationGeometry,
    right: AllocationGeometry,
) -> Result<AllocationGeometry, InvocationPreparationFailure> {
    left.plus(right)
        .map_err(|_| InvocationPreparationFailure::Source(ScalarResourceError::Arithmetic))
}

/// Estimate one metadata table per reached field occurrence, even for a
/// shared FieldRef. The canonical entries and collision groups are admission
/// inputs. This walk allocates no table and grants no retained storage.
pub(crate) fn argument_metadata_geometry(
    ty: &arrow_schema::DataType,
    control: &dyn KernelEvaluationControl,
) -> Result<AllocationGeometry, InvocationPreparationFailure> {
    use novarocks_scalar_types::{
        ValueTypeVisit,
        owned_resources::{hashmap, vec},
        validate_value_type_structure_observed,
    };
    let mut work = crate::kernel_input::EvaluationCheckpoints::new(control);
    let mut geometry = AllocationGeometry::default();
    validate_value_type_structure_observed(ty, |event| {
        work.step()?;
        if let ValueTypeVisit::Field(field) = event {
            let entries = field.metadata().len();
            hashmap::estimate_fresh_insertions_observed::<
                u64,
                Vec<(&str, &str)>,
                InvocationPreparationFailure,
            >(entries, &mut |layout| {
                work.step()?;
                geometry = source_sum(geometry, AllocationGeometry::exact(layout.size()))?;
                Ok(())
            })?;
            let collisions =
                vec::original_partitioned_fresh_push_request_bound::<(&str, &str)>(entries)?;
            geometry = source_sum(
                geometry,
                AllocationGeometry {
                    requests: collisions.allocation_requests_upper_bound,
                    requested_bytes: collisions.request_bytes_upper_bound,
                    peak_bytes: collisions.request_bytes_upper_bound,
                },
            )?;
        }
        Ok::<_, InvocationPreparationFailure>(())
    })?;
    work.finish()?;
    Ok(geometry)
}

enum ReachabilityFailure {
    Ordinary,
    Control(KernelFailure),
}
impl From<crate::EvaluationContractError> for ReachabilityFailure {
    fn from(_: crate::EvaluationContractError) -> Self {
        Self::Ordinary
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for ReachabilityFailure {
    fn from(_: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Ordinary
    }
}

fn argument_body_reachable(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    expected: &novarocks_scalar_types::FunctionValueType,
    control: &dyn KernelEvaluationControl,
) -> Result<bool, KernelFailure> {
    use crate::kernel_input::{EvaluationCheckpoints, logical_is_null};
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        argument.validate_shape_observed::<ReachabilityFailure>(selection, || {
            work.step().map_err(ReachabilityFailure::Control)
        })?;
        if let Some(value) = argument.constant_value() {
            work.step().map_err(ReachabilityFailure::Control)?;
            if !value.value_type().fits_value_type_observed(expected, || {
                work.step().map_err(ReachabilityFailure::Control)
            })? {
                return Ok(false);
            }
        }
        novarocks_scalar_types::arrow_data_types_exact_borrowed_observed::<ReachabilityFailure>(
            argument.array().data_type(),
            expected.data_type(),
            || work.step().map_err(ReachabilityFailure::Control),
        )
    })();
    match result {
        Err(ReachabilityFailure::Control(cause)) => return Err(cause),
        Err(ReachabilityFailure::Ordinary) | Ok(false) => {
            work.finish()?;
            return Ok(false);
        }
        Ok(true) => {}
    }
    work.step()?;
    if !expected.nullable() {
        for (ordinal, row) in selection.iter().enumerate() {
            match logical_is_null(
                argument.array().as_ref(),
                argument.value_row(ordinal, row),
                1,
                &mut work,
            ) {
                Ok(false) => {}
                Ok(true) | Err(_) => {
                    // finish consumes the original observation latch: a real
                    // callback refusal remains distinct from ordinary NULL
                    // or carrier addressing failure, regardless of category.
                    work.finish()?;
                    return Ok(false);
                }
            }
        }
    }
    work.finish()?;
    Ok(true)
}

/// Request preparation does not invoke, fail, or otherwise mutate an instance.
/// Failed/activation/arity paths read no argument array or row extent. A false
/// original argument fact stops later actual reads; only a fully reachable
/// Activated path may subsequently borrow JSON body geometry.
pub(crate) fn invocation_input_resources<'types>(
    failed: bool,
    activation: ScalarInvocationActivation,
    expected: impl IntoIterator<
        Item = &'types novarocks_scalar_types::FunctionValueType,
        IntoIter: ExactSizeIterator,
    >,
    arguments: &[EvaluatedArgument<'_>],
    selection: Selection<'_>,
    control: &dyn KernelEvaluationControl,
) -> Result<InvocationInputResources, InvocationPreparationFailure> {
    let expected = expected.into_iter();
    let mut resources = InvocationInputResources {
        path: InvocationRequestPath::EarlyFailure,
        metadata: AllocationGeometry::default(),
    };
    if failed
        || (activation == ScalarInvocationActivation::ValidateOnly && !selection.is_empty())
        || expected.len() != arguments.len()
    {
        return Ok(resources);
    }
    control.checkpoint(0)?;
    for (argument, ty) in arguments.iter().zip(expected) {
        resources.metadata = source_sum(
            resources.metadata,
            argument_metadata_geometry(ty.data_type(), control)?,
        )?;
        if !argument_body_reachable(*argument, selection, ty, control)? {
            resources.path = InvocationRequestPath::ArgumentFailure;
            return Ok(resources);
        }
    }
    resources.path = match activation {
        ScalarInvocationActivation::ValidateOnly => InvocationRequestPath::ValidateOnlyEmpty,
        ScalarInvocationActivation::Activated => InvocationRequestPath::Activated,
    };
    Ok(resources)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct JsonObjectInvocationResources {
    pub(crate) path: InvocationRequestPath,
    pub(crate) geometry: AllocationGeometry,
}

struct BorrowedArguments<'a>(&'a [EvaluatedArgument<'a>]);
impl crate::json_object_resources::JsonObjectArguments for BorrowedArguments<'_> {
    fn len(&self) -> usize {
        self.0.len()
    }
    fn array(&self, index: usize) -> &arrow_array::ArrayRef {
        self.0[index].array()
    }
    fn value_row(&self, index: usize, ordinal: usize, row: usize) -> usize {
        self.0[index].value_row(ordinal, row)
    }
}

/// Forward the original controller without creating an authority, meter or
/// diagnostic. The flag distinguishes an original refusal from the numerical
/// author's checked arithmetic/source failure, including diagnostic causes.
struct GeometryControl<'a> {
    original: &'a dyn KernelEvaluationControl,
    refused: AtomicBool,
}
impl KernelEvaluationControl for GeometryControl<'_> {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        let result = self.original.checkpoint(units);
        if result.is_err() {
            self.refused.store(true, Ordering::Relaxed);
        }
        result
    }
    fn wait(&self, duration: std::time::Duration) -> Result<(), KernelFailure> {
        let result = self.original.wait(duration);
        if result.is_err() {
            self.refused.store(true, Ordering::Relaxed);
        }
        result
    }
}

/// One bounded original diagnostic can be constructed by NULL addressing in
/// preparation. The actual qualified Runtime controller returns bare enum
/// refusals; arbitrary diagnostic-producing controls are not qualified here.
pub(crate) fn preparation_prefix_geometry() -> AllocationGeometry {
    AllocationGeometry::exact(crate::MAX_ROW_ERROR_MESSAGE_BYTES)
}

/// All Functions-owned requests of ONE original evaluate, except the concrete
/// host's own callback requests. Runtime composes that same host's numerical
/// author separately. This private component grants nothing and does not
/// install a source profile. Body/Data already contains the two bounded
/// diagnostic slots and output group; neither is charged a second time here.
pub(crate) fn json_object_invocation_resources<'types>(
    failed: bool,
    activation: ScalarInvocationActivation,
    expected: impl IntoIterator<
        Item = &'types novarocks_scalar_types::FunctionValueType,
        IntoIter: ExactSizeIterator,
    >,
    arguments: &[EvaluatedArgument<'_>],
    selection: Selection<'_>,
    control: &dyn KernelEvaluationControl,
) -> Result<JsonObjectInvocationResources, InvocationPreparationFailure> {
    let input =
        invocation_input_resources(failed, activation, expected, arguments, selection, control)?;
    let diagnostic = AllocationGeometry::exact(crate::MAX_ROW_ERROR_MESSAGE_BYTES);
    let geometry = match input.path {
        InvocationRequestPath::EarlyFailure if failed => AllocationGeometry::default(),
        InvocationRequestPath::EarlyFailure => diagnostic,
        InvocationRequestPath::ArgumentFailure => source_sum(input.metadata, diagnostic)?,
        InvocationRequestPath::ValidateOnlyEmpty => {
            let empty =
                validate_only_utf8_geometry().map_err(InvocationPreparationFailure::Source)?;
            source_sum(source_sum(input.metadata, empty)?, diagnostic)?
        }
        InvocationRequestPath::Activated => {
            let observed = GeometryControl {
                original: control,
                refused: AtomicBool::new(false),
            };
            let mut body = crate::json_object_resources::JsonObjectBatchResources::default();
            let arguments = BorrowedArguments(arguments);
            let geometry = (|| {
                for (ordinal, row) in selection.iter().enumerate() {
                    observed.checkpoint(1)?;
                    body.add_row(&arguments, ordinal, row, &observed)?;
                }
                body.body_and_data_geometry(selection.len())?
                    .plus(direct_data_slot_geometry(selection)?)
            })()
            .map_err(|cause| {
                if observed.refused.load(Ordering::Relaxed) {
                    InvocationPreparationFailure::Kernel(cause)
                } else {
                    InvocationPreparationFailure::Source(match cause {
                        KernelFailure::ResourceExhausted => ScalarResourceError::Arithmetic,
                        _ => ScalarResourceError::Invariant(
                            "whole-invocation JSONObject source geometry is invalid",
                        ),
                    })
                }
            })?;
            source_sum(input.metadata, geometry)?
        }
    };
    Ok(JsonObjectInvocationResources {
        path: input.path,
        geometry,
    })
}

pub(crate) fn direct_data_slot_geometry(
    selection: Selection<'_>,
) -> Result<AllocationGeometry, KernelFailure> {
    let (header, rows) =
        crate::builtin::scalar_invocation_data::direct_slot_request_layouts(selection)?;
    AllocationGeometry::exact(header.size()).plus(AllocationGeometry::exact(
        rows.map_or(0, |layout| layout.size()),
    ))
}

/// The original new_empty_array(Utf8), after successful argument validation.
/// This is the already-built instance's ValidateOnly constructor, not the
/// activated empty JSON builder or the earlier Frame bypass's funding.
pub(crate) fn validate_only_utf8_geometry() -> Result<AllocationGeometry, ScalarResourceError> {
    let bytes_arcs = crate::arrow_result_custody::buffer_metadata_estimate()?
        .checked_mul(3)
        .ok_or(ScalarResourceError::Arithmetic)?;
    let bytes = [
        Layout::new::<i32>().size(),
        2 * size_of::<Buffer>(),
        bytes_arcs,
        size_of::<StringArray>(),
        // One force_validate superset request. Zero-sized value/validity
        // payloads do not request blocks, but their original Bytes Arcs do.
        2 * size_of::<BufferSpec>(),
    ]
    .into_iter()
    .try_fold(0usize, |sum, bytes| {
        sum.checked_add(bytes)
            .ok_or(ScalarResourceError::Arithmetic)
    })?;
    Ok(AllocationGeometry {
        requests: 7,
        requested_bytes: bytes,
        // Sum of all original requests also bounds any simultaneous prefix;
        // this does not claim that transient tables remain in the result.
        peak_bytes: bytes,
    })
}

#[cfg(test)]
mod tests;
