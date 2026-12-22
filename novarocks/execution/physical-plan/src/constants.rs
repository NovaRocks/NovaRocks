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

//! Fragment-level constant consumers and checked backing projection.
#[cfg(test)]
use novarocks_constant_types::{ConstantPool, ConstantPoolId};
use novarocks_constant_types::{
    ConstantError, ConstantPools, ConstantReference, ConstantTableError,
};
use novarocks_function_types::{FunctionArgument, json_path::JsonPathSourceFact};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, FunctionValueType};
use std::fmt;

/// Preserve every actual pool address used by expressions, original call
/// requests or window bounds. Identity is sparse
/// namespace identity, even when two keys loan the same checked backing.
pub fn project_fragment_constants_observed(
    pools: &ConstantPools,
    fragment: &crate::Fragment,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ConstantPools, ConstantReferenceError> {
    let mut projected = ConstantPools::empty();
    visit_typed_constant_references_observed(fragment, work, |reference, expected, work| {
        let value = pools.resolve_observed(reference, expected, work)?;
        work.flush()?;
        if !projected.entries().contains_key(&reference.pool) {
            projected.insert(reference.pool, value.pool().clone())?;
        }
        work.step()?;
        work.flush()?;
        Ok(())
    })?;
    visit_window_constant_references_in(fragment, work, |reference, work| {
        let value = pools.resolve_source_observed(reference, work)?;
        work.flush()?;
        if !projected.entries().contains_key(&reference.pool) {
            projected.insert(reference.pool, value.pool().clone())?;
        }
        work.step()?;
        work.flush()?;
        Ok(())
    })?;
    Ok(projected)
}

/// Visit the actual typed expression and original request references. Every
/// source definition, request and ordered argument is observed, including
/// nonconstant values and Lambdas.
/// The caller owns admission, entry and completion on this same meter.
fn visit_typed_constant_references_observed(
    fragment: &crate::Fragment,
    work: &mut CompileCheckpoints<'_>,
    mut visit: impl FnMut(
        ConstantReference,
        &FunctionValueType,
        &mut CompileCheckpoints<'_>,
    ) -> Result<(), ConstantReferenceError>,
) -> Result<(), ConstantReferenceError> {
    for node in fragment.nodes().values() {
        let unit = node.expressions.as_ref();
        work.step()?;
        if let Some(unit) = unit {
            for expression in unit.definitions() {
                work.step()?;
                if let crate::ExprKind::Constant(reference) = expression.kind {
                    visit(reference, &expression.ty, work)?;
                }
            }
        }
    }
    let mut request = |request: &crate::PhysicalCallRequest,
                       work: &mut CompileCheckpoints<'_>|
     -> Result<(), ConstantReferenceError> {
        work.step()?;
        if let Some(path) = &request.json_path {
            path.visit_source_facts(|fact| {
                if let JsonPathSourceFact::Constant { value, value_type } = fact {
                    visit(*value, value_type, work)?;
                }
                work.step()?;
                Ok::<_, ConstantReferenceError>(())
            })?;
        }
        for argument in &request.arguments {
            work.step()?;
            match argument {
                FunctionArgument::Value {
                    value_type,
                    constant: Some(reference),
                } => {
                    visit(*reference, value_type, work)?;
                }
                FunctionArgument::CandidateGroup { members, .. } => {
                    for member in members {
                        work.step()?;
                        if let Some(reference) = member.constant {
                            visit(reference, &member.value_type, work)?;
                        }
                    }
                }
                FunctionArgument::Value { constant: None, .. }
                | FunctionArgument::Lambda { .. } => {}
            }
        }
        Ok(())
    };
    for original in fragment.call_requests().entries().values() {
        request(original, work)?;
    }
    for node in fragment.nodes().values() {
        let unit = node.expressions.as_ref();
        work.step()?;
        if let Some(unit) = unit {
            for original in unit.requests().values() {
                request(original, work)?;
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConstantReferenceError {
    Control(CompileControlError),
    Constant(ConstantError),
    Structure(crate::ValidationErrors),
    Table(ConstantTableError),
    UnusedPools,
    InvalidConsumer(&'static str),
}
impl From<novarocks_scalar_types::ValueTypeError> for ConstantReferenceError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Constant(ConstantError::Type(error))
    }
}
impl From<CompileControlError> for ConstantReferenceError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl From<ConstantError> for ConstantReferenceError {
    fn from(error: ConstantError) -> Self {
        match error {
            ConstantError::Control(error) => Self::Control(error),
            error => Self::Constant(error),
        }
    }
}
impl From<ConstantTableError> for ConstantReferenceError {
    fn from(error: ConstantTableError) -> Self {
        match error {
            ConstantTableError::Control(cause) => Self::Control(cause),
            ConstantTableError::Constant(cause) => Self::from(cause),
            other => Self::Table(other),
        }
    }
}
impl fmt::Display for ConstantReferenceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(formatter),
            Self::Constant(error) => error.fmt(formatter),
            Self::Structure(error) => error.fmt(formatter),
            Self::Table(error) => error.fmt(formatter),
            Self::UnusedPools => {
                formatter.write_str("constant pool table contains unused definitions")
            }
            Self::InvalidConsumer(message) => formatter.write_str(message),
        }
    }
}
impl std::error::Error for ConstantReferenceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(source) => Some(source),
            Self::Constant(source) => Some(source),
            Self::Structure(source) => Some(source),
            Self::Table(source) => Some(source),
            Self::UnusedPools | Self::InvalidConsumer(_) => None,
        }
    }
}

/// Observation policy for the original constant consumer and resource bodies.
/// Caller mode borrows the existing meter; it does not admit opaque scratch.
#[derive(Clone, Copy)]
pub(crate) enum ConstantValidationMode {
    Plain,
    #[cfg(test)]
    Caller,
}

/// Source-address/type validation and actual scalar consumer facts. A mutable
/// fragment definition is still a construction input; this check is mandatory
/// before publishing its enclosing plan or local package.
pub(crate) fn validate_fragment_constants_observed(
    fragment: &crate::Fragment,
    pools: &ConstantPools,
    require_closed: bool,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(), ConstantReferenceError> {
    use novarocks_scalar_types::CompilePhase;
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = validate_fragment_constants_in(fragment, pools, require_closed, &mut work);
    if matches!(result, Err(ConstantReferenceError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

/// The caller owns entry and completion of the original mandatory validation.
/// This reuses every source/consumer/closure law; scratch admission is separate.
pub(crate) fn validate_fragment_constants_in(
    fragment: &crate::Fragment,
    pools: &ConstantPools,
    require_closed: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConstantReferenceError> {
    // A whole plan has one table spanning peer fragments; its enclosing
    // plan gate accounts that table. Only a closed local package owns it
    // within this fragment envelope.
    if require_closed {
        let mut errors = crate::validation::ValidationContext::new();
        let mut usage = crate::resource::CutResourcePreflight::new();
        usage.add_fragment(fragment, &mut errors);
        usage.add_constants_observed(pools, work)?;
        usage.validate("package.constants.resources", &mut errors);
        if !errors.is_empty() {
            return Err(ConstantReferenceError::Structure(
                crate::ValidationErrors::from_collector(errors),
            ));
        }
    }
    let mut used = std::collections::BTreeSet::new();
    visit_typed_constant_references_observed(fragment, work, |reference, expected, work| {
        pools.resolve_observed(reference, expected, work)?;
        if require_closed {
            work.flush()?;
            used.insert(reference.pool);
            work.step()?;
            work.flush()?;
        }
        Ok(())
    })?;
    for node in fragment.nodes().values() {
        work.step()?;
        if let crate::NodeKind::Window(spec) = &node.kind {
            for call in &spec.calls {
                work.step()?;
                if let Some(frame) = &call.frame {
                    validate_window_constants(pools, frame, work)?;
                }
            }
        }
    }
    visit_window_constant_references_in(fragment, work, |reference, work| {
        let value = pools.resolve_source_observed(reference, work)?;
        if require_closed {
            work.flush()?;
            used.insert(reference.pool);
            work.step()?;
            work.flush()?;
        }
        drop(value);
        Ok(())
    })?;
    if require_closed && used.len() != pools.entries().len() {
        return Err(ConstantReferenceError::UnusedPools);
    }
    Ok(())
}

/// Read the original window-bound constant through its admitted source type.
/// Checked references retain the existing exact non-null I64/U64 rules;
/// The caller owns entry and the ordinary/success footer. Originating control
/// or resource failures return without an additional observation.
pub fn window_offset_observed(
    pools: &ConstantPools,
    reference: ConstantReference,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<u64>, ConstantReferenceError> {
    work.step()?;
    let value = pools.resolve_source_observed(reference, work)?;
    let ty = value.value_type();
    if ty.nullable() || ty.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical {
        return Err(ConstantReferenceError::InvalidConsumer(
            "window constant offset must be an exact non-null physical integer",
        ));
    }
    let offset = match ty.data_type() {
        arrow_schema::DataType::UInt64 => value.try_u64()?,
        arrow_schema::DataType::Int64 => {
            value.try_i64()?.and_then(|value| u64::try_from(value).ok())
        }
        _ => None,
    };
    if offset.is_none() || offset == Some(0) {
        return Err(ConstantReferenceError::InvalidConsumer(
            "window constant offset must be a non-negative non-null exact I64/U64; zero requires CURRENT ROW",
        ));
    }
    Ok(offset)
}
fn validate_window_constants(
    pools: &ConstantPools,
    frame: &crate::WindowFrame,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConstantReferenceError> {
    let mut offsets = [None, None];
    for (index, bound) in [&frame.start, &frame.end].into_iter().enumerate() {
        work.step()?;
        if let crate::WindowBound::Preceding(id) | crate::WindowBound::Following(id) = bound {
            offsets[index] = window_offset_observed(pools, *id, work)?;
        }
    }
    let ordered = match (&frame.start, &frame.end, offsets) {
        (
            crate::WindowBound::Preceding(_),
            crate::WindowBound::Preceding(_),
            [Some(start), Some(end)],
        ) => start >= end,
        (
            crate::WindowBound::Following(_),
            crate::WindowBound::Following(_),
            [Some(start), Some(end)],
        ) => start <= end,
        _ => true,
    };
    if !ordered {
        return Err(ConstantReferenceError::InvalidConsumer(
            "window frame start follows its end after comparing exact constant offsets",
        ));
    }
    Ok(())
}
pub(crate) fn validate_plan_constants_observed(
    plan: &crate::PhysicalPlan,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(), ConstantReferenceError> {
    use novarocks_scalar_types::CompilePhase;
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = validate_plan_constants_core(plan, ConstantValidationMode::Plain, &mut work);
    if matches!(result, Err(ConstantReferenceError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

#[cfg(test)]
pub(crate) fn validate_plan_constants_in(
    plan: &crate::PhysicalPlan,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConstantReferenceError> {
    validate_plan_constants_core(plan, ConstantValidationMode::Caller, work)
}

fn validate_plan_constants_core(
    plan: &crate::PhysicalPlan,
    mode: ConstantValidationMode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConstantReferenceError> {
    let mut errors = crate::validation::ValidationContext::new();
    crate::resource::validate_plan_resources_observed(plan, &mut errors, work)?;
    if !errors.is_empty() {
        return Err(ConstantReferenceError::Structure(
            crate::ValidationErrors::from_collector(errors),
        ));
    }
    let mut used = std::collections::BTreeSet::new();
    for fragment in plan.fragments().values() {
        work.step()?;
        match mode {
            ConstantValidationMode::Plain => {
                work.flush()?;
                validate_fragment_constants_observed(
                    fragment,
                    plan.constants(),
                    false,
                    work.control(),
                )?;
                work.flush()?;
            }
            #[cfg(test)]
            ConstantValidationMode::Caller => {
                validate_fragment_constants_in(fragment, plan.constants(), false, work)?
            }
        }
        visit_typed_constant_references_observed(fragment, work, |reference, _, work| {
            work.flush()?;
            used.insert(reference.pool);
            work.step()?;
            work.flush()?;
            Ok(())
        })?;
        visit_window_constant_references_in(fragment, work, |reference, work| {
            work.flush()?;
            used.insert(reference.pool);
            work.step()?;
            work.flush()?;
            Ok(())
        })?;
    }
    if used.len() != plan.constants().entries().len() {
        return Err(ConstantReferenceError::UnusedPools);
    }
    Ok(())
}

#[cfg(test)]
mod tests;

fn visit_window_constant_references_in(
    fragment: &crate::Fragment,
    work: &mut CompileCheckpoints<'_>,
    mut visit: impl FnMut(
        ConstantReference,
        &mut CompileCheckpoints<'_>,
    ) -> Result<(), ConstantReferenceError>,
) -> Result<(), ConstantReferenceError> {
    for node in fragment.nodes().values() {
        work.step()?;
        if let crate::NodeKind::Window(spec) = &node.kind {
            for call in &spec.calls {
                if let Some(frame) = &call.frame {
                    for bound in [&frame.start, &frame.end] {
                        work.step()?;
                        if let crate::WindowBound::Preceding(reference)
                        | crate::WindowBound::Following(reference) = bound
                        {
                            visit(*reference, work)?;
                        }
                    }
                }
                work.step()?;
            }
        }
    }
    Ok(())
}
