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

//! Iterative actual-use continuations. Owned row domains never borrow a moving
//! frame. Kernel calls temporarily borrow one stable domain, then erase that
//! borrow into owned values before resuming the parent continuation.
use super::boolean_region::BooleanRows;
use super::node_recipes::{NodeRecipes, UnitNodeRecipes};
use super::*;
use crate::primitives::PreparedNodeComparison;
use arrow::array::{Array, BooleanArray};
use novarocks_functions::{
    AggregateStateAllocator, ComparisonAllocator, CompositeComparisonResult,
    PreparedCompositeComparisonRecipe, PreparedNullIfEquality, opaque_memory::OpaqueReservation,
};
use novarocks_type_contract::EvaluationDemand;
use std::{cell::RefCell, rc::Rc};

mod candidate_group;
mod json_path;
mod lexical_binding;
mod ordered_null;
mod regexp;

pub(super) fn supports_result(ty: &DataType) -> bool {
    novarocks_functions::control_values::supports_indexed_result(ty)
}

fn comparison_allocator(
    recipe: &PreparedCompositeComparisonRecipe,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<Option<ComparisonAllocator>, KernelFailure> {
    if !recipe.requires_allocator() {
        return Ok(None);
    }
    work.flush()?;
    if let Some(host) = work.scalar_host.as_deref() {
        host.validate_frame_allocator(allocator)?;
    }
    allocator
        .cloned()
        .map(ComparisonAllocator::try_new)
        .transpose()
}

enum OwnedValue {
    Constant(novarocks_functions::ConstantValue),
    ConstantView(constant_projection::CanonicalConstant),
    Column(ArrayRef),
    Source(ArrayRef, Arc<input_source::ActualInvocationDomain>),
    Selected(ArrayRef, Box<[RowDataError]>),
    Mapped(super::mapped::MappedValues),
    Continued(Box<Self>, input_source::ArrayContinuation),
}
impl OwnedValue {
    fn uncontinued(&self) -> &Self {
        match self {
            Self::Continued(value, _) => value.uncontinued(),
            _ => self,
        }
    }
    fn row_errors(&self) -> &[RowDataError] {
        match self.uncontinued() {
            Self::Selected(_, errors) => errors,
            Self::Mapped(value) => value.errors(),
            _ => &[],
        }
    }
    fn continuation(&self) -> Option<input_source::ArrayContinuation> {
        match self {
            Self::Continued(_, owner) => Some(owner.clone()),
            _ => None,
        }
    }
    fn with_continuation(self, owner: Option<input_source::ArrayContinuation>) -> Self {
        match owner {
            Some(owner) => Self::Continued(Box::new(self), owner),
            None => self,
        }
    }
    fn into_value<'a>(
        self,
        selection: Selection<'a>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Value<'a>, KernelFailure> {
        let value = self.into_value_mapped(selection, work)?;
        if matches!(value.uncontinued(), Value::Mapped(_)) {
            let ty = value.data_type()?.clone();
            let materialized = value.materialize(selection, &ty, work)?;
            let continuation = materialized.continuation.clone();
            let value = Value::Selected(materialized.value);
            if let Some(owner) = continuation {
                return Ok(Value::Continued(Box::new(value), owner));
            }
            return Ok(value);
        }
        Ok(value)
    }
    fn into_value_mapped<'a>(
        self,
        selection: Selection<'a>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Value<'a>, KernelFailure> {
        Ok(match self {
            Self::Continued(value, owner) => value
                .into_value_mapped(selection, work)?
                .retaining_continuation(owner, work)?,
            Self::Constant(value) => Value::Constant(value),
            Self::ConstantView(value) => Value::ConstantView(value),
            Self::Column(value) => Value::Column(value),
            Self::Source(array, domain) => {
                let actual = domain.selection(work.control)?;
                if actual.is_all() {
                    Value::Column(array)
                } else if actual.same_rows_observed(selection, || work.step())? {
                    let ty = array.data_type().clone();
                    Value::Selected(SelectedValues::try_new_observed(
                        selection,
                        &ty,
                        array,
                        Box::default(),
                        || work.step(),
                    )?)
                } else {
                    let mut indices = Vec::with_capacity(selection.len());
                    for row in selection.iter() {
                        let ordinal = domain.physical_ordinal(row).ok_or_else(|| {
                            invalid("demanded Slot row is outside its authored source domain")
                        })?;
                        indices.push(Some(
                            u64::try_from(ordinal).map_err(|_| KernelFailure::ResourceExhausted)?,
                        ));
                        work.step()?;
                    }
                    let array = gather(&array, &indices, work)?;
                    let ty = array.data_type().clone();
                    Value::Selected(SelectedValues::try_new_observed(
                        selection,
                        &ty,
                        array,
                        Box::default(),
                        || work.step(),
                    )?)
                }
            }
            Self::Selected(array, errors) => {
                let ty = array.data_type().clone();
                Value::Selected(SelectedValues::try_new_observed(
                    selection,
                    &ty,
                    array,
                    errors,
                    || work.step(),
                )?)
            }
            Self::Mapped(value) => Value::Mapped(value),
        })
    }
    fn retaining_children(
        self,
        mut sources: Vec<input_source::ArrayContinuation>,
        allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        if sources.is_empty() {
            return Ok(self);
        }
        let (value, previous) = match self {
            Self::Continued(value, owner) => (*value, Some(owner)),
            value => (value, None),
        };
        if let Some(previous) = previous {
            sources.push(previous);
        }
        let owner = input_source::ArrayContinuation::combine(sources, allocator, control)?;
        Ok(match (value, owner) {
            (Self::Selected(array, errors), Some(owner)) => {
                let array = owner.retain(array, control)?;
                Self::Selected(array, errors).with_continuation(Some(owner))
            }
            (value, owner) => value.with_continuation(owner),
        })
    }
    fn retaining_custody(
        self,
        custody: Option<&input_source::CapturedInputSource>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let Some(custody) = custody else {
            return Ok(self);
        };
        let (value, _previous) = match self {
            Self::Continued(value, owner) => (*value, Some(owner)),
            value => (value, None),
        };
        Ok(match value {
            Self::Selected(array, errors) => {
                let array = custody.retain(array, control)?;
                let owner = custody
                    .continuation(&array, control)?
                    .retaining_previous(_previous, control)?;
                Self::Selected(array, errors).with_continuation(Some(owner))
            }
            value => value.with_continuation(_previous),
        })
    }
    fn retaining_result_type(
        self,
        ty: &novarocks_functions::FunctionValueType,
        allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let (value, previous) = match self {
            Self::Continued(value, owner) => (*value, Some(owner)),
            value => (value, None),
        };
        Ok(match value {
            Self::Constant(value) => {
                let owner = input_source::ArrayContinuation::from_constant(&value, allocator);
                Self::Constant(value).with_continuation(owner.or(previous))
            }
            Self::ConstantView(value) => {
                // The projection's new creator is independent of original CV
                // purity. Its existing pin already contains that exact CV.
                let owner = previous.or_else(|| {
                    input_source::ArrayContinuation::from_constant(&value.original, allocator)
                });
                Self::ConstantView(value).with_continuation(owner)
            }
            Self::Selected(array, errors) => {
                let (array, creator) =
                    input_source::retain_result_type_with_creator(array, ty, allocator, control)?;
                let owner = match creator {
                    Some(creator) => Some(creator.retaining_previous(previous, control)?),
                    None => previous,
                };
                Self::Selected(array, errors).with_continuation(owner)
            }
            Self::Source(array, domain) => {
                let (array, owner) =
                    Self::retain_arrow_creator(array, ty, allocator, previous, control)?;
                Self::Source(array, domain).with_continuation(owner)
            }
            Self::Column(array) => {
                let (array, owner) =
                    Self::retain_arrow_creator(array, ty, allocator, previous, control)?;
                Self::Column(array).with_continuation(owner)
            }
            value => value.with_continuation(previous),
        })
    }
    fn retain_arrow_creator(
        array: ArrayRef,
        ty: &novarocks_functions::FunctionValueType,
        allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        previous: Option<input_source::ArrayContinuation>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(ArrayRef, Option<input_source::ArrayContinuation>), KernelFailure> {
        let layout = ty.typed_binding().layout();
        if layout.storage_lifetime().is_pure() && layout.arrow_backing_storage_lifetime().is_pure()
        {
            return Ok((array, previous));
        }
        let array = input_source::retain_result_type(array, ty, allocator, control)?;
        let owner = input_source::ArrayContinuation::capture(
            &array,
            allocator.ok_or_else(|| {
                invalid("compiled result Arrow creator requires its actual allocation host")
            })?,
            control,
        )?;
        Ok((array, Some(owner)))
    }
    fn catch_try_row_errors(
        self,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        Ok(match self {
            Self::Selected(array, errors) if !errors.is_empty() => {
                let mut retained = errors.into_vec();
                let mut survivors = 0;
                for ordinal in 0..retained.len() {
                    work.step()?;
                    if !try_catches(&retained[ordinal]) {
                        retained.swap(survivors, ordinal);
                        survivors += 1;
                    }
                }
                retained.truncate(survivors);
                Self::Selected(array, retained.into_boxed_slice())
            }
            Self::Continued(value, owner) => value
                .catch_try_row_errors(work)?
                .with_continuation(Some(owner)),
            Self::Mapped(mut value) => {
                value.catch_try_errors(try_catches, work)?;
                Self::Mapped(value)
            }
            value => value,
        })
    }
    fn from_materialized(output: MaterializedValue<'_>) -> Self {
        let MaterializedValue {
            value,
            continuation,
        } = output;
        Self::from_selected(value).with_continuation(continuation)
    }
    fn from_selected(output: SelectedValues<'_>) -> Self {
        let (_, array, errors) = output.into_parts();
        Self::Selected(array, errors)
    }
}
fn try_catches(error: &RowDataError) -> bool {
    use novarocks_failure_contract::{FailureProjection, kernel_reason::*};

    matches!(
        error.failure_fact().reason(),
        DIVISION_BY_ZERO
            | INVALID_CAST_ARGUMENT
            | INVALID_FUNCTION_ARGUMENT
            | NUMERIC_OUT_OF_RANGE
            | INVALID_JSON_LITERAL
            | JSON_INPUT_CONVERSION_ERROR
            | JSON_OUTPUT_CONVERSION_ERROR
            | JSON_VALUE_RESULT_ERROR
            | PATH_EVALUATION_ERROR
    )
}

struct Child {
    // Compact parent positions, distinct from original batch rows.
    ordinals: Vec<usize>,
    value: OwnedValue,
    ordinal_storage: Option<OpaqueReservation>,
}
struct BodyFrameMemory {
    host: Arc<dyn AggregateStateAllocator>,
    _input_rows: Option<OpaqueReservation>,
    parent_ordinals: Option<OpaqueReservation>,
    _control: Option<OpaqueReservation>,
}

impl BodyFrameMemory {
    fn new(
        host: &Arc<dyn AggregateStateAllocator>,
        input_rows: Option<OpaqueReservation>,
        parent_ordinals: Option<OpaqueReservation>,
    ) -> Self {
        Self {
            host: Arc::clone(host),
            _input_rows: input_rows,
            parent_ordinals,
            _control: None,
        }
    }
}

pub(super) struct Frame<K = ExpressionUseId> {
    occurrence: K,
    activation: novarocks_functions::ScalarInvocationActivation,
    rows: Vec<usize>,
    output_rows: Vec<usize>,
    domain: Arc<input_source::ActualInvocationDomain>,
    parent_ordinals: Vec<usize>,
    next: usize,
    children: Vec<Child>,
    routes: Vec<Option<bool>>,
    remaining: Vec<usize>,
    matched: Vec<usize>,
    operand: Option<ArrayRef>,
    choices: Vec<Option<(usize, usize)>>,
    errors: BTreeMap<usize, RowDataError>,
    boolean: Option<BooleanRows>,
    temporal: Option<TemporalValues>,
    candidate_group: Option<candidate_group::GroupRows>,
    _body_memory: Option<BodyFrameMemory>,
}
impl<K> Frame<K> {
    fn new(
        occurrence: K,
        shape: ControlShape,
        result_type: &DataType,
        mut rows: Vec<usize>,
        domain: Arc<input_source::ActualInvocationDomain>,
        needs_original_domain: bool,
        activation: novarocks_functions::ScalarInvocationActivation,
        parent_ordinals: Vec<usize>,
        mut body_memory: Option<BodyFrameMemory>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        // IF's original author evaluates its condition on its actual parent
        // Chunk, then filters mixed branches. Output projection is independent.
        let expands_if = shape == ControlShape::If
            && needs_original_domain
            && activation == novarocks_functions::ScalarInvocationActivation::Activated;
        let tracks_remaining = matches!(
            shape,
            ControlShape::Coalesce
                | ControlShape::NullIf
                | ControlShape::OrderedNull
                | ControlShape::Let
                | ControlShape::CandidateGroup
                | ControlShape::Conjunction
                | ControlShape::Disjunction
                | ControlShape::Case { .. }
        );
        let tracks_choices = matches!(
            shape,
            ControlShape::If
                | ControlShape::Coalesce
                | ControlShape::NullIf
                | ControlShape::Case { .. }
        );
        if let Some(memory) = &mut body_memory {
            let actual = if expands_if {
                domain.rows().len()
            } else {
                rows.len()
            };
            let choice_rows = if tracks_choices { actual } else { 0 };
            let remaining_rows = if tracks_remaining { actual } else { 0 };
            let route_rows = if shape == ControlShape::If { actual } else { 0 };
            let boolean_rows =
                if matches!(shape, ControlShape::Conjunction | ControlShape::Disjunction) {
                    actual
                } else {
                    0
                };
            let matched_rows = if matches!(shape, ControlShape::NullIf | ControlShape::Case { .. })
            {
                actual
            } else {
                0
            };
            let widened_rows = if expands_if { actual } else { 0 };
            let requests = [
                super::mapped::bytes::<usize>(rows.len())?,
                super::mapped::bytes::<usize>(widened_rows)?,
                super::mapped::bytes::<usize>(remaining_rows)?,
                super::mapped::bytes::<usize>(matched_rows)?,
                super::mapped::bytes::<Option<(usize, usize)>>(choice_rows)?,
                super::mapped::bytes::<Option<bool>>(route_rows)?,
                super::mapped::bytes::<Option<bool>>(boolean_rows)?,
                super::mapped::bytes::<bool>(boolean_rows)?,
            ];
            let bytes = requests.into_iter().try_fold(0usize, |sum, amount| {
                sum.checked_add(amount)
                    .ok_or(KernelFailure::ResourceExhausted)
            })?;
            memory._control = super::mapped::reserve(Some(&memory.host), bytes)?;
        }
        let mut output_rows = super::mapped::buffer(rows.len())?;
        output_rows.extend_from_slice(&rows);
        if expands_if {
            let mut expanded = super::mapped::buffer(domain.rows().len())?;
            expanded.extend_from_slice(domain.rows());
            rows = expanded;
        }
        // A demand-zero invocation does not construct or interleave a result
        // before its original arity Data. Retain the actual domain storage,
        // but do not invent an output-copy admission for nonexistent values.
        if shape != ControlShape::NoArguments && supports_result(result_type) {
            novarocks_functions::selected_copy::guarded_result_extent(result_type, rows.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            work.step()?;
        }
        let mut remaining = Vec::new();
        let mut choices = Vec::new();
        if tracks_remaining {
            remaining
                .try_reserve_exact(rows.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
        }
        if tracks_choices {
            choices
                .try_reserve_exact(rows.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
        }
        if tracks_remaining || tracks_choices {
            for ordinal in 0..rows.len() {
                if tracks_remaining {
                    remaining.push(ordinal);
                }
                if tracks_choices {
                    choices.push(None);
                }
                work.step()?;
            }
        }
        let temporal = if matches!(shape, ControlShape::TemporalSource(_)) {
            Some(TemporalValues::new(rows.len(), work)?)
        } else {
            None
        };
        Ok(Self {
            occurrence,
            activation,
            rows,
            output_rows,
            domain,
            parent_ordinals,
            next: 0,
            children: Vec::new(),
            routes: Vec::new(),
            remaining,
            matched: Vec::new(),
            operand: None,
            choices,
            errors: BTreeMap::new(),
            boolean: None,
            temporal,
            candidate_group: None,
            _body_memory: body_memory,
        })
    }
    fn next_ordinals(
        &mut self,
        shape: ControlShape,
        arity: usize,
        batch_rows: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Option<Vec<usize>>, KernelFailure> {
        if matches!(shape, ControlShape::JsonPath(_)) {
            return Ok(None);
        }
        if matches!(shape, ControlShape::Conjunction | ControlShape::Disjunction)
            && self.boolean.is_none()
        {
            self.boolean = Some(BooleanRows::new(self.rows.len(), work)?);
        }
        if self.rows.is_empty()
            && self.activation == novarocks_functions::ScalarInvocationActivation::Activated
            && shape == ControlShape::If
            && self.next == 1
        {
            self.next = 2;
        }
        if self.next >= arity
            || (matches!(
                shape,
                ControlShape::Coalesce
                    | ControlShape::NullIf
                    | ControlShape::OrderedNull
                    | ControlShape::Let
                    | ControlShape::CandidateGroup
                    | ControlShape::Conjunction
                    | ControlShape::Disjunction
            ) && self.remaining.is_empty())
        {
            return Ok(None);
        }
        let mut ordinals = if self._body_memory.is_some() {
            super::mapped::buffer(self.rows.len())?
        } else {
            Vec::new()
        };
        match shape {
            ControlShape::OrderedRegexp if self.next > 0 => {
                if self.next > regexp::PATTERN_ORDINAL {
                    return Ok(None);
                }
                return regexp::pattern_ordinals(self, work);
            }
            ControlShape::TemporalSource(source_shape) => {
                if source_shape == novarocks_type_contract::TemporalSourceShape::SecondsCastOther
                    && self.next == 2
                {
                    let state = self
                        .temporal
                        .as_ref()
                        .ok_or_else(|| internal("missing temporal source continuation"))?;
                    let invocation_domain =
                        Selection::try_sparse_observed(batch_rows, &self.rows, || work.step())?;
                    if !state.needs_fallback(&self.errors, invocation_domain, work)? {
                        return Ok(None);
                    }
                }
                // Later source phases demand all successful invocation rows.
                // A NULL predicate guards the invocation, never just its NULL rows.
                for ordinal in 0..self.rows.len() {
                    if !self.errors.contains_key(&ordinal) {
                        ordinals.push(ordinal);
                    }
                    work.step()?;
                }
                if ordinals.is_empty() {
                    return Ok(None);
                }
            }
            ControlShape::Case { simple, arms, .. } => {
                let offset = usize::from(simple);
                let then = self.next >= offset
                    && self.next < offset + arms as usize * 2
                    && !(self.next - offset).is_multiple_of(2);
                let domain = if then { &self.matched } else { &self.remaining };
                if domain.is_empty() && self.remaining.is_empty() {
                    return Ok(None);
                }
                for &ordinal in domain {
                    ordinals.push(ordinal);
                    work.step()?;
                }
            }
            ControlShape::If if self.next != 0 => {
                let desired = self.next == 1;
                for (ordinal, &route) in self.routes.iter().enumerate() {
                    if route == Some(desired) {
                        ordinals.push(ordinal);
                    }
                    work.step()?;
                }
            }
            ControlShape::Coalesce
            | ControlShape::NullIf
            | ControlShape::OrderedNull
            | ControlShape::Let
            | ControlShape::CandidateGroup
            | ControlShape::Conjunction
            | ControlShape::Disjunction => {
                for &ordinal in &self.remaining {
                    ordinals.push(ordinal);
                    work.step()?;
                }
            }
            _ => {
                for ordinal in 0..self.rows.len() {
                    ordinals.push(ordinal);
                    work.step()?;
                }
            }
        }
        Ok(Some(ordinals))
    }
    fn attach_temporal(
        &mut self,
        child: Child,
        source_shape: novarocks_type_contract::TemporalSourceShape,
        batch_rows: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        let mut rows = Vec::with_capacity(child.ordinals.len());
        for &ordinal in &child.ordinals {
            rows.push(self.rows[ordinal]);
            work.step()?;
        }
        let selection = Selection::try_sparse_observed(batch_rows, &rows, || work.step())?;
        let value = child.value.into_value(selection, work)?;
        let ty = value.data_type()?.clone();
        let output = value.materialize(selection, &ty, work)?;
        let mut good = Vec::with_capacity(child.ordinals.len());
        let mut ordinals = Vec::with_capacity(child.ordinals.len());
        let mut errors = output.errors().iter().peekable();
        for (local, &parent) in child.ordinals.iter().enumerate() {
            work.step()?;
            if errors
                .peek()
                .is_some_and(|error| error.selected_ordinal() == local)
            {
                let error = errors
                    .next()
                    .ok_or_else(|| internal("missing temporal child error"))?;
                self.errors
                    .entry(parent)
                    .or_insert_with(|| error.with_selected_ordinal(parent));
            } else {
                good.push(Some(local as u64));
                ordinals.push(parent);
            }
        }
        if !ordinals.is_empty() {
            let array = if good.len() == output.values().len() {
                Arc::clone(output.values())
            } else {
                gather_continued(output.values(), &good, output.continuation.as_ref(), work)?
            };
            let mut good_rows = Vec::with_capacity(ordinals.len());
            for &ordinal in &ordinals {
                good_rows.push(self.rows[ordinal]);
                work.step()?;
            }
            let good_domain =
                Selection::try_sparse_observed(batch_rows, &good_rows, || work.step())?;
            let data_error = self
                .temporal
                .as_mut()
                .ok_or_else(|| internal("missing temporal continuation"))?
                .consume(
                    source_shape,
                    self.next - 1,
                    good_domain,
                    &ordinals,
                    array,
                    work,
                )?;
            if let Some(source) = data_error {
                for &parent in &ordinals {
                    work.step()?;
                    self.errors
                        .entry(parent)
                        .or_insert_with(|| source.row_error(parent));
                }
            }
        }
        work.flush()?;
        drop(output);
        work.flush()?;
        Ok(())
    }
    fn attach_null_if(
        &mut self,
        child: Child,
        prepared: &novarocks_functions::PreparedNullIf,
        batch_rows: usize,
        work: &mut Work<'_, '_, impl Sized>,
        allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    ) -> Result<(), KernelFailure> {
        let mut child_rows = Vec::with_capacity(child.ordinals.len());
        for &ordinal in &child.ordinals {
            child_rows.push(self.rows[ordinal]);
            work.step()?;
        }
        let selected = Selection::try_sparse_observed(batch_rows, &child_rows, || work.step())?;
        let child_value = child.value.into_value(selected, work)?;
        let ty = child_value.data_type()?.clone();
        let materialized = child_value.materialize(selected, &ty, work)?;
        if self.children.is_empty() {
            let mut present = Vec::with_capacity(child.ordinals.len());
            self.matched.clear();
            self.remaining.clear();
            let mut errors = materialized.errors().iter().peekable();
            for (local, &parent) in child.ordinals.iter().enumerate() {
                if errors
                    .peek()
                    .is_some_and(|error| error.selected_ordinal() == local)
                {
                    let error = errors.next().expect("checked NULLIF left journal");
                    self.errors
                        .insert(parent, error.with_selected_ordinal(parent));
                } else if ty != DataType::Null && !materialized.values().is_null(local) {
                    present.push(local);
                    self.matched.push(parent);
                    self.choices[parent] = Some((0, local));
                }
                work.step()?;
            }
            if !present.is_empty() {
                let left_rows =
                    Selection::try_sparse_observed(materialized.values().len(), &present, || {
                        work.step()
                    })?;
                work.flush()?;
                let converted = prepared.left_cast().evaluate_selected(
                    EvaluatedArgument::Column(materialized.values()),
                    left_rows,
                    &[],
                    work.control,
                )?;
                let mut errors = converted.errors().iter().peekable();
                for (local, &parent) in self.matched.iter().enumerate() {
                    if errors
                        .peek()
                        .is_some_and(|error| error.selected_ordinal() == local)
                    {
                        let error = errors.next().expect("checked NULLIF conversion journal");
                        self.errors
                            .insert(parent, error.with_selected_ordinal(parent));
                        self.choices[parent] = None;
                    } else {
                        self.remaining.push(parent);
                    }
                    work.step()?;
                }
                self.operand = Some(Arc::clone(converted.values()));
            }
            self.children.push(Child {
                ordinals: child.ordinals,
                ordinal_storage: child.ordinal_storage,
                value: OwnedValue::from_materialized(materialized),
            });
            return Ok(());
        }
        let operand = self
            .operand
            .as_ref()
            .ok_or_else(|| invalid("NULLIF comparison has no retained left values"))?;
        let comparison_allocator = match prepared.equality() {
            PreparedNullIfEquality::Ordinary(_) => None,
            PreparedNullIfEquality::Composite(recipe) => {
                comparison_allocator(recipe, allocator, work)?
            }
        };
        let mut key_scope = match (prepared.equality(), comparison_allocator.as_ref()) {
            (PreparedNullIfEquality::Composite(recipe), Some(host)) => {
                Some(recipe.key_scope(host, work.control))
            }
            _ => None,
        };
        let mut compared = self.matched.iter().enumerate().peekable();
        let mut errors = materialized.errors().iter().peekable();
        for (local, &parent) in child.ordinals.iter().enumerate() {
            while compared
                .peek()
                .is_some_and(|(_, candidate)| **candidate < parent)
            {
                compared.next();
                work.step()?;
            }
            let (left, _) = compared
                .next()
                .filter(|(_, row)| **row == parent)
                .ok_or_else(|| invalid("NULLIF comparison has a foreign retained row"))?;
            if errors
                .peek()
                .is_some_and(|error| error.selected_ordinal() == local)
            {
                let error = errors.next().expect("checked NULLIF right journal");
                self.errors
                    .insert(parent, error.with_selected_ordinal(parent));
                self.choices[parent] = None;
            } else {
                work.flush()?;
                let left_argument = EvaluatedArgument::Column(operand);
                let right_argument = EvaluatedArgument::SelectedColumn(&materialized);
                let batch_row = self.rows[parent];
                let result = match prepared.equality() {
                    PreparedNullIfEquality::Ordinary(recipe) => {
                        CompositeComparisonResult::Value(recipe.compare_rows(
                            left_argument,
                            left,
                            left,
                            right_argument,
                            local,
                            batch_row,
                            work.control,
                        )?)
                    }
                    PreparedNullIfEquality::Composite(recipe) => recipe.compare_rows(
                        left_argument,
                        left,
                        left,
                        right_argument,
                        local,
                        batch_row,
                        key_scope.as_mut(),
                        work.control,
                    )?,
                };
                if let Some(error) = result.row_error(parent) {
                    self.errors.insert(parent, error);
                    self.choices[parent] = None;
                } else if result == CompositeComparisonResult::Value(Some(true)) {
                    self.choices[parent] = None;
                }
            }
            work.step()?;
        }
        Ok(())
    }

    fn attach(
        &mut self,
        child: Child,
        recipes: &dyn NodeRecipes,
        shape: ControlShape,
        demand: EvaluationDemand,
        batch_rows: usize,
        work: &mut Work<'_, '_, impl Sized>,
        allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    ) -> Result<(), KernelFailure> {
        if shape == ControlShape::Let {
            return self.attach_lexical_binding(child, work);
        }
        if shape == ControlShape::CandidateGroup {
            let Some(PreparedPureKernel::Membership(prepared)) = recipes.prepared_call() else {
                return Err(invalid("candidate group has no selected membership owner"));
            };
            return self.attach_candidate_group(child, prepared, allocator, work);
        }
        if shape == ControlShape::OrderedNull {
            let Some(PreparedPureKernel::Scalar(prepared)) = recipes.prepared_call() else {
                return Err(invalid("ordered scalar occurrence has no prepared kernel"));
            };
            let rejects_null = prepared
                .contract()
                .effects()
                .null_behavior
                .rejects_null_at(self.children.len());
            return self.attach_ordered_null(child, rejects_null, batch_rows, work);
        }
        if shape == ControlShape::NullIf {
            let Some(PreparedPureKernel::NullIf(prepared)) = recipes.prepared_call() else {
                return Err(invalid(
                    "NULLIF occurrence has no exact prepared comparison",
                ));
            };
            return self.attach_null_if(child, prepared, batch_rows, work, allocator);
        }
        if let ControlShape::TemporalSource(source_shape) = shape {
            return self.attach_temporal(child, source_shape, batch_rows, work);
        }
        if !matches!(
            shape,
            ControlShape::If
                | ControlShape::Coalesce
                | ControlShape::Conjunction
                | ControlShape::Disjunction
                | ControlShape::Case { .. }
        ) {
            self.children.push(child);
            return Ok(());
        }
        let child_index = self.children.len();
        let _guard_scratch = if let Some(memory) = &self._body_memory {
            let values = if matches!(shape, ControlShape::If) {
                1
            } else {
                2
            };
            let rows = child
                .ordinals
                .len()
                .checked_mul(values)
                .ok_or(KernelFailure::ResourceExhausted)?;
            super::mapped::reserve(Some(&memory.host), super::mapped::bytes::<usize>(rows)?)?
        } else {
            None
        };
        let mut rows = Vec::with_capacity(child.ordinals.len());
        for &ordinal in &child.ordinals {
            rows.push(self.rows[ordinal]);
            work.step()?;
        }
        let selection = Selection::try_sparse_observed(batch_rows, &rows, || work.step())?;
        if let OwnedValue::Mapped(value) = child.value.uncontinued() {
            if matches!(shape, ControlShape::Conjunction | ControlShape::Disjunction) {
                self.remaining = self
                    .boolean
                    .as_mut()
                    .ok_or_else(|| internal("missing mapped Boolean continuation"))?
                    .consume_mapped(
                        value,
                        &child.ordinals,
                        shape,
                        demand,
                        &mut self.errors,
                        work,
                    )?;
                return Ok(());
            }
            if shape == ControlShape::If && child_index == 0 {
                let mut errors = value.errors().iter().peekable();
                self.routes
                    .try_reserve_exact(self.rows.len())
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                for ordinal in 0..rows.len() {
                    let route = if let Some(error) =
                        errors.next_if(|error| error.selected_ordinal() == ordinal)
                    {
                        self.errors.insert(ordinal, error.clone());
                        None
                    } else {
                        Some(value.boolean(ordinal)?.unwrap_or(false))
                    };
                    self.routes.push(route);
                    work.step()?;
                }
                self.children.push(child);
                return Ok(());
            }
            let case_result = matches!(shape, ControlShape::Case { simple, arms, .. }
                if self.next > usize::from(simple) &&
                    (!(self.next - 1 - usize::from(simple)).is_multiple_of(2) ||
                     self.next - 1 == usize::from(simple) + arms as usize * 2));
            if matches!(shape, ControlShape::Coalesce)
                || shape == ControlShape::If && child_index > 0
                || case_result
            {
                let mut errors = value.errors().iter().peekable();
                let mut remaining = Vec::with_capacity(child.ordinals.len());
                for (local, &parent) in child.ordinals.iter().enumerate() {
                    if errors
                        .peek()
                        .is_some_and(|error| error.selected_ordinal() == local)
                    {
                        let error = errors.next().expect("checked mapped child error");
                        self.errors
                            .insert(parent, error.with_selected_ordinal(parent));
                    } else if shape == ControlShape::Coalesce && value.is_null(local, work)? {
                        remaining.push(parent);
                    } else {
                        self.choices[parent] = Some((child_index, local));
                    }
                    work.step()?;
                }
                if shape == ControlShape::Coalesce {
                    self.remaining = remaining;
                } else if let ControlShape::Case { simple, arms, .. } = shape {
                    self.matched.clear();
                    if self.next - 1 == usize::from(simple) + arms as usize * 2 {
                        self.remaining.clear();
                    }
                }
                self.children.push(child);
                return Ok(());
            }
        }
        let value = child.value.into_value(selection, work)?;
        let ty = value.data_type()?.clone();
        let output = value.materialize(selection, &ty, work)?;
        if let ControlShape::Case { simple, arms, .. } = shape {
            let ordinal = self
                .next
                .checked_sub(1)
                .ok_or_else(|| internal("CASE child completed before its continuation"))?;
            let offset = usize::from(simple);
            if simple && ordinal == 0 {
                let mut errors = output.errors().iter().peekable();
                let mut remaining = Vec::with_capacity(child.ordinals.len());
                for (local, &parent) in child.ordinals.iter().enumerate() {
                    if errors
                        .peek()
                        .is_some_and(|error| error.selected_ordinal() == local)
                    {
                        let error = errors
                            .next()
                            .ok_or_else(|| internal("missing CASE operand error"))?;
                        self.errors
                            .insert(parent, error.with_selected_ordinal(parent));
                    } else {
                        remaining.push(parent);
                    }
                    work.step()?;
                }
                self.remaining = remaining;
                self.operand = Some(Arc::clone(output.values()));
                // The compact operand is retained once. Its errors are now
                // terminal parent evidence, excluded from all later labels.
                work.flush()?;
                drop(output);
                work.flush()?;
                return Ok(());
            }
            if ordinal >= offset
                && ordinal < offset + arms as usize * 2
                && (ordinal - offset).is_multiple_of(2)
            {
                let booleans = if simple {
                    None
                } else {
                    Some(
                        output
                            .values()
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .ok_or_else(|| {
                                invalid(
                                    "searched CASE WHEN differs from its frozen Boolean carrier",
                                )
                            })?,
                    )
                };
                let parent_selection =
                    Selection::try_sparse_observed(batch_rows, &self.rows, || work.step())?;
                let operand = if simple {
                    let array = self
                        .operand
                        .as_ref()
                        .ok_or_else(|| internal("missing once-evaluated simple CASE operand"))?;
                    Some(SelectedValues::try_new_observed(
                        parent_selection,
                        array.data_type(),
                        Arc::clone(array),
                        Box::default(),
                        || work.step(),
                    )?)
                } else {
                    None
                };
                let recipe = if simple {
                    Some(
                        recipes
                            .case_comparison(((ordinal - offset) / 2) as u32)
                            .ok_or_else(|| invalid("missing exact CASE WHEN comparison recipe"))?,
                    )
                } else {
                    None
                };
                let comparison_allocator = match recipe {
                    Some(PreparedNodeComparison::Composite(recipe)) => {
                        comparison_allocator(recipe, allocator, work)?
                    }
                    _ => None,
                };
                let mut key_scope = match (recipe, comparison_allocator.as_ref()) {
                    (Some(PreparedNodeComparison::Composite(recipe)), Some(host)) => {
                        Some(recipe.key_scope(host, work.control))
                    }
                    _ => None,
                };
                let mut errors = output.errors().iter().peekable();
                let mut remaining = Vec::with_capacity(child.ordinals.len());
                self.matched.clear();
                for (local, &parent) in child.ordinals.iter().enumerate() {
                    if errors
                        .peek()
                        .is_some_and(|error| error.selected_ordinal() == local)
                    {
                        let error = errors
                            .next()
                            .ok_or_else(|| internal("missing CASE WHEN error"))?;
                        self.errors
                            .insert(parent, error.with_selected_ordinal(parent));
                    } else {
                        let matches = if let (Some(recipe), Some(operand)) =
                            (recipe, operand.as_ref())
                        {
                            work.flush()?;
                            let left = EvaluatedArgument::SelectedColumn(operand);
                            let right = EvaluatedArgument::SelectedColumn(&output);
                            let batch_row = self.rows[parent];
                            let result = match recipe {
                                PreparedNodeComparison::Ordinary(recipe) => {
                                    CompositeComparisonResult::Value(recipe.compare_rows(
                                        left,
                                        parent,
                                        batch_row,
                                        right,
                                        local,
                                        batch_row,
                                        work.control,
                                    )?)
                                }
                                PreparedNodeComparison::Composite(recipe) => recipe.compare_rows(
                                    left,
                                    parent,
                                    batch_row,
                                    right,
                                    local,
                                    batch_row,
                                    key_scope.as_mut(),
                                    work.control,
                                )?,
                            };
                            if let Some(error) = result.row_error(parent) {
                                self.errors.insert(parent, error);
                                work.step()?;
                                continue;
                            }
                            result == CompositeComparisonResult::Value(Some(true))
                        } else {
                            let booleans = booleans
                                .ok_or_else(|| internal("missing searched CASE Boolean carrier"))?;
                            !booleans.is_null(local) && booleans.value(local)
                        };
                        if matches {
                            self.matched.push(parent);
                        } else {
                            remaining.push(parent);
                        }
                    }
                    work.step()?;
                }
                self.remaining = remaining;
                work.flush()?;
                drop(output);
                work.flush()?;
                return Ok(());
            }
            let mut errors = output.errors().iter().peekable();
            for (local, &parent) in child.ordinals.iter().enumerate() {
                if errors
                    .peek()
                    .is_some_and(|error| error.selected_ordinal() == local)
                {
                    let error = errors
                        .next()
                        .ok_or_else(|| internal("missing CASE result error"))?;
                    self.errors
                        .insert(parent, error.with_selected_ordinal(parent));
                } else {
                    self.choices[parent] = Some((child_index, local));
                }
                work.step()?;
            }
            self.matched.clear();
            if ordinal == offset + arms as usize * 2 {
                self.remaining.clear();
            }
            self.children.push(Child {
                ordinals: child.ordinals,
                ordinal_storage: child.ordinal_storage,
                value: OwnedValue::from_materialized(output),
            });
            return Ok(());
        }
        if matches!(shape, ControlShape::Conjunction | ControlShape::Disjunction) {
            self.remaining = self
                .boolean
                .as_mut()
                .ok_or_else(|| internal("missing Boolean continuation"))?
                .consume(
                    &output,
                    &child.ordinals,
                    shape,
                    demand,
                    &mut self.errors,
                    work,
                )?;
            // A wide Boolean region retains only row state, not every operand's
            // selected array. Drop the consumed backing at an opaque boundary.
            work.flush()?;
            drop(output);
            work.flush()?;
            return Ok(());
        }
        let mut child_errors = output.errors().iter().peekable();
        let mut remaining = Vec::with_capacity(child.ordinals.len());
        if shape == ControlShape::If && child_index == 0 {
            let booleans = output
                .values()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| invalid("actual IF condition is not its frozen Boolean carrier"))?;
            self.routes
                .try_reserve_exact(self.rows.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            for (ordinal, _) in rows.iter().enumerate() {
                let route = if child_errors
                    .peek()
                    .is_some_and(|error| error.selected_ordinal() == ordinal)
                {
                    let error = child_errors
                        .next()
                        .ok_or_else(|| internal("missing IF condition error"))?;
                    self.errors
                        .insert(ordinal, error.with_selected_ordinal(ordinal));
                    None
                } else {
                    Some(!booleans.is_null(ordinal) && booleans.value(ordinal))
                };
                self.routes.push(route);
                work.step()?;
            }
        } else {
            work.flush()?;
            visit_selected_nulls(
                EvaluatedArgument::SelectedColumn(&output),
                selection,
                work.control,
                |ordinal, _, is_null| {
                    let parent = child.ordinals[ordinal];
                    if child_errors
                        .peek()
                        .is_some_and(|error| error.selected_ordinal() == ordinal)
                    {
                        let error = child_errors
                            .next()
                            .ok_or_else(|| internal("missing guarded child error"))?;
                        self.errors
                            .insert(parent, error.with_selected_ordinal(parent));
                    } else if shape == ControlShape::Coalesce && is_null {
                        remaining.push(parent);
                    } else {
                        self.choices[parent] = Some((child_index, ordinal));
                    }
                    Ok(())
                },
            )?;
        }
        if shape == ControlShape::Coalesce {
            self.remaining = remaining;
        }
        self.children.push(Child {
            ordinals: child.ordinals,
            ordinal_storage: child.ordinal_storage,
            value: OwnedValue::from_materialized(output),
        });
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum CompletionKind {
    Boolean,
    Cast,
    Case,
    Let,
    Unary(super::unary::UnaryIntrinsic),
    Call,
}
impl CompletionKind {
    fn from_static(kind: &StaticExprKind) -> Option<Self> {
        Some(match kind {
            StaticExprKind::NaryAnd { .. } | StaticExprKind::NaryOr { .. } => Self::Boolean,
            StaticExprKind::PreparedCast { .. } => Self::Cast,
            StaticExprKind::Case { .. } => Self::Case,
            StaticExprKind::Let { .. } => Self::Let,
            StaticExprKind::IsNull(_) => Self::Unary(super::unary::UnaryIntrinsic::IsNull),
            StaticExprKind::IsNotNull(_) => Self::Unary(super::unary::UnaryIntrinsic::IsNotNull),
            StaticExprKind::BoundCall { .. } => Self::Call,
            _ => return None,
        })
    }
}
#[expect(
    clippy::too_many_arguments,
    reason = "The node's recipes, row demand and evaluation owner remain explicit"
)]
fn complete_node<'a, R, K: Ord + Clone>(
    kind: &CompletionKind,
    frame: &mut Frame<K>,
    recipes: &dyn NodeRecipes,
    shape: ControlShape,
    demand: EvaluationDemand,
    result_type: &novarocks_functions::FunctionValueType,
    local_selection: Selection<'a>,
    original_domain: bool,
    lambda: Option<LambdaContext<'_>>,
    instances: &mut BTreeMap<K, scalar_invocation::CallInstance>,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, R>,
) -> Result<OwnedValue, ExprEvaluationFailure<R>> {
    Ok(match kind {
        CompletionKind::Boolean => {
            let state = frame
                .boolean
                .take()
                .ok_or_else(|| internal("missing Boolean continuation"))?;
            let (array, errors) =
                state.finish(shape, demand, std::mem::take(&mut frame.errors), work)?;
            OwnedValue::from_selected(SelectedValues::try_new_observed(
                local_selection,
                result_type.data_type(),
                array,
                errors,
                || work.step(),
            )?)
        }
        CompletionKind::Cast => {
            if frame.children.len() != 1 {
                return Err(invalid("cast requires its exact operand").into());
            }
            let child = std::mem::take(&mut frame.children)
                .into_iter()
                .next()
                .ok_or_else(|| internal("missing cast operand"))?
                .value
                .into_value(local_selection, work)?;
            let recipe = recipes
                .cast_recipe()
                .ok_or_else(|| invalid("missing exact cast recipe"))?;
            if recipe.is_identity() {
                // The value passes unchanged, with its row errors;
                // only the frozen nullability widens.
                OwnedValue::from_materialized(child.materialize(
                    local_selection,
                    recipe.result_type().data_type(),
                    work,
                )?)
            } else {
                OwnedValue::from_selected(evaluate_cast(
                    recipe,
                    &child,
                    local_selection,
                    allocator,
                    work,
                )?)
            }
        }
        CompletionKind::Let => {
            frame.complete_lexical_binding(local_selection, result_type.data_type(), work)?
        }
        CompletionKind::Case => assemble(
            &frame.children,
            &frame.choices,
            &mut frame.errors,
            result_type.data_type(),
            local_selection,
            work,
        )?,
        CompletionKind::Unary(kind) => {
            if frame.children.len() != 1 {
                return Err(invalid("unary occurrence requires its exact operand").into());
            }
            let child = frame
                .children
                .pop()
                .ok_or_else(|| internal("missing actual unary operand"))?;
            let value = child.value.into_value(local_selection, work)?;
            OwnedValue::from_selected(super::unary::evaluate(
                *kind,
                &value,
                local_selection,
                work,
            )?)
        }
        CompletionKind::Call => {
            let prepared_call = recipes
                .prepared_call()
                .ok_or_else(|| invalid("missing prepared node call"))?;
            let parent_row = |row| {
                lambda
                    .and_then(|lambda| lambda.frame().request.row_map().parent_row(row))
                    .ok_or_else(|| invalid("leaf row has no actual lambda parent"))
            };
            let parent = lambda.map(|_| &parent_row as scalar_groups::ParentRow<'_>);
            match prepared_call {
                PreparedPureKernel::Scalar(prepared) if shape == ControlShape::OrderedNull => frame
                    .complete_ordered_null(
                        prepared,
                        local_selection,
                        parent,
                        instances,
                        allocator,
                        work,
                    )?,
                PreparedPureKernel::Scalar(_) | PreparedPureKernel::ScalarInvocation(_) => {
                    let prepared = match prepared_call {
                        PreparedPureKernel::Scalar(p) => scalar_invocation::PreparedCall::Kernel(p),
                        PreparedPureKernel::ScalarInvocation(p) => {
                            scalar_invocation::PreparedCall::Invocation(p)
                        }
                        _ => {
                            return Err(ExprEvaluationFailure::Kernel(invalid(
                                "ordinary call changed its prepared lifecycle",
                            )));
                        }
                    };
                    if original_domain {
                        let result = evaluate_original_invocation::<R, K>(
                            frame.occurrence.clone(),
                            prepared,
                            &frame.children,
                            &frame.domain,
                            local_selection,
                            frame.activation,
                            instances,
                            allocator,
                            work,
                        )?;
                        OwnedValue::from_selected(result)
                    } else {
                        let mut children = Vec::with_capacity(frame.children.len());
                        for child in std::mem::take(&mut frame.children) {
                            children.push(child.value.into_value_mapped(local_selection, work)?);
                            work.step()?;
                        }
                        OwnedValue::from_selected(evaluate_scalar::<R, K>(
                            frame.occurrence.clone(),
                            prepared,
                            &children,
                            local_selection,
                            frame.activation,
                            parent,
                            instances,
                            allocator,
                            work,
                        )?)
                    }
                }
                PreparedPureKernel::NullIf(_) => assemble(
                    &frame.children,
                    &frame.choices,
                    &mut frame.errors,
                    result_type.data_type(),
                    local_selection,
                    work,
                )?,
                PreparedPureKernel::ControlIntrinsic(_)
                    if matches!(shape, ControlShape::TemporalSource(_)) =>
                {
                    let state = frame
                        .temporal
                        .take()
                        .ok_or_else(|| internal("missing temporal continuation at completion"))?;
                    state.finish(shape, &mut frame.errors, local_selection, work)?
                }
                PreparedPureKernel::ControlIntrinsic(_) if shape == ControlShape::Try => {
                    let [child] = std::mem::take(&mut frame.children)
                        .try_into()
                        .map_err(|_| invalid("TRY requires its original body"))?;
                    child.value.catch_try_row_errors(work)?
                }
                PreparedPureKernel::ControlIntrinsic(_) => {
                    if shape == ControlShape::If {
                        finish_if(
                            &frame.children,
                            &frame.choices,
                            &mut frame.errors,
                            &frame.routes,
                            local_selection.is_empty(),
                            result_type.data_type(),
                            local_selection,
                            work,
                        )?
                    } else {
                        assemble(
                            &frame.children,
                            &frame.choices,
                            &mut frame.errors,
                            result_type.data_type(),
                            local_selection,
                            work,
                        )?
                    }
                }
                _ => {
                    return Err(invalid("compiled occurrence has a different lifecycle").into());
                }
            }
        }
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the checked root, exact input port, selected domain, use-owned state and caller control explicit"
)]
pub(super) fn evaluate_tree<'a, R>(
    program: &CompiledExprSet,
    root: RootOrdinal,
    input: FrameInput<'_>,
    input_scope: RootScope,
    actual_domain: Selection<'a>,
    selection: Selection<'a>,
    activation: novarocks_functions::ScalarInvocationActivation,
    instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
    json_constants: &mut novarocks_functions::native_inlist::JsonConstantKeyCache,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, R>,
) -> Result<Value<'a>, ExprEvaluationFailure<R>> {
    let flow = program.control_flow();
    let definitions = program.definitions();
    let root_use = program
        .root(root)
        .ok_or_else(|| invalid("missing actual compiled expression root"))?
        .use_id;
    // Admit the controller's per-row storage representation before its first
    // allocation. This is an extent gate, not a host memory grant.
    let element_width = std::mem::size_of::<RowDataError>()
        .max(std::mem::size_of::<Option<(usize, usize)>>())
        .max(std::mem::size_of::<usize>());
    if selection
        .len()
        .checked_mul(element_width)
        .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        return Err(KernelFailure::ResourceExhausted.into());
    }
    work.step()?;
    let continuation_allocator = match work.scalar_host.as_deref() {
        Some(host) => host.continuation_allocator(allocator)?,
        None => allocator.cloned(),
    };
    let continuation_allocator = continuation_allocator.as_ref();
    work.flush()?;
    let root_rows = super::mapped::reserve(
        continuation_allocator,
        super::mapped::bytes::<usize>(selection.len())?,
    )?;
    let mut rows = super::mapped::buffer(selection.len())?;
    for row in selection.iter() {
        rows.push(row);
        work.step()?;
    }
    let domain = Arc::new(input_source::ActualInvocationDomain::root(
        input,
        actual_domain,
        work.control,
    )?);
    if selection.batch_rows() != actual_domain.batch_rows() {
        return Err(invalid("outer root demand has a different logical batch extent").into());
    }
    for row in selection.iter() {
        if domain.physical_ordinal(row).is_none() {
            return Err(invalid(
                "outer root demand is outside the explicitly authored actual domain",
            )
            .into());
        }
        work.step()?;
    }
    let root_invocation = &flow.uses()[&root_use];
    let root_type = definitions
        .node(root_invocation.definition)
        .ok_or_else(|| invalid("missing actual root definition"))?
        .data_type();
    // Reverse propagation is solely from the actual immutable prepared owner
    // policy over this checked use graph. Ordinary ScalarV1/selected owners do
    // not acquire a whole-domain child policy by sharing a numeric ABI.
    let mut needs_original = BTreeSet::new();
    let mut finished = BTreeSet::new();
    let mut pending = vec![(root_use, false)];
    while let Some((use_id, expanded)) = pending.pop() {
        if finished.contains(&use_id) {
            continue;
        }
        let invocation = &flow.uses()[&use_id];
        if expanded {
            let occurrence = use_id;
            let own = matches!(program.calls().get(&occurrence).map(|call|call.prepared()),
                Some(PreparedPureKernel::ScalarInvocation(prepared)) if scalar_invocation::PreparedCall::Invocation(prepared).input_domain_policy() == novarocks_functions::InvocationInputDomainPolicy::OriginalActualDomain);
            let mut required = own;
            for child in &invocation.arguments {
                required |= needs_original.contains(child);
                work.step()?;
            }
            if required {
                needs_original.insert(use_id);
            }
            finished.insert(use_id);
        } else {
            pending.push((use_id, true));
            for child in invocation.arguments.iter().rev() {
                pending.push((*child, false));
                work.step()?;
            }
        }
        work.step()?;
    }
    let first = Frame::new(
        root_use,
        root_invocation.control,
        root_type,
        rows,
        Arc::clone(&domain),
        needs_original.contains(&root_use),
        activation,
        Vec::new(),
        continuation_allocator.map(|host| BodyFrameMemory::new(host, root_rows, None)),
        work,
    )?;
    let mut driver = TreeDriver {
        program,
        root,
        input,
        input_scope,
        allocator,
        continuation_allocator,
        needs_original,
        source_captured: false,
        source_custody: None,
        json_constants,
        root_domain: domain,
        root_reuse: Rc::new(RefCell::new(super::mapped::ScopedMap::new())),
    };
    let value = driver.drive(first, instances, work)?;
    let value = value.into_value(selection, work)?;
    if let Some(custody) = &driver.source_custody {
        let ty = value.data_type()?.clone();
        let value = value.materialize(selection, &ty, work)?;
        let continuation = value.continuation.clone();
        let (_, array, errors) = value.into_parts();
        let array = custody.retain(array, work.control)?;
        return SelectedValues::try_new_observed(selection, &ty, array, errors, || work.step())
            .map(Value::Selected)
            .and_then(|value| match continuation {
                Some(owner) => value.retaining_continuation(owner, work),
                None => Ok(value),
            })
            .map_err(ExprEvaluationFailure::Kernel);
    }
    Ok(value)
}

struct TreeDriver<'s, 'input> {
    program: &'s CompiledExprSet,
    root: RootOrdinal,
    input: FrameInput<'input>,
    input_scope: RootScope,
    allocator: Option<&'s Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    continuation_allocator: Option<&'s Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    needs_original: BTreeSet<ExpressionUseId>,
    source_captured: bool,
    source_custody: Option<input_source::CapturedInputSource>,
    json_constants: &'s mut novarocks_functions::native_inlist::JsonConstantKeyCache,
    root_domain: Arc<input_source::ActualInvocationDomain>,
    root_reuse: ReuseCache,
}

struct FrameStack<T> {
    entries: Vec<T>,
    reservation: Option<OpaqueReservation>,
}

impl<T> FrameStack<T> {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            reservation: None,
        }
    }

    fn push(
        &mut self,
        entry: T,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if self.entries.len() == self.entries.capacity() {
            let capacity = self
                .entries
                .len()
                .checked_mul(2)
                .ok_or(KernelFailure::ResourceExhausted)?
                .max(1);
            work.flush()?;
            #[cfg(test)]
            super::lambda_observation::record(|| super::lambda_observation::Event::FrameCapacity);
            let reservation =
                super::mapped::reserve(allocator, super::mapped::bytes::<T>(capacity)?)?;
            let mut grown = super::mapped::buffer(capacity)?;
            for existing in self.entries.drain(..) {
                grown.push(existing);
                work.step()?;
            }
            self.entries = grown;
            self.reservation = reservation;
        }
        self.entries.push(entry);
        Ok(())
    }
}

impl<T> Drop for FrameStack<T> {
    fn drop(&mut self) {
        while let Some(entry) = self.entries.pop() {
            drop(entry);
        }
    }
}

struct DriveLayer {
    frames: FrameStack<Frame>,
    lambda: Option<usize>,
    reused_use: Option<ExpressionUseId>,
    lexical_floor: usize,
}

struct FrameCompletion {
    frame: Frame,
    rows: Vec<usize>,
    output_rows: Vec<usize>,
    child_sources: Vec<input_source::ArrayContinuation>,
}

struct ReuseCompletion {
    use_id: ExpressionUseId,
    batch_rows: usize,
    targets: Vec<usize>,
    missing: Vec<usize>,
    distinct: usize,
    cache: ReuseCache,
    _scratch: Option<OpaqueReservation>,
}

struct ReuseChild {
    first: Frame,
    lambda: Option<usize>,
}

struct SuspendedDrive {
    layer: DriveLayer,
    completion: FrameCompletion,
    pending: PendingEvaluation,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The original Work admits inline suspended state once for the stack capacity"
)]
enum PendingEvaluation {
    Reuse(ReuseCompletion),
    JsonPath(json_path::JsonPathEvaluation),
    Regexp(regexp::RegexpEvaluation),
    HigherOrder(HigherOrderEvaluation),
}

struct HigherOrderEvaluation {
    invocation: novarocks_functions::ResumableHigherOrderInvocation,
    body_frame: Option<usize>,
    selection_len: usize,
    active_ordinals: Vec<usize>,
    inherited: super::mapped::ScopedMap<usize, RowDataError>,
    inherited_count: usize,
    _selection_scratch: Option<OpaqueReservation>,
    instance_state: Option<OpaqueReservation>,
}

enum EvaluationProgress<S> {
    Select {
        state: S,
        argument: ExpressionUseId,
        row: usize,
    },
    Complete(OwnedValue),
}

#[expect(
    clippy::large_enum_variant,
    reason = "A transient step moves its child and state into the original Work's frame stacks"
)]
enum FrameProgress {
    Child {
        first: Frame,
        lambda: Option<usize>,
        reused_use: Option<ExpressionUseId>,
        inherit_lexical: bool,
        pending: PendingEvaluation,
    },
    Complete(OwnedValue),
}

type ReuseCache = Rc<RefCell<super::mapped::ScopedMap<(ExpressionUseId, usize), CachedRow>>>;

struct CachedRow {
    array: ArrayRef,
    ordinal: usize,
    error: Option<RowDataError>,
    _continuation: Option<input_source::ArrayContinuation>,
}

struct LambdaFrame {
    definition: novarocks_expression_contract::ExprId,
    parent: Option<usize>,
    request: novarocks_functions::OwnedLambdaBodyRequestObligation,
    domain: Arc<input_source::ActualInvocationDomain>,
    reuse: ReuseCache,
}

#[derive(Clone, Copy)]
struct LambdaContext<'a> {
    frames: &'a [LambdaFrame],
    index: usize,
}

impl<'a> LambdaContext<'a> {
    fn frame(self) -> &'a LambdaFrame {
        &self.frames[self.index]
    }

    fn root_row(self, mut row: usize) -> Result<usize, KernelFailure> {
        let mut frame = self.frame();
        loop {
            row = frame
                .request
                .row_map()
                .parent_row(row)
                .ok_or_else(|| invalid("lambda element is outside its actual parent domain"))?;
            match frame.parent {
                Some(parent) => frame = &self.frames[parent],
                None => return Ok(row),
            }
        }
    }

    fn parameter(
        self,
        definition: novarocks_expression_contract::ExprId,
        parameter: usize,
        row: usize,
    ) -> Result<(&'a ArrayRef, usize), KernelFailure> {
        let (parent, row) = self.ancestor(definition, row)?;
        let batch = self.frames[parent].request.batch();
        let source = batch
            .parameter_sources()
            .get(parameter)
            .ok_or_else(|| invalid("lambda parameter ordinal differs from its original binding"))?;
        let row = batch
            .parameter_position(parameter, row)
            .ok_or_else(|| invalid("lambda parameter has no actual source position"))?;
        Ok((source, row))
    }

    fn ancestor(
        self,
        definition: novarocks_expression_contract::ExprId,
        mut row: usize,
    ) -> Result<(usize, usize), KernelFailure> {
        let mut scope = self.index;
        loop {
            let frame = &self.frames[scope];
            if frame.definition == definition {
                return Ok((scope, row));
            }
            row = frame
                .request
                .row_map()
                .parent_row(row)
                .ok_or_else(|| invalid("lambda lexical row is outside its original demand"))?;
            scope = frame
                .parent
                .ok_or_else(|| invalid("lambda has no active lexical ancestor"))?;
        }
    }
}

impl TreeDriver<'_, '_> {
    fn begin_reused<R>(
        &self,
        use_id: ExpressionUseId,
        scope: crate::compiler::lambda::LambdaReuseScope,
        result_type: &DataType,
        rows: &[usize],
        lambda: LambdaContext<'_>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<(ReuseCompletion, Option<ReuseChild>), KernelFailure> {
        use super::mapped;
        use crate::compiler::lambda::LambdaReuseScope;

        let allocator = self.continuation_allocator;
        let ancestor = match scope {
            LambdaReuseScope::TopLevel => None,
            LambdaReuseScope::Ancestor(definition) => Some(lambda.ancestor(definition, rows[0])?.0),
        };
        let ancestor_frame = ancestor.map(|index| &lambda.frames[index]);
        let (domain, batch_rows, cache) = match ancestor_frame {
            Some(frame) => (
                Arc::clone(&frame.domain),
                frame.request.row_map().element_rows(),
                Rc::clone(&frame.reuse),
            ),
            None => (
                Arc::clone(&self.root_domain),
                self.input.num_rows(),
                Rc::clone(&self.root_reuse),
            ),
        };
        let _scratch = mapped::reserve(allocator, mapped::bytes::<[usize; 2]>(rows.len())?)?;
        let mut target_rows = mapped::buffer(rows.len())?;
        let mut missing = mapped::buffer(rows.len())?;
        let mut distinct = 0usize;
        for &row in rows {
            let target = match scope {
                LambdaReuseScope::TopLevel => lambda.root_row(row)?,
                LambdaReuseScope::Ancestor(definition) => lambda.ancestor(definition, row)?.1,
            };
            if target_rows.last() != Some(&target) {
                distinct += 1;
                if cache.borrow().get(&(use_id, target)).is_none() {
                    missing.push(target);
                }
            }
            target_rows.push(target);
            work.step()?;
        }
        let child = if missing.is_empty() {
            None
        } else {
            #[cfg(test)]
            super::lambda_observation::record(|| {
                let rows = match ancestor_frame {
                    Some(frame) => missing
                        .iter()
                        .map(|&row| {
                            frame
                                .request
                                .batch()
                                .parameter_position(0, row)
                                .expect("observed ancestor row retains its source position")
                        })
                        .collect(),
                    None => missing.clone(),
                };
                super::lambda_observation::Event::Reuse {
                    scope,
                    use_id,
                    rows,
                }
            });
            let invocation = &self.program.control_flow().uses()[&use_id];
            let body_memory = allocator
                .map(|host| {
                    let rows = super::mapped::reserve(
                        Some(host),
                        super::mapped::bytes::<usize>(missing.len())?,
                    )?;
                    Ok::<_, KernelFailure>(BodyFrameMemory::new(host, rows, None))
                })
                .transpose()?;
            let mut selected = mapped::buffer(missing.len())?;
            selected.extend_from_slice(&missing);
            let first = Frame::new(
                use_id,
                invocation.control,
                result_type,
                selected,
                domain,
                false,
                novarocks_functions::ScalarInvocationActivation::Activated,
                Vec::new(),
                body_memory,
                work,
            )?;
            Selection::try_sparse_observed(batch_rows, &missing, || work.step())?;
            Some(ReuseChild {
                first,
                lambda: ancestor,
            })
        };
        Ok((
            ReuseCompletion {
                use_id,
                batch_rows,
                targets: target_rows,
                missing,
                distinct,
                cache,
                _scratch,
            },
            child,
        ))
    }

    fn finish_reused<R>(
        &self,
        pending: ReuseCompletion,
        result_type: &DataType,
        child: Option<OwnedValue>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<OwnedValue, KernelFailure> {
        use super::mapped;

        let allocator = self.continuation_allocator;
        let ReuseCompletion {
            use_id,
            batch_rows,
            targets,
            missing,
            distinct,
            cache,
            _scratch,
        } = pending;
        if let Some(value) = child {
            let selection = Selection::try_sparse(batch_rows, &missing)?;
            let value = value.into_value_mapped(selection, work)?.materialize(
                selection,
                result_type,
                work,
            )?;
            let mut errors = value.errors().iter().peekable();
            for (ordinal, &row) in missing.iter().enumerate() {
                let error = errors
                    .next_if(|error| error.selected_ordinal() == ordinal)
                    .cloned();
                cache.borrow_mut().insert(
                    (use_id, row),
                    CachedRow {
                        array: Arc::clone(value.values()),
                        ordinal,
                        error,
                        _continuation: value.continuation.clone(),
                    },
                    allocator,
                    work,
                )?;
                work.step()?;
            }
        }
        let mut value = mapped::MappedValues::new(result_type, distinct, targets.len(), allocator)?;
        let mut errors = Vec::new();
        let mut previous = None;
        let mut slot = 0;
        let cache = cache.borrow();
        for (ordinal, row) in targets.into_iter().enumerate() {
            let cell = cache
                .get(&(use_id, row))
                .ok_or_else(|| internal("requested lexical row was not evaluated"))?;
            if let Some(error) = &cell.error {
                errors.push(error.with_selected_ordinal(ordinal));
                value.push(None)?;
            } else {
                if previous != Some(row) {
                    slot = value.push_source(Arc::clone(&cell.array))?;
                }
                value.push(Some((slot, cell.ordinal)))?;
            }
            previous = Some(row);
            work.step()?;
        }
        Ok(OwnedValue::Mapped(
            value.with_errors(errors.into_boxed_slice()),
        ))
    }

    fn resume_frame<R>(
        &self,
        completion: &FrameCompletion,
        pending: PendingEvaluation,
        child: Option<OwnedValue>,
        lambda: Option<usize>,
        lambda_frames: &mut FrameStack<LambdaFrame>,
        instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<FrameProgress, ExprEvaluationFailure<R>> {
        match pending {
            PendingEvaluation::Reuse(pending) => {
                let occurrence = &self.program.control_flow().uses()[&completion.frame.occurrence];
                let node = self
                    .program
                    .definitions()
                    .node(occurrence.definition)
                    .ok_or_else(|| internal("reused frame has no checked definition"))?;
                let value = self.finish_reused(pending, node.data_type(), child, work)?;
                Ok(FrameProgress::Complete(value))
            }
            PendingEvaluation::JsonPath(state) => self.advance_json_path(
                &completion.frame,
                &completion.rows,
                state,
                child,
                lambda,
                work,
            ),
            PendingEvaluation::Regexp(state) => self.advance_regexp(
                &completion.frame,
                &completion.rows,
                state,
                child,
                lambda,
                work,
            ),
            PendingEvaluation::HigherOrder(state) => self.advance_higher_order(
                completion.frame.occurrence,
                state,
                child,
                lambda,
                lambda_frames,
                instances,
                work,
            ),
        }
    }

    fn advance_json_path<R>(
        &self,
        frame: &Frame,
        rows: &[usize],
        state: json_path::JsonPathEvaluation,
        child: Option<OwnedValue>,
        lambda: Option<usize>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<FrameProgress, ExprEvaluationFailure<R>> {
        let invocation = &self.program.control_flow().uses()[&frame.occurrence];
        let prepared = self
            .program
            .json_paths
            .get(&invocation.definition)
            .ok_or_else(|| internal("missing installed SQL/JSON path"))?;
        Ok(
            match state.advance(prepared, &invocation.arguments, rows, child, work)? {
                EvaluationProgress::Complete(value) => FrameProgress::Complete(value),
                EvaluationProgress::Select {
                    state,
                    argument,
                    row,
                } => FrameProgress::Child {
                    first: self.selected_frame(argument, frame, row, work)?,
                    lambda,
                    reused_use: None,
                    inherit_lexical: true,
                    pending: PendingEvaluation::JsonPath(state),
                },
            },
        )
    }

    fn advance_regexp<R>(
        &self,
        frame: &Frame,
        rows: &[usize],
        state: regexp::RegexpEvaluation,
        child: Option<OwnedValue>,
        lambda: Option<usize>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<FrameProgress, ExprEvaluationFailure<R>> {
        let invocation = &self.program.control_flow().uses()[&frame.occurrence];
        Ok(
            match state.advance(&invocation.arguments, frame, rows, child, work)? {
                EvaluationProgress::Complete(value) => FrameProgress::Complete(value),
                EvaluationProgress::Select {
                    state,
                    argument,
                    row,
                } => FrameProgress::Child {
                    first: self.selected_frame(argument, frame, row, work)?,
                    lambda,
                    reused_use: None,
                    inherit_lexical: false,
                    pending: PendingEvaluation::Regexp(state),
                },
            },
        )
    }

    // Design: ADR-0272 (docs/adr/ADR-0272-collection-lambdas-use-bound-body-requests.md)
    fn begin_higher_order<R>(
        &self,
        prepared: &Arc<dyn novarocks_functions::PreparedHigherOrderKernel>,
        frame: &mut Frame,
        selection: Selection<'_>,
        instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<HigherOrderEvaluation, ExprEvaluationFailure<R>> {
        use novarocks_functions::HigherOrderEvaluationInstance;
        use scalar_invocation::CallInstance;

        let program = self.program;
        let use_id = frame.occurrence;
        let body = program
            .higher_order_body(use_id)
            .ok_or_else(|| invalid("higher-order call has no original compiled body"))?;
        if !Arc::ptr_eq(prepared.body_contract(), &body.contract) {
            return Err(invalid("prepared higher-order call belongs to a different body").into());
        }
        let allocator = self.continuation_allocator.ok_or_else(|| {
            invalid("higher-order evaluation requires its original allocation host")
        })?;
        let children = std::mem::take(&mut frame.children);
        let mut values = Vec::with_capacity(children.len());
        let mut inherited = super::mapped::ScopedMap::new();
        let mut inherited_count = 0;
        for child in children {
            let value = child.value.into_value_mapped(selection, work)?;
            for error in value.errors() {
                let ordinal = error.selected_ordinal();
                if inherited.get(&ordinal).is_none() {
                    inherited.insert(ordinal, error.clone(), Some(allocator), work)?;
                    inherited_count += 1;
                }
                work.step()?;
            }
            values.push(value);
            work.step()?;
        }
        let _selection_scratch = if inherited_count == 0 {
            None
        } else {
            super::mapped::reserve(
                Some(allocator),
                super::mapped::bytes::<[usize; 2]>(selection.len())?,
            )?
        };
        let active_rows;
        let active_ordinals;
        let call_selection = if inherited_count == 0 {
            active_ordinals = Vec::new();
            selection
        } else {
            let mut rows = super::mapped::buffer(selection.len())?;
            let mut ordinals = super::mapped::buffer(selection.len())?;
            for (ordinal, row) in selection.iter().enumerate() {
                if inherited.get(&ordinal).is_none() {
                    rows.push(row);
                    ordinals.push(ordinal);
                }
                work.step()?;
            }
            active_rows = rows;
            active_ordinals = ordinals;
            Selection::try_sparse_observed(selection.batch_rows(), &active_rows, || work.step())?
        };
        let mut compact = Vec::with_capacity(values.len());
        for value in &values {
            let projected = match value.uncontinued() {
                Value::Mapped(value) if inherited_count == 0 => {
                    Some(value.materialize(0..selection.len(), work)?)
                }
                Value::Mapped(value) => {
                    Some(value.materialize(active_ordinals.iter().copied(), work)?)
                }
                Value::Selected(value) if inherited_count != 0 => Some(super::mapped::take_rows(
                    value.values(),
                    active_ordinals.iter().copied().map(Some),
                    self.allocator,
                    work,
                )?),
                _ => None,
            };
            compact.push(
                projected
                    .map(|array| {
                        let ty = array.data_type().clone();
                        SelectedValues::try_new_observed::<KernelFailure>(
                            call_selection,
                            &ty,
                            array,
                            Box::default(),
                            || work.step(),
                        )
                    })
                    .transpose()?,
            );
            work.step()?;
        }
        let mut arguments = Vec::with_capacity(values.len());
        for (value, projected) in values.iter().zip(&compact) {
            arguments.push(match projected {
                Some(value) => EvaluatedArgument::SelectedColumn(value),
                None => value.argument()?,
            });
            work.step()?;
        }
        let control = work.control;
        work.flush()?;
        let higher = match instances.remove(&use_id) {
            Some(instance) => instance,
            None => {
                let state = super::mapped::reserve(
                    Some(allocator),
                    prepared.instance_retained_upper_bound(),
                )?;
                let instance =
                    HigherOrderEvaluationInstance::instantiate(Arc::clone(prepared), control)?;
                CallInstance::HigherOrder {
                    instance,
                    _state: state,
                }
            }
        };
        let CallInstance::HigherOrder { instance, _state } = higher else {
            return Err(internal("higher-order use retained another kernel lifecycle").into());
        };
        let invocation =
            instance.begin_resumable(call_selection, &arguments, allocator, control)?;
        Ok(HigherOrderEvaluation {
            invocation,
            body_frame: None,
            selection_len: selection.len(),
            active_ordinals,
            inherited,
            inherited_count,
            _selection_scratch,
            instance_state: _state,
        })
    }

    fn advance_higher_order<R>(
        &self,
        use_id: ExpressionUseId,
        mut state: HigherOrderEvaluation,
        child: Option<OwnedValue>,
        enclosing: Option<usize>,
        lambda_frames: &mut FrameStack<LambdaFrame>,
        instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<FrameProgress, ExprEvaluationFailure<R>> {
        use novarocks_functions::ResumableHigherOrderStep;
        use scalar_invocation::CallInstance;

        let allocator = self.continuation_allocator.ok_or_else(|| {
            invalid("higher-order evaluation requires its original allocation host")
        })?;
        let program = self.program;
        let body = program
            .higher_order_body(use_id)
            .ok_or_else(|| invalid("higher-order call has no original compiled body"))?;
        let result_type = body.contract.result_type().data_type();
        match (state.body_frame.take(), child) {
            (None, None) => {}
            (Some(index), Some(value)) if index + 1 == lambda_frames.entries.len() => {
                let lambda = lambda_frames.entries.pop().expect("original pending body");
                let selection = Selection::all(lambda.request.row_map().element_rows());
                let value = value.into_value_mapped(selection, work)?;
                let output = value.materialize(selection, result_type, work)?;
                let output = constant_projection::rebuild_lambda_body_output(
                    output.value,
                    body.contract.result_type(),
                    self.allocator.ok_or_else(|| {
                        invalid("lambda output requires its original allocation host")
                    })?,
                    work,
                )?;
                work.flush()?;
                let (_, array, errors) = output.into_parts();
                let response =
                    lambda
                        .request
                        .complete(&body.contract, array, errors, work.control)?;
                state.invocation.resume(response, work.control)?;
            }
            _ => {
                return Err(
                    internal("higher-order returned a different pending body frame").into(),
                );
            }
        }
        work.flush()?;
        let (instance, array, errors) = match state.invocation.advance(work.control)? {
            ResumableHigherOrderStep::Complete(output) => output.into_parts(),
            ResumableHigherOrderStep::Request(request) => {
                let demand = request.demand(work.control)?;
                #[cfg(test)]
                super::lambda_observation::record(|| super::lambda_observation::Event::Body {
                    parents: demand.batch().parent_ordinals().to_vec(),
                });
                let body_use = &program.control_flow().uses()[&body.body_use];
                let row_count = demand.row_map().element_rows();
                let row_storage = super::mapped::reserve(
                    Some(allocator),
                    super::mapped::bytes::<usize>(row_count)?,
                )?;
                let mut selected = super::mapped::buffer(row_count)?;
                for row in 0..row_count {
                    selected.push(row);
                    work.step()?;
                }
                work.flush()?;
                let domain = Arc::new(input_source::ActualInvocationDomain::elements(
                    &selected,
                    row_count,
                    allocator,
                    work.control,
                )?);
                let lambda = LambdaFrame {
                    definition: body.lambda_definition,
                    parent: enclosing,
                    request,
                    domain: Arc::clone(&domain),
                    reuse: Rc::new(RefCell::new(super::mapped::ScopedMap::new())),
                };
                let first = Frame::new(
                    body.body_use,
                    body_use.control,
                    result_type,
                    selected,
                    domain,
                    self.needs_original.contains(&body.body_use),
                    novarocks_functions::ScalarInvocationActivation::Activated,
                    Vec::new(),
                    Some(BodyFrameMemory::new(allocator, row_storage, None)),
                    work,
                )?;
                let index = lambda_frames.entries.len();
                lambda_frames.push(lambda, Some(allocator), work)?;
                state.body_frame = Some(index);
                return Ok(FrameProgress::Child {
                    first,
                    lambda: Some(index),
                    reused_use: None,
                    inherit_lexical: false,
                    pending: PendingEvaluation::HigherOrder(state),
                });
            }
        };
        let HigherOrderEvaluation {
            mut inherited,
            mut inherited_count,
            active_ordinals,
            selection_len,
            instance_state,
            _selection_scratch,
            ..
        } = state;
        instances.insert(
            use_id,
            CallInstance::HigherOrder {
                instance,
                _state: instance_state,
            },
        );
        if inherited_count == 0 {
            return Ok(FrameProgress::Complete(OwnedValue::Selected(array, errors)));
        }
        for error in errors {
            let ordinal = active_ordinals[error.selected_ordinal()];
            inherited.insert(
                ordinal,
                error.with_selected_ordinal(ordinal),
                Some(allocator),
                work,
            )?;
            inherited_count += 1;
            work.step()?;
        }
        let mut selected = active_ordinals.into_iter().peekable();
        let mut ordinal = 0;
        let projected = super::mapped::take_rows(
            &array,
            (0..selection_len).map(|row| {
                if selected.peek() == Some(&row) {
                    selected.next();
                    let current = ordinal;
                    ordinal += 1;
                    Some(current)
                } else {
                    None
                }
            }),
            self.allocator,
            work,
        )?;
        let mut errors = super::mapped::buffer(inherited_count)?;
        for ordinal in 0..selection_len {
            if let Some(error) = inherited.remove(&ordinal) {
                errors.push(error);
            }
            work.step()?;
        }
        Ok(FrameProgress::Complete(OwnedValue::Selected(
            projected,
            errors.into_boxed_slice(),
        )))
    }

    fn drive<R>(
        &mut self,
        first: Frame,
        instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<OwnedValue, ExprEvaluationFailure<R>> {
        let program = self.program;
        let root = self.root;
        let input = self.input;
        let input_scope = self.input_scope;
        let allocator = self.allocator;
        let continuation_allocator = self.continuation_allocator;
        let flow = program.control_flow();
        let definitions = program.definitions();
        let mut layer = DriveLayer {
            frames: FrameStack::new(),
            lambda: None,
            reused_use: None,
            lexical_floor: 0,
        };
        layer.frames.push(first, continuation_allocator, work)?;
        let mut suspended = FrameStack::<SuspendedDrive>::new();
        let mut lambda_frames = FrameStack::<LambdaFrame>::new();
        let mut returned = None;
        loop {
            let lambda = layer.lambda.map(|index| LambdaContext {
                frames: &lambda_frames.entries,
                index,
            });
            let batch_rows = lambda.map_or(input.num_rows(), |scope| {
                scope.frame().request.row_map().element_rows()
            });
            let (completion, progress) = if let Some((completion, pending, child)) = returned.take()
            {
                let progress = self.resume_frame(
                    &completion,
                    pending,
                    Some(child),
                    layer.lambda,
                    &mut lambda_frames,
                    instances,
                    work,
                )?;
                (completion, progress)
            } else {
                let mut frame = layer
                    .frames
                    .entries
                    .pop()
                    .ok_or_else(|| internal("actual compiled root result is absent"))?;
                work.step()?;
                let invocation = &flow.uses()[&frame.occurrence];
                let definition = definitions
                    .node(invocation.definition)
                    .ok_or_else(|| invalid("missing compiled definition"))?;
                let FunctionArgumentType::Value(result_type) = program
                    .types()
                    .get(invocation.definition.index())
                    .ok_or_else(|| invalid("missing exact compiled definition type"))?
                else {
                    return Err(
                        invalid("ordinary root cannot materialize a lambda definition").into(),
                    );
                };
                let reuse = lambda.and_then(|lambda| {
                    if layer.reused_use == Some(frame.occurrence)
                        || frame.rows.is_empty()
                        || self.needs_original.contains(&frame.occurrence)
                    {
                        None
                    } else {
                        program
                            .reuse_scope(frame.occurrence)
                            .map(|scope| (lambda, scope))
                    }
                });
                let original_domain = match definition.kind() {
                    StaticExprKind::BoundCall { .. } => {
                        matches!(program.calls()[&frame.occurrence].prepared(),
                    PreparedPureKernel::ScalarInvocation(prepared) if scalar_invocation::PreparedCall::Invocation(prepared).input_domain_policy() == novarocks_functions::InvocationInputDomainPolicy::OriginalActualDomain)
                    }
                    _ => false,
                };
                if let ControlShape::HigherOrder { body_ordinal, .. } = invocation.control
                    && frame.next == body_ordinal as usize
                {
                    frame.next += 1;
                }
                // ValidateOnly with no demanded rows enters no children or leaf.
                // Activated empty invocations retain their original arity behavior.
                let mut ordinals_storage = None;
                let next = if reuse.is_some()
                    || frame.rows.is_empty()
                        && frame.activation
                            == novarocks_functions::ScalarInvocationActivation::ValidateOnly
                {
                    None
                } else {
                    if frame.next < invocation.arguments.len()
                        && let Some(memory) = &frame._body_memory
                    {
                        ordinals_storage = super::mapped::reserve(
                            Some(&memory.host),
                            super::mapped::bytes::<usize>(frame.rows.len())?,
                        )?;
                    }
                    frame.next_ordinals(
                        invocation.control,
                        invocation.arguments.len(),
                        batch_rows,
                        work,
                    )?
                };
                if let Some(ordinals) = next {
                    let child_use = invocation.arguments[frame.next];
                    frame.next += 1;
                    let child_memory = if let Some(memory) = &frame._body_memory {
                        let selection_count = if original_domain {
                            frame.domain.rows().len()
                        } else {
                            ordinals.len()
                        };
                        let rows = super::mapped::reserve(
                            Some(&memory.host),
                            super::mapped::bytes::<usize>(selection_count)?,
                        )?;
                        Some(BodyFrameMemory::new(&memory.host, rows, ordinals_storage))
                    } else {
                        None
                    };
                    let (rows, child_domain, child_activation) = child_context(
                        &frame,
                        invocation.control,
                        &ordinals,
                        original_domain,
                        work,
                    )?;
                    let guarded_domain = matches!(
                        invocation.control,
                        ControlShape::OrderedRegexp
                            | ControlShape::OrderedNull
                            | ControlShape::CandidateGroup
                    ) || invocation.control == ControlShape::Let
                        && frame.next == 2;
                    let child_domain = if guarded_domain && self.needs_original.contains(&child_use)
                    {
                        child_domain.filtered(&rows, work.control)?
                    } else {
                        child_domain
                    };
                    let child = Frame::new(
                        child_use,
                        flow.uses()[&child_use].control,
                        definitions
                            .node(flow.uses()[&child_use].definition)
                            .ok_or_else(|| invalid("missing actual child definition"))?
                            .data_type(),
                        rows,
                        child_domain,
                        self.needs_original.contains(&child_use),
                        child_activation,
                        ordinals,
                        child_memory,
                        work,
                    )?;
                    layer.frames.push(frame, continuation_allocator, work)?;
                    layer.frames.push(child, continuation_allocator, work)?;
                    continue;
                }
                // Row domains are immutable once traversal finishes this frame. Move
                // their existing vectors out so completion can mutate the other state
                // without cloning rows or adding observation callbacks.
                let completion_rows = std::mem::take(&mut frame.rows);
                let completion_output_rows = std::mem::take(&mut frame.output_rows);
                let local_selection =
                    Selection::try_sparse_observed(batch_rows, &completion_rows, || work.step())?;
                Selection::try_sparse_observed(batch_rows, &completion_output_rows, || {
                    work.step()
                })?;
                // Clone only explicit finite continuations of actually evaluated
                // children. No host request occurs before the original leaf outcome.
                let child_sources = frame
                    .children
                    .iter()
                    // The initializer is retained by actual LocalValue aliases.
                    .skip(usize::from(matches!(
                        invocation.control,
                        ControlShape::Let | ControlShape::CandidateGroup
                    )))
                    .filter_map(|child| child.value.continuation())
                    .collect();
                let progress = if let Some((lambda, scope)) = reuse {
                    let (pending, child) = self.begin_reused(
                        frame.occurrence,
                        scope,
                        result_type.data_type(),
                        &completion_rows,
                        lambda,
                        work,
                    )?;
                    if let Some(ReuseChild { first, lambda }) = child {
                        FrameProgress::Child {
                            first,
                            lambda,
                            reused_use: Some(frame.occurrence),
                            inherit_lexical: false,
                            pending: PendingEvaluation::Reuse(pending),
                        }
                    } else {
                        FrameProgress::Complete(self.finish_reused(
                            pending,
                            result_type.data_type(),
                            None,
                            work,
                        )?)
                    }
                } else if completion_rows.is_empty()
                    && frame.activation
                        == novarocks_functions::ScalarInvocationActivation::ValidateOnly
                {
                    FrameProgress::Complete(complete_undemanded_leaf(
                        result_type.data_type(),
                        work,
                    )?)
                } else if matches!(invocation.control, ControlShape::JsonPath(_)) {
                    if completion_rows.is_empty() {
                        FrameProgress::Complete(complete_undemanded_leaf(
                            result_type.data_type(),
                            work,
                        )?)
                    } else {
                        let prepared = program
                            .json_paths
                            .get(&invocation.definition)
                            .ok_or_else(|| internal("missing installed SQL/JSON path"))?;
                        let original = allocator.ok_or_else(|| {
                            invalid("SQL/JSON scalar path requires its original allocation host")
                        })?;
                        let state = json_path::JsonPathEvaluation::begin(
                            prepared,
                            completion_rows.len(),
                            original,
                            work,
                        )?;
                        self.advance_json_path(
                            &frame,
                            &completion_rows,
                            state,
                            None,
                            layer.lambda,
                            work,
                        )?
                    }
                } else if invocation.control == ControlShape::OrderedRegexp {
                    let PreparedPureKernel::OrderedRegexp(prepared) =
                        program.calls()[&frame.occurrence].prepared()
                    else {
                        return Err(invalid("ordered regexp has a different prepared owner").into());
                    };
                    if completion_rows.is_empty() {
                        FrameProgress::Complete(complete_undemanded_leaf(
                            prepared.result_type(),
                            work,
                        )?)
                    } else {
                        let allocator = continuation_allocator.ok_or_else(|| {
                            invalid("ordered regexp requires its actual allocation host")
                        })?;
                        let state = regexp::RegexpEvaluation::begin(prepared, allocator, work)?;
                        self.advance_regexp(
                            &frame,
                            &completion_rows,
                            state,
                            None,
                            layer.lambda,
                            work,
                        )?
                    }
                } else if matches!(invocation.control, ControlShape::HigherOrder { .. }) {
                    let PreparedPureKernel::HigherOrder(prepared) =
                        program.calls()[&frame.occurrence].prepared()
                    else {
                        return Err(
                            invalid("higher-order call has a different prepared owner").into()
                        );
                    };
                    let state = self.begin_higher_order(
                        prepared,
                        &mut frame,
                        local_selection,
                        instances,
                        work,
                    )?;
                    self.advance_higher_order(
                        frame.occurrence,
                        state,
                        None,
                        layer.lambda,
                        &mut lambda_frames,
                        instances,
                        work,
                    )?
                } else {
                    let value = match definition.kind() {
                        StaticExprKind::Constant(constant) => complete_constant_leaf(
                            constant,
                            result_type,
                            local_selection,
                            allocator,
                            work,
                        )?,
                        StaticExprKind::Input => {
                            let source = program.input(frame.occurrence).ok_or_else(|| {
                                invalid("input requires its actual compiled source")
                            })?;
                            if source.scope != input_scope {
                                return Err(
                                    invalid("input source differs from actual root scope").into()
                                );
                            }
                            let ordinal = source.ordinal as usize;
                            let column = input
                                .checked_column(ordinal)
                                .ok_or_else(|| invalid("slot source ordinal is absent"))?;
                            // Obtain the source at the original checked Slot. Current
                            // kernels still consume only the evaluated array; this
                            // synchronous borrow neither captures nor wraps its owner.
                            let (original, _source) = column.into_parts();
                            let array = if lambda.is_some() {
                                original
                            } else {
                                frame.domain.column(ordinal).ok_or_else(|| {
                                    invalid("actual source domain has no checked Slot ordinal")
                                })?
                            };
                            if !self.source_captured {
                                self.source_custody =
                                    input.capture_source(allocator, work.control)?;
                                self.source_captured = true;
                            }
                            let array = match &self.source_custody {
                                Some(custody) => custody.retain(Arc::clone(array), work.control)?,
                                None => Arc::clone(array),
                            };
                            let owner = self
                                .source_custody
                                .as_ref()
                                .map(|custody| custody.continuation(&array, work.control))
                                .transpose()?;
                            let physical_row = |&row: &usize| match lambda {
                                Some(lambda) => lambda.root_row(row),
                                None => frame.domain.physical_ordinal(row).ok_or_else(|| {
                                    invalid("demanded slot row is outside its actual domain")
                                }),
                            };
                            if super::input::is_direct_string_dictionary(
                                result_type.data_type(),
                                array.data_type(),
                            ) {
                                let rows = completion_rows.iter().map(physical_row);
                                let mapped = super::mapped::MappedValues::from_string_dictionary(
                                    result_type.data_type(),
                                    &array,
                                    rows,
                                    allocator,
                                    work,
                                )?;
                                OwnedValue::Mapped(mapped).with_continuation(owner)
                            } else if super::input_container::contains_dictionary(
                                array.data_type(),
                                work,
                            )? {
                                let selected = super::input_container::project_selected(
                                    &array,
                                    result_type,
                                    completion_rows.iter().map(physical_row),
                                    allocator,
                                    work,
                                )?;
                                OwnedValue::Selected(selected, Box::default())
                                    .with_continuation(owner)
                            } else if let Some(lambda) = lambda {
                                let mut value = super::mapped::MappedValues::new(
                                    result_type.data_type(),
                                    1,
                                    completion_rows.len(),
                                    allocator,
                                )?;
                                let source = value.push_source(array)?;
                                for &row in &completion_rows {
                                    value.push(Some((source, lambda.root_row(row)?)))?;
                                    work.step()?;
                                }
                                OwnedValue::Mapped(value).with_continuation(owner)
                            } else {
                                OwnedValue::Source(array, frame.domain.clone())
                                    .with_continuation(owner)
                            }
                        }
                        StaticExprKind::BoundCall { .. }
                            if invocation.control == ControlShape::CandidateGroup =>
                        {
                            let PreparedPureKernel::Membership(prepared) =
                                program.calls()[&frame.occurrence].prepared()
                            else {
                                return Err(invalid(
                                    "candidate group has a different prepared owner",
                                )
                                .into());
                            };
                            frame.complete_candidate_group(
                                prepared,
                                &completion_rows,
                                local_selection,
                                invocation.context.demand,
                                self.json_constants,
                                allocator,
                                work,
                            )?
                        }
                        StaticExprKind::LocalValue { binder } => {
                            let active = layer.frames.entries.iter().rev();
                            let outer = suspended.entries[layer.lexical_floor..]
                                .iter()
                                .rev()
                                .flat_map(|parked| parked.layer.frames.entries.iter().rev());
                            let binding = active.chain(outer).find(|ancestor| {
                            let actual = &flow.uses()[&ancestor.occurrence];
                            definitions.node(actual.definition).is_some_and(|node| {
                                matches!(node.kind(), StaticExprKind::Let { binder: owner, .. } if owner == binder)
                            })
                        })
                            .ok_or_else(|| invalid("local value has no active lexical binding"))?;
                            binding.read_lexical_binding(
                                &completion_rows,
                                result_type.data_type(),
                                allocator,
                                work,
                            )?
                        }
                        StaticExprKind::LambdaParameter {
                            lambda: definition,
                            ordinal,
                        } => {
                            let active = lambda
                                .ok_or_else(|| invalid("lambda parameter has no body frame"))?;
                            let mut value = super::mapped::MappedValues::new(
                                result_type.data_type(),
                                1,
                                completion_rows.len(),
                                allocator,
                            )?;
                            let mut source_slot = None;
                            for &row in &completion_rows {
                                let (source, row) =
                                    active.parameter(*definition, *ordinal as usize, row)?;
                                let slot = match source_slot {
                                    Some(slot) => slot,
                                    None => {
                                        let slot = value.push_source(Arc::clone(source))?;
                                        source_slot = Some(slot);
                                        slot
                                    }
                                };
                                value.push(Some((slot, row)))?;
                                work.step()?;
                            }
                            OwnedValue::Mapped(value)
                        }
                        kind => {
                            let recipes = UnitNodeRecipes {
                                unit: program,
                                occurrence: frame.occurrence,
                            };
                            complete_node::<R, _>(
                                &CompletionKind::from_static(kind).ok_or_else(|| {
                                    invalid("unsupported compiled root definition")
                                })?,
                                &mut frame,
                                &recipes,
                                invocation.control,
                                invocation.context.demand,
                                result_type,
                                local_selection,
                                original_domain,
                                lambda,
                                instances,
                                allocator,
                                work,
                            )?
                        }
                    };
                    FrameProgress::Complete(value)
                };
                let completion = FrameCompletion {
                    frame,
                    rows: completion_rows,
                    output_rows: completion_output_rows,
                    child_sources,
                };
                (completion, progress)
            };
            let value = match progress {
                FrameProgress::Complete(value) => value,
                FrameProgress::Child {
                    first,
                    lambda,
                    reused_use,
                    inherit_lexical,
                    pending,
                } => {
                    let mut next = DriveLayer {
                        frames: FrameStack::new(),
                        lambda,
                        reused_use,
                        lexical_floor: if inherit_lexical {
                            layer.lexical_floor
                        } else {
                            suspended.entries.len() + 1
                        },
                    };
                    suspended.push(
                        SuspendedDrive {
                            layer,
                            completion,
                            pending,
                        },
                        continuation_allocator,
                        work,
                    )?;
                    next.frames.push(first, continuation_allocator, work)?;
                    layer = next;
                    continue;
                }
            };
            let FrameCompletion {
                mut frame,
                rows: completion_rows,
                output_rows: completion_output_rows,
                child_sources,
            } = completion;
            let invocation = &flow.uses()[&frame.occurrence];
            let FunctionArgumentType::Value(result_type) =
                &program.types()[invocation.definition.index()]
            else {
                return Err(internal("completed frame has no checked value type").into());
            };
            let value = if completion_output_rows != completion_rows {
                project_owned(
                    value,
                    &completion_rows,
                    &completion_output_rows,
                    batch_rows,
                    work,
                )?
            } else {
                value
            };
            // Required children become fatal at their original return boundary,
            // before any new custody/type-holder allocation can replace the cause.
            if let Some(parent) = layer.frames.entries.last() {
                let parent_requires_original = matches!(
                    program.calls().get(&parent.occurrence).map(|call|call.prepared()),
                    Some(PreparedPureKernel::ScalarInvocation(prepared)) if scalar_invocation::PreparedCall::Invocation(prepared).input_domain_policy() == novarocks_functions::InvocationInputDomainPolicy::OriginalActualDomain
                );
                let error = match value.uncontinued() {
                    OwnedValue::Selected(_, errors) => errors.first(),
                    OwnedValue::Mapped(value) => value.errors().first(),
                    _ => None,
                };
                if parent_requires_original && let Some(error) = error {
                    work.control
                        .operation_aborted
                        .store(true, Ordering::Relaxed);
                    return Err(RequiredExpressionRowError::try_new(
                        root,
                        Selection::try_sparse(batch_rows, &completion_output_rows)
                            .map_err(KernelFailure::from)?,
                        error.clone(),
                    )?
                    .into());
                }
            }
            // Preserve the original leaf/required-child failure before any new
            // custody request. Successful scalar aliases inherit their real inputs.
            let value = value.retaining_children(child_sources, allocator, work.control)?;
            let value = value.retaining_custody(self.source_custody.as_ref(), work.control)?;
            let value = value.retaining_result_type(result_type, allocator, work.control)?;
            if let Some(operand) = frame.operand.take() {
                work.flush()?;
                drop(operand);
                work.flush()?;
            }
            if let Some(parent) = layer.frames.entries.last_mut() {
                let parent_invocation = &flow.uses()[&parent.occurrence];
                let shape = parent_invocation.control;

                parent.attach(
                    Child {
                        ordinals: frame.parent_ordinals,
                        value,
                        ordinal_storage: frame
                            ._body_memory
                            .as_mut()
                            .and_then(|memory| memory.parent_ordinals.take()),
                    },
                    &UnitNodeRecipes {
                        unit: program,
                        occurrence: parent.occurrence,
                    },
                    shape,
                    parent_invocation.context.demand,
                    batch_rows,
                    work,
                    allocator,
                )?;
            } else if let Some(parked) = suspended.entries.pop() {
                layer = parked.layer;
                returned = Some((parked.completion, parked.pending, value));
            } else {
                return Ok(value);
            }
        }
    }
}

/// Only the typed owner policy enters this path. Sources are already evaluated
/// in the exact actual domain; success projects output, never required errors.
fn evaluate_original_invocation<'a, R, K: Ord + Clone>(
    occurrence: K,
    prepared: scalar_invocation::PreparedCall<'_>,
    children: &[Child],
    domain: &Arc<input_source::ActualInvocationDomain>,
    demand: Selection<'a>,
    activation: novarocks_functions::ScalarInvocationActivation,
    instances: &mut BTreeMap<K, scalar_invocation::CallInstance>,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, R>,
) -> Result<SelectedValues<'a>, ExprEvaluationFailure<R>> {
    use novarocks_functions::{EvaluatedSourceLoan, ScalarInvocationScope, ScalarInvocationSource};
    let actual = domain.selection(work.control)?;
    let mut materialized = Vec::with_capacity(children.len());
    for child in children {
        let array = match child.value.uncontinued() {
            OwnedValue::Mapped(value) => Some(value.materialize(0..actual.len(), work)?),
            _ => None,
        };
        materialized.push(array);
        work.step()?;
    }
    let mut sources = Vec::with_capacity(children.len());
    for (child, array) in children.iter().zip(&materialized) {
        sources.push(match child.value.uncontinued() {
            OwnedValue::Constant(value) => ScalarInvocationSource::Constant(value),
            OwnedValue::ConstantView(value) => ScalarInvocationSource::ConstantView(value.view()),
            OwnedValue::Source(array, source) => ScalarInvocationSource::Array(
                EvaluatedSourceLoan::new(array, source.selection(work.control)?),
            ),
            OwnedValue::Continued(_, _) => unreachable!("continuation was unwrapped"),
            OwnedValue::Column(array) | OwnedValue::Selected(array, _) => {
                ScalarInvocationSource::Array(EvaluatedSourceLoan::new(array, actual))
            }
            OwnedValue::Mapped(_) => ScalarInvocationSource::Array(EvaluatedSourceLoan::new(
                array
                    .as_ref()
                    .ok_or_else(|| internal("mapped invocation input lacked its funded carrier"))?,
                actual,
            )),
        });
        work.step()?;
    }
    work.flush()?;
    if let std::collections::btree_map::Entry::Vacant(entry) = instances.entry(occurrence.clone()) {
        let instance = match prepared.instantiate(allocator.cloned()) {
            Ok(instance) => instance,
            Err(cause) => {
                work.control
                    .operation_aborted
                    .store(true, Ordering::Relaxed);
                return Err(cause.into());
            }
        };
        work.control.checkpoint(0)?;
        entry.insert(instance);
    }
    let result = scalar_invocation::invoke_scoped(
        instances
            .get_mut(&occurrence)
            .ok_or_else(|| internal("scoped scalar instance was not installed"))?,
        ScalarInvocationScope::new(actual, demand),
        &sources,
        activation,
        work,
    );
    let output = match result {
        Ok(output) => output,
        Err(cause) => {
            work.control
                .operation_aborted
                .store(true, Ordering::Relaxed);
            return Err(cause);
        }
    };
    // End the local source loans before returning the independent outer demand.
    let (_, array, errors) = output.into_parts();
    SelectedValues::try_new_observed(
        demand,
        prepared.contract().result_type().data_type(),
        array,
        errors,
        || work.step(),
    )
    .map_err(ExprEvaluationFailure::Kernel)
}

fn project_owned(
    value: OwnedValue,
    actual_rows: &[usize],
    demand_rows: &[usize],
    batch_rows: usize,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<OwnedValue, KernelFailure> {
    let actual = Selection::try_sparse_observed(batch_rows, actual_rows, || work.step())?;
    let value = value.into_value(actual, work)?;
    let ty = value.data_type()?.clone();
    let actual_value = value.materialize(actual, &ty, work)?;
    let mut indices = Vec::with_capacity(demand_rows.len());
    let mut errors = Vec::new();
    for (ordinal, row) in demand_rows.iter().enumerate() {
        let physical = actual_rows.binary_search(row).map_err(|_| {
            invalid("successful outer demand is outside its actual invocation domain")
        })?;
        indices.push(Some(
            u64::try_from(physical).map_err(|_| KernelFailure::ResourceExhausted)?,
        ));
        if let Ok(index) = actual_value
            .errors()
            .binary_search_by_key(&physical, RowDataError::selected_ordinal)
        {
            errors.push(actual_value.errors()[index].with_selected_ordinal(ordinal));
        }
        work.step()?;
    }
    let continuation = actual_value.continuation.clone();
    let array = gather_continued(actual_value.values(), &indices, continuation.as_ref(), work)?;
    Ok(OwnedValue::Selected(array, errors.into_boxed_slice()).with_continuation(continuation))
}

/// The original IF author preserves a same-type chosen carrier on its genuine
/// all-true/all-false fast paths. Mixed routes retain the original assembly.
fn finish_if(
    children: &[Child],
    choices: &[Option<(usize, usize)>],
    row_errors: &mut BTreeMap<usize, RowDataError>,
    routes: &[Option<bool>],
    empty: bool,
    ty: &DataType,
    selection: Selection<'_>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<OwnedValue, KernelFailure> {
    if row_errors.is_empty() {
        let mut all_true = true;
        let mut all_false = true;
        for route in routes {
            all_true &= *route == Some(true);
            all_false &= *route == Some(false);
            work.step()?;
        }
        let selected = if empty {
            children.len().checked_sub(1)
        } else if all_true {
            Some(1)
        } else if all_false {
            Some(2)
        } else {
            None
        };
        if let Some(selected) = selected {
            let child = children
                .get(selected)
                .ok_or_else(|| internal("original IF fast path has no selected branch"))?;
            if let OwnedValue::Selected(array, errors) = child.value.uncontinued() {
                if array.data_type() == ty {
                    return Ok(OwnedValue::Selected(array.clone(), errors.clone())
                        .with_continuation(child.value.continuation()));
                }
                if matches!(array.data_type(), DataType::Null) {
                    work.flush()?;
                    let array = new_null_array(ty, selection.len());
                    work.flush()?;
                    return Ok(OwnedValue::Selected(array, errors.clone()));
                }
                // Legal non-Null coercions are explicit frozen child Casts.
                // Do not invent a late untyped cast or broaden that contract.
            }
        }
    }
    assemble(children, choices, row_errors, ty, selection, work)
}

fn assemble(
    children: &[Child],
    choices: &[Option<(usize, usize)>],
    row_errors: &mut BTreeMap<usize, RowDataError>,
    ty: &DataType,
    selection: Selection<'_>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<OwnedValue, KernelFailure> {
    if let Some(first) = children
        .iter()
        .find_map(|child| match child.value.uncontinued() {
            OwnedValue::Mapped(mapped) => Some(mapped),
            _ => None,
        })
    {
        return assemble_mapped(children, choices, row_errors, ty, first.allocator(), work);
    }
    // The shared pure assembly receives only already-evaluated compact values.
    // Frame scheduling and its original lazy row demand remain in this host.
    let mut sources = Vec::with_capacity(children.len());
    for child in children {
        sources.push(match child.value.uncontinued() {
            OwnedValue::Selected(array, _) => Some(array),
            _ => None,
        });
        work.step()?;
    }
    work.flush()?;
    let array = novarocks_functions::control_values::assemble_values(
        novarocks_functions::control_values::AssemblyPlan::Indexed {
            result_type: ty,
            sources: &sources,
            choices,
        },
        work.control,
    )
    .map_err(novarocks_functions::control_values::AssemblyFailure::into_kernel)?;
    work.flush()?;
    let mut errors = Vec::with_capacity(row_errors.len());
    for error in std::mem::take(row_errors).into_values() {
        errors.push(error);
        work.step()?;
    }
    Ok(OwnedValue::from_selected(SelectedValues::try_new_observed(
        selection,
        ty,
        array,
        errors.into_boxed_slice(),
        || work.step(),
    )?))
}

fn assemble_mapped(
    children: &[Child],
    choices: &[Option<(usize, usize)>],
    row_errors: &mut BTreeMap<usize, RowDataError>,
    ty: &DataType,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<OwnedValue, KernelFailure> {
    use super::mapped;
    let mut sources = 0usize;
    for child in children {
        let count = match child.value.uncontinued() {
            OwnedValue::Mapped(value) => value.sources().len(),
            OwnedValue::Selected(_, _) => 1,
            _ => 0,
        };
        sources = sources
            .checked_add(count)
            .ok_or(KernelFailure::ResourceExhausted)?;
        work.step()?;
    }
    let _offsets = mapped::reserve(allocator, mapped::bytes::<usize>(children.len())?)?;
    let mut offsets = mapped::buffer(children.len())?;
    let mut output = mapped::MappedValues::new(ty, sources, choices.len(), allocator)?;
    for child in children {
        offsets.push(output.sources().len());
        match child.value.uncontinued() {
            OwnedValue::Mapped(value) => {
                for source in value.sources() {
                    output.push_source(Arc::clone(source))?;
                    work.step()?;
                }
            }
            OwnedValue::Selected(source, _) => {
                output.push_source(Arc::clone(source))?;
            }
            _ => {}
        }
        work.step()?;
    }
    for choice in choices {
        let row = match *choice {
            Some((child, row)) => match children[child].value.uncontinued() {
                OwnedValue::Mapped(value) => value
                    .address(row)
                    .map(|(source, row)| (offsets[child] + source, row)),
                OwnedValue::Selected(source, _) if source.data_type() == &DataType::Null => None,
                OwnedValue::Selected(_, _) => Some((offsets[child], row)),
                _ => {
                    return Err(internal(
                        "mapped guarded result has no selected child source",
                    ));
                }
            },
            None => None,
        };
        output.push(row)?;
        work.step()?;
    }
    let mut errors = mapped::buffer(row_errors.len())?;
    for error in std::mem::take(row_errors).into_values() {
        errors.push(error);
        work.step()?;
    }
    Ok(OwnedValue::Mapped(
        output.with_errors(errors.into_boxed_slice()),
    ))
}

/// Re-address one retained phase result through the existing selected COPY
/// author. Nothing reads an inactive original batch row or supplies a new FVT.
fn project_comparison_operand<'a>(
    child: Child,
    parent_ordinals: &[usize],
    parent_rows: &[usize],
    selection: Selection<'a>,
    batch_rows: usize,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<Value<'a>, KernelFailure> {
    let mut rows = Vec::with_capacity(child.ordinals.len());
    for &parent in &child.ordinals {
        rows.push(parent_rows[parent]);
        work.step()?;
    }
    let source_selection = Selection::try_sparse_observed(batch_rows, &rows, || work.step())?;
    let value = child.value.into_value(source_selection, work)?;
    let ty = value.data_type()?.clone();
    let output = value.materialize(source_selection, &ty, work)?;
    let mut indices = Vec::with_capacity(parent_ordinals.len());
    for &parent in parent_ordinals {
        let index = child
            .ordinals
            .binary_search(&parent)
            .map_err(|_| invalid("comparison row is absent from its source phase"))?;
        indices.push(Some(
            u64::try_from(index).map_err(|_| KernelFailure::ResourceExhausted)?,
        ));
        work.step()?;
    }
    let continuation = output.continuation.clone();
    let array = gather_continued(output.values(), &indices, continuation.as_ref(), work)?;
    work.flush()?;
    drop(output);
    work.flush()?;
    let value = Value::Selected(SelectedValues::try_new_observed(
        selection,
        &ty,
        array,
        Box::default(),
        || work.step(),
    )?);
    match continuation {
        Some(owner) => value.retaining_continuation(owner, work),
        None => Ok(value),
    }
}

fn evaluate_cast<'a>(
    recipe: &novarocks_functions::PreparedCastRecipe,
    child: &Value<'_>,
    selection: Selection<'a>,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    work.flush()?;
    recipe.evaluate_selected_scoped(
        child.argument()?,
        selection,
        child.errors(),
        work.control,
        allocator,
    )
}

// Pure values from ordered, separately evaluated source occurrences. Scheduling
// stays in Frame/evaluate_tree; no source definition or arena enters the math.
struct TemporalValues {
    seconds: Vec<Option<i64>>,
    normal: Option<(ArrayRef, Vec<usize>)>,
    result: Option<(ArrayRef, Vec<usize>)>,
}
fn temporal_math<T>(
    work: &mut Work<'_, '_, impl Sized>,
    body: impl FnOnce(
        &mut novarocks_functions::EvaluationCheckpoints<'_>,
    ) -> Result<
        T,
        novarocks_functions::builtin::calendar_time_text_shared::TimeTextError,
    >,
) -> Result<T, KernelFailure> {
    use novarocks_functions::builtin::calendar_time_text_shared::TimeTextError;
    work.flush()?;
    let mut scope = novarocks_functions::EvaluationCheckpoints::new(work.control);
    let value = body(&mut scope);
    let value = scope.finish_result(value.map_err(TimeTextError::into_kernel))?;
    work.flush()?;
    Ok(value)
}
impl TemporalValues {
    fn new(rows: usize, work: &mut Work<'_, '_, impl Sized>) -> Result<Self, KernelFailure> {
        work.flush()?;
        let mut seconds = Vec::new();
        seconds
            .try_reserve_exact(rows)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for _ in 0..rows {
            seconds.push(None);
            work.step()?;
        }
        Ok(Self {
            seconds,
            normal: None,
            result: None,
        })
    }
    fn set_seconds(
        &mut self,
        ordinals: &[usize],
        values: &[Option<i64>],
        fill_null: bool,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if ordinals.len() != values.len() {
            return Err(invalid("temporal dense source length differs"));
        }
        // Routing projects dense current values; the ONE original merge core
        // owns override/fill-NULL value decisions for both v1 and this host.
        let mut current = Vec::with_capacity(ordinals.len());
        for &parent in ordinals {
            work.step()?;
            current.push(
                *self
                    .seconds
                    .get(parent)
                    .ok_or_else(|| invalid("temporal source ordinal is outside its invocation"))?,
            );
        }
        temporal_math(work, |scope| {
            novarocks_functions::builtin::calendar_time_text_shared::merge_source(
                &mut current,
                values,
                if fill_null {
                    novarocks_functions::builtin::calendar_time_text_shared::MergeMode::FillNull
                } else {
                    novarocks_functions::builtin::calendar_time_text_shared::MergeMode::Override
                },
                scope,
            )
        })?;
        for (&parent, value) in ordinals.iter().zip(current) {
            self.seconds[parent] = value;
            work.step()?;
        }
        Ok(())
    }
    fn consume(
        &mut self,
        shape: novarocks_type_contract::TemporalSourceShape,
        stage: usize,
        domain: Selection<'_>,
        ordinals: &[usize],
        array: ArrayRef,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<
        Option<novarocks_functions::builtin::calendar_time_text_shared::TimeTextDataFailure>,
        KernelFailure,
    > {
        use novarocks_functions::builtin::calendar_time_text_shared as math;
        use novarocks_type_contract::{TemporalSourceRole as R, TemporalSourceShape as S};
        if array.len() != domain.len() || domain.len() != ordinals.len() {
            return Err(invalid(
                "temporal source is not compact for its exact invocation",
            ));
        }
        let role = shape
            .roles()
            .get(stage)
            .copied()
            .flatten()
            .ok_or_else(|| invalid("unknown temporal source phase"))?;
        match role {
            R::RawOverride => {
                let strings = array
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .ok_or_else(|| {
                        invalid("raw temporal override differs from its frozen Utf8 carrier")
                    })?;
                let values = temporal_math(work, |scope| math::clock_strings(strings, scope))?;
                self.set_seconds(ordinals, &values, false, work)?;
            }
            R::OriginalSeconds => {
                let values = temporal_math(work, |scope| math::sec_to_time_source(&array, scope))?;
                self.set_seconds(ordinals, &values, false, work)?;
            }
            R::Normal if shape.kind() == novarocks_type_contract::TemporalSourceKind::TimeToSec => {
                let values = temporal_math(work, |scope| {
                    if let Some(strings) =
                        array.as_any().downcast_ref::<arrow::array::StringArray>()
                    {
                        math::duration_strings(strings, scope)
                    } else {
                        math::datetime_seconds(&array, scope)
                    }
                })?;
                self.set_seconds(ordinals, &values, false, work)?;
            }
            R::Normal => {
                if shape == S::FormatOrdinary {
                    self.normal = Some((array, ordinals.to_vec()));
                }
                // The UTF8 override branch still evaluates normal, but its type
                // and value do not enter the original formatter computation.
            }
            R::ImmediateCastSource => {
                if shape == S::SecondsCastString {
                    let strings = array
                        .as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .ok_or_else(|| {
                            invalid(
                                "immediate temporal source differs from its frozen Utf8 carrier",
                            )
                        })?;
                    let values =
                        temporal_math(work, |scope| math::duration_strings(strings, scope))?;
                    self.set_seconds(ordinals, &values, false, work)?;
                }
            }
            R::DeepestCastSource => {
                work.flush()?;
                let mut scope = novarocks_functions::EvaluationCheckpoints::new(work.control);
                let result = math::duration_cast_source(&array, &mut scope);
                let values = match result {
                    Ok(values) => scope.finish_result(Ok(values))?,
                    Err(math::DurationCastError::Outer(source)) => {
                        return scope.finish_result(Err(source.into_kernel()));
                    }
                    Err(math::DurationCastError::Data(source)) => return Ok(Some(source)),
                };
                self.set_seconds(ordinals, &values, true, work)?;
                work.flush()?;
            }
            R::Format => {
                // Format admission precedes ordinary normal argument parsing,
                // preserving the original error/panic and evaluation order.
                let formats = array
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .ok_or_else(|| {
                        invalid("temporal format differs from its frozen Utf8 carrier")
                    })?;
                let seconds = if shape == S::FormatOrdinary {
                    let (normal, normal_ordinals) = self
                        .normal
                        .take()
                        .ok_or_else(|| internal("missing evaluated temporal normal argument"))?;
                    let mut indices = Vec::with_capacity(ordinals.len());
                    for parent in ordinals {
                        let index = normal_ordinals
                            .binary_search(parent)
                            .map_err(|_| invalid("format demanded an absent normal source row"))?;
                        indices.push(Some(index as u64));
                        work.step()?;
                    }
                    let normal = gather(&normal, &indices, work)?;
                    temporal_math(work, |scope| math::format_argument(&normal, scope))?
                } else {
                    let mut seconds = Vec::with_capacity(ordinals.len());
                    for &parent in ordinals {
                        seconds.push(self.seconds[parent]);
                        work.step()?;
                    }
                    seconds
                };
                let result = temporal_math(work, |scope| {
                    math::format_output(&seconds, formats, ordinals.len(), scope)
                })?;
                self.result = Some((result, ordinals.to_vec()));
            }
        }
        Ok(None)
    }
    fn needs_fallback(
        &self,
        errors: &BTreeMap<usize, RowDataError>,
        domain: Selection<'_>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<bool, KernelFailure> {
        use novarocks_functions::builtin::calendar_time_text_shared as math;
        if self.seconds.len() != domain.len() {
            return Err(invalid(
                "temporal guard differs from its current invocation domain",
            ));
        }
        let mut seconds = Vec::with_capacity(self.seconds.len());
        for (ordinal, value) in self.seconds.iter().enumerate() {
            if !errors.contains_key(&ordinal) {
                seconds.push(*value);
            }
            work.step()?;
        }
        temporal_math(work, |scope| math::any_null(&seconds, scope))
    }
    fn finish(
        mut self,
        shape: ControlShape,
        errors: &mut BTreeMap<usize, RowDataError>,
        domain: Selection<'_>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<OwnedValue, KernelFailure> {
        use novarocks_functions::builtin::calendar_time_text_shared as math;
        let ControlShape::TemporalSource(shape) = shape else {
            return Err(invalid("temporal continuation has an ordinary shape"));
        };
        let output =
            if shape.kind() == novarocks_type_contract::TemporalSourceKind::TimeToSec {
                for &ordinal in errors.keys() {
                    self.seconds[ordinal] = None;
                    work.step()?;
                }
                temporal_math(work, |scope| math::seconds_output(self.seconds, scope))?
            } else if let Some((result, ordinals)) = self.result {
                let mut indices = Vec::with_capacity(domain.len());
                for parent in 0..domain.len() {
                    let index =
                        if errors.contains_key(&parent) {
                            None
                        } else {
                            Some(ordinals.binary_search(&parent).map_err(|_| {
                                internal("successful temporal format row has no result")
                            })? as u64)
                        };
                    indices.push(index);
                    work.step()?;
                }
                gather(&result, &indices, work)?
            } else if errors.len() == domain.len() {
                work.flush()?;
                let output = arrow::array::new_null_array(&DataType::Utf8, domain.len());
                work.flush()?;
                output
            } else {
                return Err(internal(
                    "temporal format completed without its demanded format source",
                ));
            };
        let mut row_errors = Vec::with_capacity(errors.len());
        for error in std::mem::take(errors).into_values() {
            row_errors.push(error);
            work.step()?;
        }
        Ok(OwnedValue::from_selected(SelectedValues::try_new_observed(
            domain,
            output.data_type(),
            Arc::clone(&output),
            row_errors.into_boxed_slice(),
            || work.step(),
        )?))
    }
}

fn in_event(
    event: novarocks_functions::native_inlist::InObservation,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<(), KernelFailure> {
    match event {
        novarocks_functions::native_inlist::InObservation::Step => work.step(),
        novarocks_functions::native_inlist::InObservation::OpaqueBoundary => work.flush(),
    }
}
fn in_observed<T>(
    result: Result<T, novarocks_functions::native_inlist::InError<KernelFailure>>,
) -> Result<T, KernelFailure> {
    match result {
        Ok(value) => Ok(value),
        Err(novarocks_functions::native_inlist::InError::Host(error)) => Err(error),
        // Comparison and JSON normalization report invocation failures here.
        // Candidate row errors have already been inherited by the frame.
        Err(novarocks_functions::native_inlist::InError::Operation(cause)) => Err(cause),
    }
}
fn duplicate_child(
    child: &Child,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<Child, KernelFailure> {
    let mut ordinals = Vec::with_capacity(child.ordinals.len());
    for &ordinal in &child.ordinals {
        ordinals.push(ordinal);
        work.step()?;
    }
    work.flush()?;
    let continuation = child.value.continuation();
    let value = match child.value.uncontinued() {
        OwnedValue::Continued(_, _) => unreachable!("continuation was unwrapped"),
        OwnedValue::Constant(value) => OwnedValue::Constant(value.clone()),
        OwnedValue::ConstantView(value) => OwnedValue::ConstantView(value.clone()),
        OwnedValue::Column(value) => OwnedValue::Column(Arc::clone(value)),
        OwnedValue::Source(value, domain) => OwnedValue::Source(Arc::clone(value), domain.clone()),
        OwnedValue::Mapped(value) => OwnedValue::Mapped(value.copy_mapping(work)?),
        OwnedValue::Selected(value, source_errors) => {
            let mut errors = Vec::with_capacity(source_errors.len());
            for error in source_errors.iter() {
                errors.push(error.clone());
                work.step()?;
            }
            work.flush()?;
            OwnedValue::Selected(Arc::clone(value), errors.into_boxed_slice())
        }
    }
    .with_continuation(continuation);
    work.step()?;
    Ok(Child {
        ordinals,
        value,
        ordinal_storage: None,
    })
}

/// RowDataError placeholders are results, not error-free kernel arguments.
fn complete_constant_leaf(
    constant: &novarocks_functions::ConstantValue,
    result: &novarocks_functions::FunctionValueType,
    selection: Selection<'_>,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<OwnedValue, KernelFailure> {
    work.flush()?;
    let exact = novarocks_type_contract::arrow_data_types_exact_observed::<KernelFailure>(
        constant.pool().array().data_type(),
        result.data_type(),
        || work.step(),
    )?;
    // Only actual array DataType fields can require an execution wrapper.
    // The original root source Field and its provider annotations are not
    // array metadata. Composite exact equality ignores spare metadata capacity;
    // let the existing normalizer prove its zero-construction fast path.
    let composite = matches!(
        constant.pool().array().data_type(),
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
    );
    if exact && !composite {
        validate_evaluated_argument_observed(
            EvaluatedArgument::Constant(constant),
            selection,
            result,
            work.control,
        )?;
        return Ok(OwnedValue::Constant(constant.clone()));
    }
    // Original CV owns semantics and NULL rules; source annotations never
    // rewrite it. The shared normalizer may change representation only.
    if !constant
        .value_type()
        .fits_physical_binding_observed(result, || work.step())?
    {
        return Err(invalid(
            "constant argument differs from its complete frozen declaration",
        ));
    }
    match constant_projection::project(constant, result, allocator, work)? {
        Some((projected, creator)) => {
            validate_evaluated_argument_observed(
                projected.argument(),
                selection,
                result,
                work.control,
            )?;
            Ok(OwnedValue::ConstantView(projected).with_continuation(creator))
        }
        None => {
            validate_evaluated_argument_observed(
                EvaluatedArgument::Constant(constant),
                selection,
                result,
                work.control,
            )?;
            Ok(OwnedValue::Constant(constant.clone()))
        }
    }
}

fn child_context<K>(
    frame: &Frame<K>,
    shape: ControlShape,
    ordinals: &[usize],
    original_domain: bool,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<
    (
        Vec<usize>,
        Arc<input_source::ActualInvocationDomain>,
        novarocks_functions::ScalarInvocationActivation,
    ),
    KernelFailure,
> {
    let mut rows = Vec::with_capacity(if original_domain {
        frame.domain.rows().len()
    } else {
        ordinals.len()
    });
    if original_domain {
        for &row in frame.domain.rows() {
            rows.push(row);
            work.step()?;
        }
    } else {
        for &ordinal in ordinals {
            rows.push(frame.rows[ordinal]);
            work.step()?;
        }
    }
    // A control author supplies its actual phase mask. Eager required
    // children retain the parent source domain; no leaf guesses it.
    let child_domain = if shape == ControlShape::If
        && frame.next > 1
        && (!rows.is_empty() || frame.rows.is_empty())
    {
        frame.domain.filtered(&rows, work.control)?
    } else {
        // Other control/selected owners keep their existing logical
        // demand and inherit the actual carrier. Only their own typed
        // policy may demand a full original-domain child invocation.
        frame.domain.clone()
    };

    let activation = if original_domain && !frame.domain.rows().is_empty()
        || !ordinals.is_empty()
        || frame.activation == novarocks_functions::ScalarInvocationActivation::Activated
            && frame.rows.is_empty()
    {
        novarocks_functions::ScalarInvocationActivation::Activated
    } else {
        novarocks_functions::ScalarInvocationActivation::ValidateOnly
    };
    Ok((rows, child_domain, activation))
}

fn complete_undemanded_leaf(
    ty: &DataType,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<OwnedValue, KernelFailure> {
    work.flush()?;
    let array = new_empty_array(ty);
    work.flush()?;
    Ok(OwnedValue::Selected(array, Box::default()))
}

#[cfg(test)]
mod tests;
