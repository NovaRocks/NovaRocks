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
//! One ordered Filter/Scan conjunct consumer over the actual original root sites.
//! Direct slot predicates and general Boolean roots share one live selection.
mod live_rows;
use super::boolean_region::{boolean_values, decision};
use super::*;
use arrow::array::Array;
use live_rows::LiveRows;
use novarocks_scalar_types::EvaluationDemand;

pub struct CompiledFilterConjunctionInstance {
    roots: Vec<FilterRoot>,
    failed: bool,
}
struct FilterRoot {
    instance: CompiledExpressionInstance,
    columns: Arc<InputColumnProjection>,
    direct: Option<usize>,
}

fn direct_presence(program: &CompiledExprSet, root: &crate::CompiledRoot) -> Option<usize> {
    if !matches!(
        program.definitions().node(root.definition)?.kind(),
        StaticExprKind::IsNotNull(_)
    ) {
        return None;
    }
    let uses = program.control_flow().uses();
    let [child] = uses.get(&root.use_id)?.arguments.as_ref() else {
        return None;
    };
    let definition = uses.get(child)?.definition;
    if !matches!(
        program.definitions().node(definition)?.kind(),
        StaticExprKind::Input
    ) {
        return None;
    }
    input_ordinal(program, root.scope, *child)
}

// Logical NULL may require an address lookup even for a semantic leaf.
fn physical_validity(ty: &DataType) -> bool {
    !matches!(
        ty,
        DataType::Null
            | DataType::Union(..)
            | DataType::RunEndEncoded(..)
            | DataType::Dictionary(..)
    )
}

impl FilterRoot {
    fn apply_direct(
        &self,
        input: FrameInput<'_>,
        live: &mut LiveRows<'_>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<bool, KernelFailure> {
        let Some(ordinal) = self.direct else {
            return Ok(false);
        };
        let layout = self
            .instance
            .program
            .scope(self.instance.input)
            .ok_or_else(|| invalid("root input scope has no frozen layout"))?;
        check_structure(input, layout, work)?;
        check_columns(input, self.columns.ordinals().iter().copied(), work)?;
        let array = input
            .original_column(ordinal)
            .ok_or_else(|| invalid("slot source ordinal is absent"))?;
        let ty = layout
            .ordinal_type(ordinal)
            .ok_or_else(|| invalid("missing exact incoming scope type"))?;
        work.step()?;
        let check = required_value_check(array, ty.typed_binding());
        if check == RequiredValueCheck::Complete || !physical_validity(array.data_type()) {
            return Ok(false);
        }
        if let Some(nulls) = array.nulls() {
            live.apply(nulls, check == RequiredValueCheck::TopLevel, work)?;
        }
        Ok(true)
    }
}

enum FilterOutput {
    Mask(ArrayRef),
    RowError(RootOrdinal, RowDataError),
}

fn same_input_scope(
    left: &crate::ScopeLayout,
    right: &crate::ScopeLayout,
    work: &mut Work<'_, '_>,
) -> Result<bool, KernelFailure> {
    if std::ptr::eq(left, right) {
        return Ok(true);
    }
    work.flush()?;
    let same_metadata = left.schema().metadata() == right.schema().metadata();
    work.flush()?;
    if !same_metadata
        || left.schema().fields().len() != right.schema().fields().len()
        || left.ordinal_types().len() != right.ordinal_types().len()
    {
        return Ok(false);
    }
    if !Arc::ptr_eq(left.schema(), right.schema()) {
        for (expected, actual) in left.schema().fields().iter().zip(right.schema().fields()) {
            if !novarocks_scalar_types::arrow_fields_exact_observed(expected, actual, || {
                work.step()
            })? {
                return Ok(false);
            }
        }
    }
    for (expected, actual) in left.ordinal_types().iter().zip(right.ordinal_types()) {
        if !expected.exactly_equals_checked_observed(actual, || work.step())? {
            return Ok(false);
        }
    }
    Ok(true)
}
impl CompiledFilterConjunctionInstance {
    pub fn try_new_with_allocator(
        predicates: &[(Arc<CompiledExprSet>, RootOrdinal)],
        control: &dyn KernelEvaluationControl,
        allocator: Option<Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let observed = ObservedControl {
            original: control,
            refused: AtomicBool::new(false),
            operation_aborted: AtomicBool::new(false),
        };
        let mut work: Work<'_, '_> = Work {
            control: &observed,
            pending: 0,
            scalar_host: None,
        };
        let result = (|| {
            work.control.checkpoint(0)?;
            if predicates.is_empty() {
                return Err(invalid("Filter conjunction has no original predicate"));
            }
            let mut roots = Vec::with_capacity(predicates.len());
            let mut actual_input: Option<&crate::ScopeLayout> = None;
            for (program, site) in predicates {
                let site = *site;
                let root = program
                    .root(site)
                    .ok_or_else(|| invalid("missing original Filter predicate root"))?;
                if root.demand != EvaluationDemand::TruthOnly {
                    return Err(invalid("Filter predicate differs from its original demand"));
                }
                let FunctionArgumentType::Value(ty) = program
                    .types()
                    .get(root.definition.index())
                    .ok_or_else(|| invalid("missing Filter predicate full type"))?
                else {
                    return Err(invalid("Filter predicate is not a value"));
                };
                if *ty.data_type() != DataType::Boolean
                    || ty.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
                {
                    return Err(invalid(
                        "Filter predicate is not its original physical Boolean",
                    ));
                }
                let mut referenced = BTreeSet::new();
                let mut instance = CompiledExpressionInstance::prepare(
                    Arc::clone(program),
                    site,
                    Some(&mut referenced),
                    &mut work,
                )?;
                instance.allocator = allocator.clone();
                let mut ordinals = Vec::with_capacity(referenced.len());
                for ordinal in referenced {
                    work.step()?;
                    ordinals.push(ordinal);
                }
                let columns = Arc::new(InputColumnProjection::from_owned(
                    ordinals,
                    novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                ));
                if program.scopes().is_empty() {
                    return Err(invalid("Filter predicate has no original input port"));
                }
                let input = program
                    .scope(instance.input)
                    .ok_or_else(|| invalid("Filter input scope is absent"))?;
                if let Some(previous) = actual_input {
                    if !same_input_scope(previous, input, &mut work)? {
                        return Err(invalid(
                            "Filter predicates read different original input ports",
                        ));
                    }
                } else {
                    actual_input = Some(input);
                }
                roots.push(FilterRoot {
                    instance,
                    columns,
                    direct: direct_presence(program, root),
                });
                work.step()?;
            }
            Ok(Self {
                roots,
                failed: false,
            })
        })();
        work.finish(result)
    }
    #[cfg(test)]
    pub(super) fn direct_ordinal(&self, predicate: usize) -> Option<usize> {
        self.roots[predicate].direct
    }

    #[cfg(test)]
    pub(super) fn has_instance(&self, predicate: usize, id: ExpressionUseId) -> bool {
        self.roots[predicate].instance.instances.contains_key(&id)
    }
    #[cfg(test)]
    pub(super) fn root_columns(&self, predicate: usize) -> &[usize] {
        self.roots[predicate].columns.ordinals()
    }
    #[cfg(test)]
    pub(crate) fn constructed_root_call_instances(&self, predicate: usize) -> usize {
        self.roots[predicate].instance.instances.len()
    }
    fn evaluate_once<R>(
        &mut self,
        input: FrameInput<'_>,
        selection: Selection<'_>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<FilterOutput, ExprEvaluationFailure<R>> {
        if input.num_rows() != selection.batch_rows() {
            return Err(invalid("Filter selection differs from its actual batch").into());
        }
        let mut live = LiveRows::new(selection);
        let mut first_error: Option<(RootOrdinal, RowDataError)> = None;
        for root in &mut self.roots {
            if live.is_empty() {
                if !selection.is_empty() {
                    break;
                }
                // Empty on entry still requires a complete port for every root.
                let layout = root
                    .instance
                    .program
                    .scope(root.instance.input)
                    .ok_or_else(|| invalid("root input scope has no frozen layout"))?;
                check_structure(input, layout, work)?;
                check_columns(input, root.columns.ordinals().iter().copied(), work)?;
                work.step()?;
                continue;
            }
            if root.apply_direct(input, &mut live, work)? {
                continue;
            }
            let map = live.demand(work)?;
            let demand = match &map {
                None => selection,
                Some(map) => {
                    Selection::try_sparse_observed(input.num_rows(), &map.rows, || work.step())?
                }
            };
            work.flush()?;
            let output = root
                .instance
                .evaluate_input_controlled::<R>(
                    input.for_filter(&root.columns),
                    selection,
                    demand,
                    novarocks_functions::ScalarInvocationActivation::Activated,
                    work.control,
                    work.scalar_host
                        .as_deref_mut()
                        .expect("Filter lends its scalar host"),
                    false,
                )?
                .ordinary()?;
            let values = boolean_values(&output)?;
            let mut errors = output.errors().iter().peekable();
            for ordinal in 0..demand.len() {
                let parent = map.as_ref().map_or(ordinal, |map| map.parents[ordinal]);
                if let Some(error) = errors.next_if(|err| err.selected_ordinal() == ordinal) {
                    // The first error in original row order wins across roots.
                    if first_error
                        .as_ref()
                        .is_none_or(|(_, prior)| parent < prior.selected_ordinal())
                    {
                        first_error =
                            Some((root.instance.root, error.with_selected_ordinal(parent)));
                    }
                    live.reject(parent, work)?;
                } else {
                    let value = values.is_valid(ordinal).then(|| values.value(ordinal));
                    if decision(
                        value,
                        ControlShape::Conjunction,
                        EvaluationDemand::TruthOnly,
                    )
                    .is_some()
                    {
                        live.reject(parent, work)?;
                    }
                }
                work.step()?;
            }
            work.flush()?;
            drop(output);
            work.flush()?;
        }
        if let Some((site, error)) = first_error {
            return Ok(FilterOutput::RowError(site, error));
        }
        Ok(FilterOutput::Mask(live.finish(work)?))
    }
    /// Public error publication occurs only after the complete legal region.
    /// It preserves the original predicate site and actual batch-row mapping.
    pub fn evaluate<R>(
        &mut self,
        input: EvaluationInput<'_>,
        selection: Selection<'_>,
        control: &dyn KernelEvaluationControl,
        host: &mut dyn ScalarCallHost<Refusal = R>,
    ) -> Result<ArrayRef, ExprEvaluationFailure<R>> {
        let batch = EvaluationBatch::new(input);
        let input = FrameInput::shared(&batch);
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        let observed = ObservedControl {
            original: control,
            refused: AtomicBool::new(false),
            operation_aborted: AtomicBool::new(false),
        };
        let mut work = Work {
            control: &observed,
            pending: 0,
            scalar_host: Some(host),
        };
        let result = (|| {
            work.control.checkpoint(0)?;
            self.evaluate_once::<R>(input, selection, &mut work)
        })();
        let result = work.finish_evaluation(result);
        let result = result.and_then(|output| match output {
            FilterOutput::RowError(site, error) => {
                Err(RequiredExpressionRowError::try_new(site, selection, error)?.into())
            }
            FilterOutput::Mask(values) => Ok(values),
        });
        if result.is_err() {
            self.failed = true;
            for root in &mut self.roots {
                root.instance.clear_dictionary_cache();
            }
        }
        result
    }
}
