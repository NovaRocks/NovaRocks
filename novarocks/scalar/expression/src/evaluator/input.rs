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

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use novarocks_functions::KernelFailure;
use novarocks_scalar_types::{
    ValueTypeStorageLifetime, owned_resources::layout::LayoutResourceError,
};
use std::{
    alloc::Layout,
    cell::{OnceCell, RefCell},
    sync::{Arc, Weak},
};

/// A checked storage layout can fail independently of the request callback.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InputStorageFailure {
    Kernel(KernelFailure),
    Layout(LayoutResourceError),
}

impl From<KernelFailure> for InputStorageFailure {
    fn from(cause: KernelFailure) -> Self {
        Self::Kernel(cause)
    }
}

impl From<LayoutResourceError> for InputStorageFailure {
    fn from(cause: LayoutResourceError) -> Self {
        Self::Layout(cause)
    }
}

/// Retain the actual finite storage backing a batch. Request each new holder's
/// layout before constructing it.
pub trait InputSourceStorage {
    fn storage_lifetime_observed(
        &self,
        base: ValueTypeStorageLifetime,
        request: &mut dyn FnMut(Layout) -> Result<(), InputStorageFailure>,
    ) -> Result<ValueTypeStorageLifetime, InputStorageFailure>;
}

/// A synchronous borrow of the actual input to a compiled expression.
#[derive(Clone, Copy)]
pub enum EvaluationInput<'a> {
    Batch {
        batch: &'a RecordBatch,
        source: Option<&'a dyn InputSourceStorage>,
    },
    Projected(ProjectedEvaluationInput<'a>),
}

/// An ordinary Project's bound child. Implementors must borrow the batch,
/// storage and exact ordinal bindings from the same validated source.
pub trait ProjectSource {
    fn batch(&self) -> &RecordBatch;
    fn storage(&self) -> &dyn InputSourceStorage;
    fn binding(&self, ordinal: usize) -> &novarocks_scalar_types::TypedValueBinding;
}

/// Reuse structure only within this synchronous Project invocation.
pub struct ProjectBatch<'a> {
    pub(super) shared: EvaluationBatch<'a>,
    pub(super) bound: Option<BoundProjectChild<'a>>,
}

pub(super) struct BoundProjectChild<'a> {
    pub(super) source: &'a dyn ProjectSource,
    pub(super) has_dictionary: std::cell::Cell<Option<bool>>,
    pub(super) bindings_checked: std::cell::Cell<bool>,
}

impl<'a> ProjectBatch<'a> {
    pub fn new(source: &'a dyn ProjectSource) -> Self {
        Self {
            shared: EvaluationBatch::new(EvaluationInput::Batch {
                batch: source.batch(),
                source: Some(source.storage()),
            }),
            bound: Some(BoundProjectChild {
                source,
                has_dictionary: std::cell::Cell::new(None),
                bindings_checked: std::cell::Cell::new(false),
            }),
        }
    }

    /// Input without a direct typed child keeps full value validation.
    pub fn independent(input: EvaluationInput<'a>) -> Self {
        Self {
            shared: EvaluationBatch::new(input),
            bound: None,
        }
    }
}

/// A synchronous input for several compiled roots on the same actual batch.
pub struct EvaluationBatch<'a> {
    pub(super) input: EvaluationInput<'a>,
    schema: RefCell<Option<SchemaRef>>,
    identity: OnceCell<Arc<()>>,
    #[cfg(test)]
    inspections: std::cell::Cell<usize>,
}

impl<'a> EvaluationBatch<'a> {
    pub fn new(input: EvaluationInput<'a>) -> Self {
        Self {
            input,
            schema: RefCell::new(None),
            identity: OnceCell::new(),
            #[cfg(test)]
            inspections: std::cell::Cell::new(0),
        }
    }

    pub(super) fn identity(&self) -> Weak<()> {
        Arc::downgrade(self.identity.get_or_init(|| Arc::new(())))
    }

    pub(super) fn has_structure(
        &self,
        schema: &SchemaRef,
        mut observe: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<bool, KernelFailure> {
        let previous = self.schema.borrow();
        if let Some(previous) = &*previous {
            if Arc::ptr_eq(previous, schema) {
                return Ok(true);
            }
            observe()?;
            if previous.metadata() == schema.metadata()
                && previous.fields().len() == schema.fields().len()
            {
                let mut equal = true;
                for (left, right) in previous.fields().iter().zip(schema.fields()) {
                    if !novarocks_scalar_types::arrow_fields_exact_observed(
                        left,
                        right,
                        &mut observe,
                    )? {
                        equal = false;
                        break;
                    }
                }
                if equal {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    pub(super) fn structure_inspections(&self) -> usize {
        self.inspections.get()
    }

    pub(super) fn record_structure(&self, schema: &SchemaRef) {
        *self.schema.borrow_mut() = Some(Arc::clone(schema));
        #[cfg(test)]
        self.inspections.set(self.inspections.get() + 1);
    }
}

/// The compact columns have already been matched to their original declaration.
#[derive(Clone, Copy)]
pub struct ProjectedEvaluationInput<'a> {
    batch: &'a RecordBatch,
    declared: &'a SchemaRef,
    projection: &'a Arc<InputColumnProjection>,
    source: Option<&'a dyn InputSourceStorage>,
}

impl<'a> EvaluationInput<'a> {
    /// Validate the physical projection in its original column order. The
    /// caller may additionally require its own binding for each coordinate.
    pub fn try_projected_observed(
        batch: &'a RecordBatch,
        declared: &'a SchemaRef,
        projection: &'a Arc<InputColumnProjection>,
        source: Option<&'a dyn InputSourceStorage>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
        mut matches_binding: impl FnMut(usize, usize) -> Result<bool, KernelFailure>,
    ) -> Result<Self, KernelFailure> {
        use novarocks_functions::KernelDiagnostic;
        let ordinals = projection.ordinals();
        if batch.num_columns() != ordinals.len() {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "projected input lacks its exact typed column map",
            )));
        }
        let actual = batch.schema();
        let mut previous = None;
        for (physical, &original) in ordinals.iter().enumerate() {
            control.checkpoint(1)?;
            if previous.is_some_and(|p| p >= original)
                || original >= declared.fields().len()
                || !matches_binding(physical, original)?
                || !match_input_field_observed(
                    declared.field(original),
                    actual.field(physical),
                    || control.checkpoint(1),
                )?
            {
                return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "projected input column differs from its original frozen ordinal",
                )));
            }
            previous = Some(original);
        }
        Ok(Self::Projected(ProjectedEvaluationInput {
            batch,
            declared,
            projection,
            source,
        }))
    }

    pub fn batch(self) -> &'a RecordBatch {
        match self {
            Self::Batch { batch, .. } => batch,
            Self::Projected(input) => input.batch,
        }
    }

    pub fn source_storage(self) -> Option<&'a dyn InputSourceStorage> {
        match self {
            Self::Batch { source, .. } => source,
            Self::Projected(input) => input.source,
        }
    }

    pub fn declared_schema(self) -> SchemaRef {
        match self {
            Self::Batch { batch, .. } => batch.schema(),
            Self::Projected(input) => Arc::clone(input.declared),
        }
    }

    pub fn projection(self) -> Option<&'a Arc<InputColumnProjection>> {
        match self {
            Self::Batch { .. } => None,
            Self::Projected(input) => Some(input.projection),
        }
    }
}

/// Data-only column coordinates and their actual metadata creator. The caller
/// funds the vector and shared header before publishing this original map.
pub struct InputColumnProjection {
    ordinals: Vec<usize>,
    _storage: ValueTypeStorageLifetime,
}
impl InputColumnProjection {
    pub fn from_owned(ordinals: Vec<usize>, storage: ValueTypeStorageLifetime) -> Self {
        Self {
            ordinals,
            _storage: storage,
        }
    }
    pub fn ordinals(&self) -> &[usize] {
        &self.ordinals
    }
}

pub(super) use novarocks_scalar_types::{
    arrow_fields_match_execution_carrier_observed as match_input_field_observed,
    execution_string_dictionary_matches_layout as is_direct_string_dictionary,
};
