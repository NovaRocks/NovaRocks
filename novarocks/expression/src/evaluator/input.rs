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
use novarocks_type_contract::{
    ValueTypeStorageLifetime, owned_resources::layout::LayoutResourceError,
};
use std::{alloc::Layout, cell::RefCell, sync::Arc};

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

/// A synchronous input for several compiled roots on the same actual batch.
pub struct EvaluationBatch<'a> {
    pub(super) input: EvaluationInput<'a>,
    schema: RefCell<Option<SchemaRef>>,
    #[cfg(test)]
    inspections: std::cell::Cell<usize>,
}

impl<'a> EvaluationBatch<'a> {
    pub fn new(input: EvaluationInput<'a>) -> Self {
        Self {
            input,
            schema: RefCell::new(None),
            #[cfg(test)]
            inspections: std::cell::Cell::new(0),
        }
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
                    if !novarocks_type_contract::arrow_fields_exact_observed(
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

pub(super) fn is_direct_string_dictionary(
    layout: &arrow::datatypes::DataType,
    actual: &arrow::datatypes::DataType,
) -> bool {
    use arrow::datatypes::DataType;
    matches!(actual, DataType::Dictionary(key, values)
        if key.as_ref() == &DataType::Int32
            && novarocks_type_contract::dictionary_value_layout(layout).as_ref()
                == Some(values.as_ref()))
}

pub(super) fn match_input_field_observed(
    expected: &arrow::datatypes::Field,
    actual: &arrow::datatypes::Field,
    mut observe: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    if is_direct_string_dictionary(expected.data_type(), actual.data_type()) {
        observe()?;
        // Preserve the original label, annotations, and permissive physical
        // nullability while the alternate encoding carries this same slot.
        if (expected.is_nullable() && !actual.is_nullable())
            || expected.metadata().len() != actual.metadata().len()
        {
            return Ok(false);
        }
        let mut equal_bytes = |left: &str, right: &str| -> Result<bool, KernelFailure> {
            if left.len() != right.len() {
                return Ok(false);
            }
            for (left, right) in left
                .as_bytes()
                .chunks(1024)
                .zip(right.as_bytes().chunks(1024))
            {
                observe()?;
                if left != right {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        if !equal_bytes(expected.name(), actual.name())? {
            return Ok(false);
        }
        for ((key, value), (actual_key, actual_value)) in
            expected.metadata().iter().zip(actual.metadata().iter())
        {
            if !equal_bytes(key, actual_key)? || !equal_bytes(value, actual_value)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    novarocks_type_contract::arrow_fields_exact_with_nullability_observed(
        expected,
        actual,
        novarocks_type_contract::CarrierNullabilityPolicy::Permissive,
        observe,
    )
}
