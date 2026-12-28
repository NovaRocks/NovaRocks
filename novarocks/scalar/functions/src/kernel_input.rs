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

//! Observed exact value types and selected carrier checks shared by lifecycle ABIs.

#[cfg(test)]
use crate::kernel_control::internal;
use crate::kernel_control::{RegexpPhase, compile_failure, invalid, type_failure};
use crate::{
    EvaluatedArgument, KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK,
    Selection,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, FunctionValueType};

/// A carrier whose type alone needs more than one work quantum to compare.
#[cfg(test)]
pub(crate) fn wide_argument(rows: usize) -> (FunctionValueType, arrow_array::ArrayRef) {
    let fields = (0..300)
        .map(|ordinal| arrow_schema::Field::new(format!("field_{ordinal}"), DataType::Int64, true))
        .collect::<Vec<_>>();
    let data_type = DataType::Struct(fields.into());
    let values = arrow_array::new_null_array(&data_type, rows);
    (
        FunctionValueType::from_legacy_declared_projection(data_type, true),
        values,
    )
}

#[cfg(test)]
mod constant_tests;
#[cfg(test)]
mod selected_null_tests;

/// Bounded runtime observation shared by builtins and external pure connectors.
/// The first refusal is latched through all subsequent operations. This scope
/// observes owned work; it neither grants memory nor observes library internals.
pub struct EvaluationCheckpoints<'a> {
    control: &'a dyn KernelEvaluationControl,
    pending: u32,
    refusal: Option<KernelFailure>,
}
impl<'a> EvaluationCheckpoints<'a> {
    pub fn new(control: &'a dyn KernelEvaluationControl) -> Self {
        Self {
            control,
            pending: 0,
            refusal: None,
        }
    }
    pub fn step(&mut self) -> Result<(), KernelFailure> {
        self.advance(1)
    }

    /// Record a whole observed segment, respecting the same checkpoint interval.
    pub fn advance(&mut self, mut units: usize) -> Result<(), KernelFailure> {
        if let Some(refusal) = &self.refusal {
            return Err(refusal.clone());
        }
        let mut until_flush = (MAX_UNOBSERVED_KERNEL_WORK - self.pending) as usize;
        while units >= until_flush {
            self.pending = MAX_UNOBSERVED_KERNEL_WORK;
            self.flush()?;
            units -= until_flush;
            until_flush = MAX_UNOBSERVED_KERNEL_WORK as usize;
        }
        self.pending += units as u32;
        Ok(())
    }

    /// Charge the borrowed text once and observe both sides of a pure parser.
    /// A refusal on return precedes any data error the caller might catch.
    pub fn parse_text<T>(
        &mut self,
        text: &str,
        parse: impl FnOnce(&str) -> T,
    ) -> Result<T, KernelFailure> {
        self.advance(text.len())?;
        self.flush()?;
        let result = parse(text);
        self.flush()?;
        Ok(result)
    }

    /// Latch an outer failure from an operation using this scope.
    pub fn refuse(&mut self, cause: KernelFailure) -> KernelFailure {
        self.refusal.get_or_insert(cause).clone()
    }

    pub fn flush(&mut self) -> Result<(), KernelFailure> {
        if let Some(refusal) = &self.refusal {
            return Err(refusal.clone());
        }
        if let Err(refusal) = self.control.checkpoint(self.pending) {
            self.refusal = Some(refusal.clone());
            return Err(refusal);
        }
        self.pending = 0;
        Ok(())
    }
    pub fn control(&self) -> &'a dyn KernelEvaluationControl {
        self.control
    }

    pub fn regexp_progress(
        &mut self,
        phase: RegexpPhase,
        offset: usize,
    ) -> Result<(), KernelFailure> {
        #[cfg(novarocks_dev_controls)]
        let held = self.refusal.is_none() && self.control.before_regexp_flush(phase, offset);
        if let Err(cause) = self.flush() {
            #[cfg(novarocks_dev_controls)]
            if held && matches!(cause, KernelFailure::Cancelled) {
                self.control
                    .regexp_flush_refused(phase, offset, self.pending);
            }
            return Err(cause);
        }
        if let Err(cause) = self.control.regexp_progress(phase, offset) {
            self.refusal = Some(cause.clone());
            return Err(cause);
        }
        Ok(())
    }

    pub fn regexp_stopped(&self, phase: RegexpPhase, offset: usize) {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        if self
            .refusal
            .as_ref()
            .is_some_and(|cause| cause.failure_fact().class() == FailureClass::Control)
        {
            self.control.regexp_stopped(phase, offset);
        }
    }

    pub fn finish(self) -> Result<(), KernelFailure> {
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        self.control.checkpoint(self.pending)
    }

    /// Preserve this scope's first observed refusal. An already failed body
    /// starts no new fallible checkpoint; successful values, including row
    /// error journals, still observe their completed cooperative work.
    /// Resource settlement remains with the actual owning resource scope.
    pub fn finish_result<T>(self, result: Result<T, KernelFailure>) -> Result<T, KernelFailure> {
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        let value = result?;
        self.control.checkpoint(self.pending)?;
        Ok(value)
    }
}

/// The one argument check of a call entry: addressing, the logical type of a
/// constant and the exact carrier. Values that the evaluator bound already hold
/// their declared promises, so the work depends on the type and not on rows.
pub(crate) fn validate_argument_carrier_observed(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    value_type: &FunctionValueType,
    control: &dyn KernelEvaluationControl,
) -> Result<(), KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = check_carrier(argument, selection, value_type, &mut work);
    work.finish_result(result)
}

fn check_carrier(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    value_type: &FunctionValueType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    argument.validate_shape_observed::<KernelFailure>(selection, || work.step())?;
    if let Some(value) = argument.constant_value() {
        work.step()?;
        if !value
            .value_type()
            .fits_value_type_observed(value_type, || work.step())?
        {
            return Err(invalid(
                "constant argument differs from its exact logical type or nullability",
            ));
        }
    }
    let carrier_matches = if argument.constant_value().is_some() {
        // The existing ConstantPool source/representation policy is retained.
        novarocks_scalar_types::arrow_data_types_exact_with_profile_observed::<KernelFailure>(
            argument.array().data_type(),
            value_type.data_type(),
            novarocks_scalar_types::ArrowTypeProfile::Physical,
            || work.step(),
        )?
    } else {
        novarocks_scalar_types::arrow_data_types_exact_with_profile_and_nullability_observed::<
            KernelFailure,
        >(
            value_type.data_type(),
            argument.array().data_type(),
            novarocks_scalar_types::ArrowTypeProfile::Value,
            novarocks_scalar_types::CarrierNullabilityPolicy::Permissive,
            || work.step(),
        )?
    };
    if !carrier_matches {
        return Err(invalid(
            "evaluated argument differs from its exact selected type",
        ));
    }
    work.step()
}

/// Check a carrier and its demanded values where no earlier owner did. Logical
/// identity belongs to the checked call, while encoded SQL NULLs are inspected
/// without materializing a bitmap.
pub fn validate_argument_observed(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    value_type: &FunctionValueType,
    control: &dyn KernelEvaluationControl,
) -> Result<(), KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        check_carrier(argument, selection, value_type, &mut work)?;
        // Shape validation established the Scalar's one physical row. Its
        // immutable value promise is checked once for nonempty demand, not
        // once per logical broadcast result. Other addressing domains retain
        // their original selected-row validation.
        let rows_to_validate = if matches!(argument, EvaluatedArgument::Scalar(_)) {
            usize::from(!selection.is_empty())
        } else {
            selection.len()
        };
        if !value_type.nullable() && may_have_null(argument.array()) {
            for (ordinal, row) in selection.iter().take(rows_to_validate).enumerate() {
                if logical_is_null(
                    argument.array().as_ref(),
                    argument.value_row(ordinal, row),
                    1,
                    &mut work,
                )? {
                    return Err(invalid("non-null argument contains a selected SQL NULL"));
                }
            }
        }
        // The root was decided above. Rows are visited again only for values
        // that the declaration requires below the root.
        if argument.constant_value().is_none()
            && required_value_check(argument.array(), value_type.typed_binding())
                == RequiredValueCheck::Complete
        {
            // Scalar demand broadcasts one immutable physical row. Validate
            // that row once while preserving the kernel's full output demand.
            let rows = selection
                .iter()
                .take(rows_to_validate)
                .enumerate()
                .map(|(ordinal, row)| argument.value_row(ordinal, row));
            novarocks_value_arrays::hydrate::validate_required_rows_in_proven_carrier_observed(
                argument.array(),
                value_type.typed_binding(),
                rows,
                &mut |units| {
                    for _ in 0..units {
                        work.step()?;
                    }
                    Ok(())
                },
            )
            .map_err(|error| match error {
                novarocks_value_arrays::ValueFailure::Caller(error) => error,
                novarocks_value_arrays::ValueFailure::Value(error) => {
                    KernelFailure::from_domain(error)
                }
            })?;
        }
        Ok(())
    })();
    work.finish_result(result)
}

pub use novarocks_value_arrays::hydrate::{RequiredValueCheck, required_value_check};

pub fn required_input_null() -> KernelFailure {
    invalid("non-null argument contains a selected SQL NULL")
}

/// Encoded, union and Null carriers hold logical NULLs that their own validity
/// bitmap does not show. Every other carrier answers from its NULL count.
fn may_have_null(array: &ArrayRef) -> bool {
    matches!(
        array.data_type(),
        DataType::Null
            | DataType::Union(..)
            | DataType::RunEndEncoded(..)
            | DataType::Dictionary(..)
    ) || array.null_count() != 0
}

fn check_top_level(
    array: &ArrayRef,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    if !may_have_null(array) {
        return Ok(());
    }
    for row in selection.iter() {
        if logical_is_null(array.as_ref(), row, 1, work)? {
            return Err(required_input_null());
        }
    }
    Ok(())
}

/// The proven flat input has only a top-level non-null promise.
pub fn validate_non_null_input_observed(
    array: &ArrayRef,
    selection: Selection<'_>,
    control: &dyn KernelEvaluationControl,
) -> Result<(), KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = check_top_level(array, selection, &mut work);
    work.finish_result(result)
}

/// Validate the demanded values of the original root input after its physical
/// carrier was proved. The batch proof is independent of this row selection.
pub fn validate_required_input_rows_observed(
    array: &ArrayRef,
    selection: Selection<'_>,
    ty: &FunctionValueType,
    control: &dyn KernelEvaluationControl,
) -> Result<(), KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        if !ty.nullable() {
            check_top_level(array, selection, &mut work)?;
        }
        if required_value_check(array, ty.typed_binding()) != RequiredValueCheck::Complete {
            return Ok(());
        }
        novarocks_value_arrays::hydrate::validate_required_rows_in_proven_carrier_observed(
            array,
            ty.typed_binding(),
            selection.iter(),
            &mut |units| {
                for _ in 0..units {
                    work.step()?;
                }
                Ok(())
            },
        )
        .map_err(|cause| match cause {
            novarocks_value_arrays::ValueFailure::Caller(cause) => cause,
            novarocks_value_arrays::ValueFailure::Value(cause) => KernelFailure::from_domain(cause),
        })
    })();
    work.finish_result(result)
}

/// Inspect selected SQL NULLs through the original carrier-addressing owner.
/// The expression controller may inspect error placeholders while forming a
/// call mask. This does not authorize passing unresolved errors to a kernel.
/// Each successful bounded row callback is charged in this same work scope;
/// callers flush their outer scope first and do not keep a concurrent counter
/// for the callback's row work. Additional callback traversal needs its own
/// explicit control boundary.
pub fn visit_selected_nulls(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    control: &dyn KernelEvaluationControl,
    mut visit: impl FnMut(usize, usize, bool) -> Result<(), KernelFailure>,
) -> Result<(), KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        if let EvaluatedArgument::SelectedColumn(output) = argument {
            if !output
                .selection()
                .same_rows_observed(selection, || work.step())?
                || output.values().len() != selection.len()
            {
                return Err(invalid(
                    "NULL inspection requires the exact selected carrier",
                ));
            }
        } else {
            argument.validate_shape_observed::<KernelFailure>(selection, || work.step())?;
        }
        for (ordinal, row) in selection.iter().enumerate() {
            let is_null = logical_is_null(
                argument.array().as_ref(),
                argument.value_row(ordinal, row),
                1,
                &mut work,
            )?;
            visit(ordinal, row, is_null)?;
            work.step()?;
        }
        Ok(())
    })();
    work.finish_result(result)
}

/// Observe borrowed logical NULL access without materializing a bitmap.
pub fn inspect_logical_null(
    array: &dyn Array,
    row: usize,
    mut observe: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    crate::logical_null::logical_is_null_observed(array, row, 1, &mut observe).map_err(|error| {
        match error {
            crate::logical_null::NullVisitError::Control(cause) => cause,
            crate::logical_null::NullVisitError::Invalid(source) => {
                KernelFailure::from_domain(source)
            }
        }
    })
}

pub fn logical_is_null(
    array: &dyn Array,
    row: usize,
    depth: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    crate::logical_null::logical_is_null_observed(array, row, depth, &mut || work.step()).map_err(
        |error| match error {
            crate::logical_null::NullVisitError::Control(cause) => cause,
            crate::logical_null::NullVisitError::Invalid(source) => {
                KernelFailure::from_domain(source)
            }
        },
    )
}

/// Validate a complete pure function value type in the caller's existing work
/// scope. Local compilation and runtime share the type grammar and observe
/// the actual nodes and authored bytes.
pub fn validate_type_observed(
    value: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    value
        .logical_type()
        .validate_carrier(value.data_type())
        .map_err(type_failure)?;
    use novarocks_scalar_types::*;
    validate_value_type_structure_with_profile_observed(
        value.data_type(),
        ArrowTypeProfile::CanonicalValue,
        |visit| {
            work.step().map_err(compile_failure)?;
            let mut observe_text = |text: &str| {
                for _ in text.as_bytes().chunks(1024) {
                    work.step().map_err(compile_failure)?;
                }
                Ok::<(), KernelFailure>(())
            };
            match visit {
                ValueTypeVisit::TypeNode(ty) => {
                    if let DataType::Timestamp(_, Some(zone)) = ty {
                        observe_text(zone)?;
                    }
                    validate_arrow_carrier_parameters_observed::<KernelFailure>(ty, || {
                        work.step().map_err(compile_failure)
                    })?;
                }
                ValueTypeVisit::Field(field) => {
                    observe_text(field.name())?;
                    for (key, value) in field.metadata() {
                        observe_text(key)?;
                        observe_text(value)?;
                    }
                }
                ValueTypeVisit::ChildEdge(_) => {}
            }
            Ok(())
        },
    )
}

#[cfg(test)]
mod source_finish_tests {
    use super::*;
    // Only the private checkpoint scope exposes the parser entry and return edges.
    #[test]
    fn a_text_borrow_charges_bytes_once_before_parsing_and_polls_on_return() {
        use std::sync::Mutex;
        struct Trace {
            calls: Mutex<Vec<u32>>,
            stop: Option<usize>,
        }
        impl KernelEvaluationControl for Trace {
            fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
                let mut calls = self.calls.lock().unwrap();
                calls.push(units);
                if self.stop == Some(calls.len()) {
                    return Err(KernelFailure::Cancelled);
                }
                Ok(())
            }
            fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
                unreachable!()
            }
        }
        let input = format!("{}!", "界".repeat(200));
        let expected = [256, 256, 89, 0];
        for stop in [None, Some(1), Some(2), Some(3), Some(4)] {
            let control = Trace {
                calls: Mutex::default(),
                stop,
            };
            let mut work = EvaluationCheckpoints::new(&control);
            let mut entered = false;
            let result = work.parse_text(&input, |text| {
                entered = true;
                crate::datetime_value::parse_trino_date32(text)
            });
            assert_eq!(entered, stop.is_none() || stop == Some(4));
            if stop.is_some() {
                assert_eq!(result, Err(KernelFailure::Cancelled));
                assert_eq!(work.flush(), Err(KernelFailure::Cancelled));
            } else {
                assert_eq!(result, Ok(None));
            }
            assert_eq!(
                *control.calls.lock().unwrap(),
                expected[..stop.unwrap_or(expected.len())]
            );
        }
    }

    #[test]
    fn every_originating_outer_failure_has_no_optional_footer() {
        struct NoFooter;
        impl crate::KernelEvaluationControl for NoFooter {
            fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
                panic!("an originating outer failure must return before its footer")
            }
            fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
                panic!("finish does not wait")
            }
        }
        for cause in [
            KernelFailure::from_domain(crate::math_numeric::MathNumericError::Kernel(
                KernelFailure::Cancelled,
            )),
            KernelFailure::from_domain(crate::math_numeric::MathNumericError::Gather(
                arrow_schema::ArrowError::MemoryError("invalid numeric data".into()),
            )),
            KernelFailure::from_domain(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::SourceModel,
            ),
            invalid("original invariant"),
            internal("original internal failure"),
            KernelFailure::Operational(crate::KernelDiagnostic::new("original operation failure")),
            KernelFailure::InstanceFailed,
        ] {
            let mut work = EvaluationCheckpoints::new(&NoFooter);
            work.step().unwrap();
            assert_eq!(
                work.finish_result::<()>(Err(cause.clone())).unwrap_err(),
                cause
            );
        }
    }
}
