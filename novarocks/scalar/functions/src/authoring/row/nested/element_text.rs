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

//! Borrow or convert one reachable element. The consumer runs while the
//! original conversion workspace is still reserved.
use super::NestedValue;
use crate::{
    DataFailureReason, EvaluatedArgument, KernelFailure,
    authoring::row::{RowFailure, Text},
    cast::{CastRowResult, varchar_row_temporary_extent},
    element_text::ElementCast,
    json_sql_selected::{RowFailure as JsonFailure, RowWork as JsonWork},
    kernel_control::invalid,
    kernel_input::EvaluationCheckpoints,
    value_conversion_temporal::TEMPORAL_CAST_TEXT_SCRATCH,
};

impl NestedValue<'_, '_> {
    /// None is a successful SQL NULL. A failed conversion never calls emit.
    pub fn with_text<T>(
        &self,
        emit: impl FnOnce(&str) -> Result<T, KernelFailure>,
    ) -> Result<Option<T>, RowFailure> {
        let work = self.work;
        let cast = work
            .operations()?
            .text
            .as_ref()
            .ok_or_else(|| invalid("missing nested text operation"))?;
        if self.is_null() {
            return Ok(None);
        }
        let child = self.column.array;
        let item = self.position;
        let argument = EvaluatedArgument::Column(child);
        work.checkpoints.borrow_mut().flush()?;
        let control = work.checkpoints.borrow().control();
        let owned;
        let charge;
        let _reservation;
        let part = match cast {
            ElementCast::Varchar => {
                let text = self
                    .read::<Text>()?
                    .ok_or_else(|| invalid("present string element has no text"))?;
                text.borrowed()?
            }
            ElementCast::SelectedVarchar(recipe) => {
                charge = work.json_charge()?;
                // The writer reports its own work when called. Do not hold
                // the writer's checkpoint borrow across the consumer.
                let mut steps = EvaluationCheckpoints::new(control);
                let result = recipe.with_element_text(
                    argument,
                    item,
                    &mut JsonWork::new(&mut steps, &charge),
                    emit,
                );
                return match result {
                    Ok(text) => Ok(steps.finish_result(Ok(text))?),
                    Err(JsonFailure::Outer(cause)) => Err(cause.into()),
                    Err(JsonFailure::Data { reason, message }) => {
                        steps.finish_result(Ok(()))?;
                        Err(work.diagnostic(
                            DataFailureReason::Domain(reason),
                            format_args!("{message}"),
                        ))
                    }
                };
            }
            ElementCast::Temporal { cast, nullable } => {
                charge = work.json_charge()?;
                _reservation = charge.reserve_operation(TEMPORAL_CAST_TEXT_SCRATCH)?;
                owned = match cast.evaluate(
                    child.as_ref(),
                    item,
                    *nullable,
                    &mut work.checkpoints.borrow_mut(),
                )? {
                    Some(text) => text,
                    None => return Ok(None),
                };
                owned.as_str()
            }
            ElementCast::Standard(recipe) => {
                charge = work.json_charge()?;
                _reservation =
                    charge.reserve_operation(varchar_row_temporary_extent(child, item)?)?;
                owned = match recipe.evaluate_row(argument, 0, item, control)? {
                    CastRowResult::Text(text) => text,
                    CastRowResult::Null => return Ok(None),
                    CastRowResult::RowError(error) => return Err(RowFailure::Data(error)),
                    _ => {
                        return Err(invalid("element conversion returned a non-text result").into());
                    }
                };
                owned.as_str()
            }
        };
        Ok(Some(emit(part)?))
    }
}
