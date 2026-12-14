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

use std::sync::Arc;

use arrow_array::{ArrayRef, builder::StringBuilder};
use arrow_schema::DataType;

use super::string_case::{observe_view_work, view_write_failure};
use crate::selected_copy::ByteViewOutputCharge;
use crate::{
    FunctionArgumentType, KernelEvaluationControl, KernelFailure, ScalarCallInput, SelectedValues,
    aggregate_scalar::checked_utf8_output_offset, kernel_control::invalid,
    kernel_input::EvaluationCheckpoints,
};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

pub(super) fn evaluate<'a>(
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let [FunctionArgumentType::Value(value)] = input.contract().selected().argument_types.as_ref()
    else {
        return Err(invalid("typeof requires one declared value argument"));
    };
    let selection = input.selection();
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        let mut name = String::new();
        crate::signature::write_type_name(value.value_type(), &mut name, || work.step())?;
        let target = input.contract().result_type().data_type();
        let output: ArrayRef = match target {
            DataType::Utf8 => {
                let bytes = name
                    .len()
                    .checked_mul(selection.len())
                    .ok_or(KernelFailure::ResourceExhausted)?;
                checked_utf8_output_offset(0, bytes)?;
                work.flush()?;
                let mut values = StringBuilder::with_capacity(selection.len(), bytes);
                for _ in selection.iter() {
                    work.step()?;
                    values.append_value(&name);
                }
                work.flush()?;
                Arc::new(values.finish())
            }
            DataType::Utf8View => {
                let charge = ByteViewOutputCharge::new(host)?;
                let mut values = ValueBuilder::new(ByteLayout::Utf8View);
                for _ in selection.iter() {
                    work.step()?;
                    values
                        .append_str(&name, &mut |layout| charge.grow(layout), &mut |units| {
                            observe_view_work(&mut work, units)
                        })
                        .map_err(view_write_failure)?;
                }
                charge.finish(values, &mut work)?
            }
            _ => return Err(invalid("typeof has an unexpected result carrier")),
        };
        SelectedValues::try_new_observed(selection, target, output, Box::default(), || work.step())
    })();
    work.finish_result(result)
}
