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

use super::*;
use json_value::{Input, Scalar};

pub(super) struct ParseText(pub JsonFunction);

impl RowFunction for ParseText {
    type Inputs = JsonText;
    type Output = Json;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch str>,
        writer: &mut JsonWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut guard = work.json()?;
        let reason = if self.0 == JsonFunction::Parse {
            kernel_reason::INVALID_FUNCTION_ARGUMENT
        } else {
            kernel_reason::JSON_INPUT_CONVERSION_ERROR
        };
        finish_read(
            json_value::parse(required(value)?, &mut guard),
            reason,
            self.0.null_on_error(),
            writer,
        )
    }
}

pub(super) struct Format;

impl RowFunction for Format {
    type Inputs = Json;
    type Output = Text;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch [u8]>,
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut guard = work.json()?;
        let text = json_value::format(required(value)?, &mut guard).map_err(format_failure)?;
        writer.append(&text)?;
        Ok(RowResult::Value(()))
    }
}

pub(super) struct ScalarInput;

impl RowFunction for ScalarInput {
    type Inputs = JsonScalar;
    type Output = Json;
    type State = Option<usize>;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let ty = contract
            .value_argument_types()
            .next()
            .ok_or_else(|| internal("missing JSON scalar type"))?;
        Ok(match ty.value_type().kind() {
            ValueKind::BoundedCharacter(character) if character.kind() == CharacterKind::Char => {
                Some(character.length() as usize)
            }
            _ => None,
        })
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        value: Option<JsonScalarValue<'batch>>,
        writer: &mut JsonWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut guard = work.json()?;
        let result = match (required(value)?, width) {
            (JsonScalarValue::Number(value), _) => json_value::encode_sql_number(value, &mut guard),
            (JsonScalarValue::Scalar(Scalar::String(text)), Some(width)) => {
                encode_char(text, *width, &mut guard)
            }
            (JsonScalarValue::Scalar(value), _) => {
                json_value::encode(Input::Scalar(value), &mut guard)
            }
        }
        .map_err(format_failure)?;
        writer.append(&result)?;
        Ok(RowResult::Value(()))
    }
}

fn encode_char(text: &str, width: usize, work: &mut impl JsonWork) -> Result<Vec<u8>, JsonError> {
    let mut spaces = width;
    for _ in text.chars() {
        work.step()?;
        spaces = spaces
            .checked_sub(1)
            .ok_or_else(|| internal("CHAR input exceeds its declared width"))?;
    }
    if spaces == 0 {
        return json_value::encode(Input::Scalar(Scalar::String(text)), work);
    }
    let bytes = text
        .len()
        .checked_add(spaces)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let _grant = work.reserve(bytes)?;
    let mut padded = String::new();
    padded
        .try_reserve_exact(bytes)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    for ch in text.chars().chain(std::iter::repeat_n(' ', spaces)) {
        work.step()?;
        padded.push(ch);
    }
    json_value::encode(Input::Scalar(Scalar::String(&padded)), work)
}
