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

//! Bind the legacy path conversion before evaluating its consumer.
use super::*;
use novarocks_functions::authoring::{CharacterKind, ValueKind};
use novarocks_functions::{
    DataFailureReason,
    authoring::row::{BorrowedText, JsonPath, kernel_reason},
    legacy_json_path::Path,
};

pub(super) fn factory(safe: bool) -> RowKernelFactory {
    RowKernelFactory::new(Convert(safe))
}

struct Convert(bool);
impl RowFunction for Convert {
    type Inputs = BorrowedText;
    type Output = JsonPath;
    type State = Option<usize>;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let ty = contract.value_argument_types().next().ok_or_else(invalid)?;
        Ok(match ty.value_type().kind() {
            ValueKind::BoundedCharacter(c) if c.kind() == CharacterKind::Char => {
                Some(c.length() as usize)
            }
            _ => None,
        })
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        input: Option<&'batch str>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(text) = input else {
            return Ok(RowResult::Null);
        };
        // Any padding introduces an illegal trailing space after the last step.
        let mut path = Path::parse(text, || work.charge(1))?;
        if let Some(width) = width {
            let mut count = 0;
            for _ in text.chars() {
                work.charge(1)?;
                count += 1;
            }
            if count < *width {
                path = None;
            }
        }
        let Some(path) = path else {
            if self.0 {
                return Ok(RowResult::Null);
            }
            let text =
                &text[..text.floor_char_boundary(novarocks_functions::MAX_ROW_ERROR_MESSAGE_BYTES)];
            return Err(work.diagnostic(
                DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT),
                format_args!("Invalid JSON path: '{text}'"),
            ));
        };
        writer.append(path)?;
        Ok(RowResult::Value(()))
    }
}
