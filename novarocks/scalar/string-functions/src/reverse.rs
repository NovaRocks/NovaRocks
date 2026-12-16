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

use novarocks_functions::{
    FunctionBindingRequest, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, KernelDiagnostic,
    KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        ArgumentControl, CharacterKind, CharacterWidth, FunctionEffectDeclaration,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        ScalarFunctionFacts, ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
        Signature, TypeSpec,
        row::{
            ByteValue, ByteWriter, Bytes, RowFailure, RowFunction, RowKernelFactory, RowResult,
            RowWork, Text, TextValue, TextWriter,
        },
    },
    character_value::{fixed_char_padding, fixed_char_width},
};

pub(super) fn definition() -> Result<ScalarPartialDefinition, FunctionCatalogError> {
    let effects = FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NoRowError,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::Strict,
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    };
    let implementation_id = PureImplementationId::try_new("builtin.scalar/reverse/selected-v1")?;
    let varchar = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("x"));
    let overload = |ty: TypeSpec, implementation| ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature: Signature::new(vec![ty.clone()], ty),
        effects: effects.clone(),
        implementation_id: implementation_id.clone(),
        support_version: "string-reverse-profile-v1",
        result_type: None,
        static_row_error: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(implementation),
    };
    Ok(ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name: "reverse",
            visibility: FunctionVisibility::Public,
            description: "",
        },
        overloads: vec![
            overload(varchar, RowKernelFactory::new(ReverseText)),
            overload(TypeSpec::Binary, RowKernelFactory::new(ReverseBinary)),
        ],
    })
}

struct ReverseText;

impl RowFunction for ReverseText {
    type Inputs = Text;
    type Output = Text;
    type State = Option<usize>;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let width = contract
            .value_argument_types()
            .next()
            .and_then(fixed_char_width);
        if width != fixed_char_width(contract.result_type()) {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "reverse requires the same fixed character width on both sides",
            )));
        }
        Ok(width)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        value: Option<TextValue<'batch, 'row, 'control>>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        reverse_text(|| value.chars(), *width, |ch| writer.append_char(ch))?;
        Ok(RowResult::Value(()))
    }
}

fn reverse_text<I>(
    chars: impl Fn() -> I,
    width: Option<usize>,
    mut append: impl FnMut(char) -> Result<(), KernelFailure>,
) -> Result<(), KernelFailure>
where
    I: DoubleEndedIterator<Item = Result<char, KernelFailure>>,
{
    let (len, padding) = if let Some(width) = width {
        let mut stored = 0;
        let mut leading = 0;
        for ch in chars() {
            if ch? == ' ' && stored == leading {
                leading += 1;
            }
            stored += 1;
        }
        let padding = fixed_char_padding(width, stored)?;
        if stored == leading {
            return Ok(());
        }
        // Storage omits the trailing ASCII spaces that were leading spaces
        // before reversal. The original CHAR padding becomes leading spaces.
        (stored - leading, padding)
    } else {
        (usize::MAX, 0)
    };
    for _ in 0..padding {
        append(' ')?;
    }
    for ch in chars().rev().take(len) {
        append(ch?)?;
    }
    Ok(())
}

struct ReverseBinary;

impl RowFunction for ReverseBinary {
    type Inputs = Bytes;
    type Output = Bytes;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<ByteValue<'batch, 'row, 'control>>,
        writer: &mut ByteWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let mut chunk = [0; 1024];
        let mut len = 0;
        for byte in value.bytes().rev() {
            chunk[len] = byte?;
            len += 1;
            if len == chunk.len() {
                writer.append(&chunk)?;
                len = 0;
            }
        }
        if len != 0 {
            writer.append(&chunk[..len])?;
        }
        Ok(RowResult::Value(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_char_projection_reverses_padding_and_removes_storage_suffix() {
        for (input, width, expected) in [
            ("  é中", 6, "  中é"),
            ("\t中", 3, " 中\t"),
            ("", 5, ""),
            ("  ", 5, ""),
            ("", 0, ""),
        ] {
            let mut actual = String::new();
            reverse_text(
                || input.chars().map(Ok),
                Some(width),
                |ch| {
                    actual.push(ch);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected);
        }
    }
}
