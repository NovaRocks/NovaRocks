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

use super::{ChildTyping, TypingError};
use novarocks_functions::{
    FunctionBindingError,
    authoring::{ScalarCallDiagnostic, diagnose_unmatched_scalar},
};

/// Project existing unavailable declarations after actual catalogue selection.
pub(super) fn selection_error(
    name: &str,
    children: &[ChildTyping],
    error: FunctionBindingError,
) -> TypingError {
    if error == FunctionBindingError::UnknownFunction
        && novarocks_functions::builtin::intrinsic::builtin_disposition(name)
            == Some(novarocks_functions::builtin::intrinsic::BuiltinDisposition::LoweredOnly)
    {
        return TypingError::Unsupported(format!(
            "builtin function `{name}` has no admitted selected scalar implementation"
        ));
    }
    if !matches!(
        error,
        FunctionBindingError::UnknownFunction | FunctionBindingError::NoMatchingOverload
    ) {
        return error.into();
    }
    let arguments = children
        .iter()
        .map(|child| child.value_type.value_type().kind());
    match diagnose_unmatched_scalar(name, arguments) {
        Some(ScalarCallDiagnostic::Binding(error)) => error.into(),
        Some(ScalarCallDiagnostic::TypeMismatch(message)) => TypingError::TypeMismatch(message),
        None => error.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::typing::ChildForm;
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::{CompileControlError, FunctionValueType};

    #[test]
    fn unavailable_shape_does_not_replace_other_selection_errors() {
        let child = ChildTyping {
            value_type: FunctionValueType::new(DataType::Utf8, false),
            constant: None,
            form: ChildForm::Other,
        };
        let children = [child.clone(), child];
        for error in [
            FunctionBindingError::HiddenFunction,
            FunctionBindingError::InvalidBinding("selected binding".into()),
        ] {
            assert!(matches!(
                selection_error("format", &children, error.clone()),
                TypingError::Binding(actual) if actual == error
            ));
        }
        assert!(matches!(
            selection_error(
                "format",
                &children,
                FunctionBindingError::Control(CompileControlError::Cancelled)
            ),
            TypingError::Control(CompileControlError::Cancelled)
        ));
    }
}
