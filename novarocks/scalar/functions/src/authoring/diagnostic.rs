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

//! Typed diagnostics for unavailable SQL shapes. These signatures never enter selection.

use super::{CharacterKind, CharacterWidth, Signature, TypeSpec, scalar_overload_id};
use crate::FunctionBindingError;
use arrow_schema::DataType;
use novarocks_scalar_types::{ValueKind, trino_can_coerce_scalar};

/// The diagnostic to report when a recognized SQL shape has no implementation.
#[derive(Debug, Eq, PartialEq)]
pub enum ScalarCallDiagnostic {
    Binding(FunctionBindingError),
    TypeMismatch(String),
}

fn varchar(width: &'static str) -> TypeSpec {
    TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument(width))
}

/// Call only after an unknown name or a failed overload match. A missing
/// diagnostic keeps the original selection failure, including for invalid trim calls.
pub fn diagnose_unmatched_scalar<'a>(
    name: &str,
    diagnostic: Option<&crate::NameDiagnostic>,
    mut arguments: impl ExactSizeIterator<Item = &'a ValueKind>,
) -> Option<ScalarCallDiagnostic> {
    let no_match = ScalarCallDiagnostic::Binding(FunctionBindingError::NoMatchingOverload);
    let signature = match (name, arguments.len()) {
        ("format", 2..) => {
            let actual = arguments.next()?;
            let is_varchar = matches!(actual, ValueKind::String)
                || matches!(actual, ValueKind::BoundedCharacter(c)
                    if c.kind() == CharacterKind::Varchar);
            if !is_varchar {
                return Some(ScalarCallDiagnostic::TypeMismatch(format!(
                    "Type of first argument to format() must be VARCHAR (actual: {actual:?})"
                )));
            }
            let crate::NameDiagnostic::UnavailableSignature(id) = diagnostic? else {
                return None;
            };
            return Some(ScalarCallDiagnostic::Binding(
                FunctionBindingError::UnavailableImplementation(id.clone()),
            ));
        }
        ("$overlay", arity @ (3 | 4)) => {
            let bigint = ValueKind::Scalar(DataType::Int64);
            if !arguments.enumerate().all(|(i, kind)| {
                trino_can_coerce_scalar(kind, if i < 2 { &ValueKind::String } else { &bigint })
            }) {
                return Some(no_match);
            }
            let mut inputs = vec![varchar("x"), varchar("y"), TypeSpec::Int64];
            if arity == 4 {
                inputs.push(TypeSpec::Int64);
            }
            Signature::new(
                inputs,
                TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Sum("x", "y")),
            )
        }
        ("trim" | "ltrim" | "rtrim", 2) => {
            let source = arguments.next()?;
            let characters = arguments.next()?;
            if !trino_can_coerce_scalar(source, &ValueKind::String)
                || !trino_can_coerce_scalar(characters, &ValueKind::String)
            {
                return None;
            }
            let kind = match source {
                ValueKind::BoundedCharacter(c) if c.kind() == CharacterKind::Char => {
                    CharacterKind::Char
                }
                _ => CharacterKind::Varchar,
            };
            Signature::new(
                vec![
                    TypeSpec::Character(kind, CharacterWidth::Argument("x")),
                    TypeSpec::Utf8,
                ],
                varchar("x"),
            )
        }
        ("format" | "$overlay", _) => return Some(no_match),
        _ => return None,
    };
    let id = scalar_overload_id(name, &signature.canonical())
        .expect("valid static unavailable scalar signature");
    Some(ScalarCallDiagnostic::Binding(
        FunctionBindingError::UnavailableImplementation(id),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_identify_the_canonical_signature_of_each_unavailable_shape() {
        use novarocks_scalar_types::CharacterType;

        let text = ValueKind::String;
        let fixed =
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, 4).unwrap());
        let number = ValueKind::Scalar(DataType::Int32);
        let check = |name: &str, args: &[&ValueKind], canonical: &str| {
            let id = scalar_overload_id(name, canonical).unwrap();
            assert_eq!(
                diagnose_unmatched_scalar(name, None, args.iter().copied()),
                Some(ScalarCallDiagnostic::Binding(
                    FunctionBindingError::UnavailableImplementation(id)
                ))
            );
        };
        for name in ["trim", "ltrim", "rtrim"] {
            check(name, &[&text, &text], "(varchar(x),utf8)->varchar(x)");
            check(name, &[&fixed, &text], "(char(x),utf8)->varchar(x)");
        }
        check(
            "$overlay",
            &[&text, &text, &number],
            "(varchar(x),varchar(y),i64)->varchar(x+y)",
        );
        check(
            "$overlay",
            &[&text, &text, &number, &number],
            "(varchar(x),varchar(y),i64,i64)->varchar(x+y)",
        );
        assert_eq!(
            diagnose_unmatched_scalar("format", None, [&text, &number].into_iter()),
            None
        );
    }

    #[test]
    fn wrong_arity_keeps_the_original_mismatch_policy() {
        let text = ValueKind::String;
        for (name, arity) in [
            ("format", 0),
            ("format", 1),
            ("$overlay", 2),
            ("$overlay", 5),
        ] {
            assert_eq!(
                diagnose_unmatched_scalar(name, None, std::iter::repeat_n(&text, arity)),
                Some(ScalarCallDiagnostic::Binding(
                    FunctionBindingError::NoMatchingOverload
                ))
            );
        }
        for name in ["trim", "ltrim", "rtrim", "upper"] {
            assert_eq!(
                diagnose_unmatched_scalar(name, None, [&text].into_iter()),
                None
            );
            assert_eq!(
                diagnose_unmatched_scalar(name, None, [&text; 3].into_iter()),
                None
            );
        }
    }
}
