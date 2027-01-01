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

use novarocks_sql_parser::ast;

/// The parser gives these their own syntax when they stand alone. No function
/// has such a name, so a qualified call finds nothing.
const CONTROL_FORMS: [&str; 5] = ["if", "nullif", "coalesce", "try", "format"];

/// The function of `f` or `system.builtin.f`. Other prefixes name nothing.
pub(super) fn builtin_part(name: &ast::ObjectName) -> Option<&ast::Ident> {
    match name.parts.as_slice() {
        [function] => Some(function),
        [catalog, schema, function]
            if catalog.value.eq_ignore_ascii_case("system")
                && schema.value.eq_ignore_ascii_case("builtin") =>
        {
            Some(function)
        }
        _ => None,
    }
}

/// The catalogue key of a called function. Quotes and case do not matter.
/// `None` means that the call names no function that a user can reach.
pub fn lookup_name(name: &ast::ObjectName) -> Option<String> {
    let function = builtin_part(name)?.value.to_ascii_lowercase();
    // The analyzer calls `$` names itself, for example for OVERLAY.
    let internal = function.starts_with('$');
    let control = name.parts.len() > 1 && CONTROL_FORMS.contains(&function.as_str());
    (!internal && !control).then_some(function)
}

/// Whether the name is the unquoted keyword `form`. Quotes make the same word
/// an ordinary function name.
pub(super) fn is_syntax_form(name: &ast::ObjectName, form: &str) -> bool {
    matches!(name.parts.as_slice(), [part] if !part.quoted && part.value.eq_ignore_ascii_case(form))
}
