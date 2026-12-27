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

use super::{EXPANSIONS, Expansion};
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_scalar_types::FunctionKind;

/// Public metadata only. SQL expansions have no installed overload ID.
#[derive(Clone, Copy)]
pub struct StatementFunction<'a> {
    pub name: &'a str,
    pub kind: FunctionKind,
    pub return_type: &'a str,
    pub argument_types: &'a str,
    pub deterministic: bool,
    pub description: &'a str,
}

impl Expansion {
    fn signature(self) -> StatementFunction<'static> {
        let argument_types = match self {
            Self::ExcludeColumns => "unknown, unknown",
        };
        StatementFunction {
            name: self.name(),
            kind: FunctionKind::Table,
            return_type: "unknown",
            argument_types,
            deterministic: false,
            description: "",
        }
    }
}

/// The sealed catalogue owns its own visibility and overload checks. At
/// composition time check for collisions with system.builtin SQL expansions.
pub struct StatementFunctions<'a>(&'a PureEngineFunctionCatalog);

impl<'a> StatementFunctions<'a> {
    pub fn try_new(catalog: &'a PureEngineFunctionCatalog) -> Result<Self, &'static str> {
        for (index, entry) in EXPANSIONS.iter().enumerate() {
            let sql = entry.signature();
            let conflicts = |kind: FunctionKind, name: &str, arguments: &str| {
                kind == sql.kind
                    && name.eq_ignore_ascii_case(sql.name)
                    && arguments.eq_ignore_ascii_case(sql.argument_types)
            };
            if catalog
                .public_function_overloads()
                .any(|item| conflicts(item.kind, item.name, item.argument_types))
                || EXPANSIONS[..index].iter().any(|other| {
                    let item = other.signature();
                    conflicts(item.kind, item.name, item.argument_types)
                })
            {
                return Err("Duplicate SQL table function signature in system.builtin");
            }
        }
        Ok(Self(catalog))
    }

    pub fn overloads(&self) -> impl Iterator<Item = StatementFunction<'a>> {
        self.0
            .public_function_overloads()
            .map(|entry| StatementFunction {
                name: entry.name,
                kind: entry.kind,
                return_type: entry.return_type,
                argument_types: entry.argument_types,
                deterministic: entry.deterministic,
                description: entry.description,
            })
            .chain(EXPANSIONS.iter().map(|entry| entry.signature()))
    }
}
