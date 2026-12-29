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

//! One original statement at a time, for either engine.
//!
//! Positions are assigned from the script before anything is left out, so a
//! statement keeps its ordinal on both engines even when one of them submits
//! different text or nothing at all.

use crate::execution_plan::Engine;
use crate::types::TrinoErrorExpectation;
use anyhow::Result;
use novarocks_sql_parser::ast::{ObjectName, TrinoStatement};
use novarocks_sql_parser::parser::parse_statement;
use serde::Serialize;

/// Whether a statement can leave the session or stored data different.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Effect {
    ReadOnly,
    ChangesState,
}

impl Effect {
    /// Only kinds known to read are read-only. Text that does not parse and a
    /// prepared statement whose body is unknown here may change anything.
    pub(crate) fn of(statement: &str) -> Self {
        parse_statement(statement).map_or(Self::ChangesState, |parsed| Self::of_parsed(&parsed))
    }

    fn of_parsed(statement: &TrinoStatement) -> Self {
        use TrinoStatement::*;
        match statement {
            Query(_) | ShowGrants(_) | ShowRoles(_) | ShowRoleGrants(_) | ShowTables(_)
            | ShowSchemas(_) | ShowCatalogs(_) | ShowColumns(_) | ShowFunctions(_)
            | ShowSession(_) | ShowBranches(_) | ShowCreate(_) | ShowStats(_)
            | DescribeInput(_) | DescribeOutput(_) | Explain(_) => Self::ReadOnly,
            ExplainAnalyze(value) => Self::of_parsed(&value.statement),
            _ => Self::ChangesState,
        }
    }
}

/// One NovaRocks-only session setting the reference never receives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Omission {
    pub property: String,
    pub form: OmittedForm,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum OmittedForm {
    SessionHeader,
    SetSession,
    ResetSession,
    WithSession,
}

/// One original statement prepared for one engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ReplayStatement {
    pub ordinal: usize,
    pub original: String,
    pub effect: Effect,
    /// The text to submit, or none when only omitted settings remain.
    pub submit: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub omissions: Vec<Omission>,
}

/// Frames a step once and prepares each statement for `engine`.
pub(crate) fn prepare_step(
    engine: Engine,
    sql: &str,
    expected_error: Option<&TrinoErrorExpectation>,
) -> Result<Vec<ReplayStatement>> {
    Ok(super::split_trino_step_sql(sql, expected_error)?
        .into_iter()
        .enumerate()
        .map(|(ordinal, original)| {
            let (submit, omissions) = match engine {
                Engine::NovaRocks => (Some(original.clone()), Vec::new()),
                Engine::Trino => for_reference(&original),
            };
            ReplayStatement {
                ordinal,
                effect: Effect::of(&original),
                original,
                submit,
                omissions,
            }
        })
        .collect())
}

fn is_novarocks_property(name: &ObjectName) -> bool {
    matches!(name.parts.as_slice(), [part] if is_novarocks_name(&part.value))
}

fn is_novarocks_name(name: &str) -> bool {
    name.get(..10)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("novarocks_"))
}

/// Leaves out settings only NovaRocks defines and keeps every other byte.
///
/// Edits follow the source positions of the parsed statement, never its text,
/// so a name inside a literal, a comment or dynamic SQL is untouched. A form
/// that cannot be separated is submitted as written and its refusal reported.
fn for_reference(original: &str) -> (Option<String>, Vec<Omission>) {
    let unchanged = || (Some(original.to_owned()), Vec::new());
    let omitted = |name: &ObjectName, form| Omission {
        property: name.parts[0].value.clone(),
        form,
    };
    let Ok(parsed) = parse_statement(original) else {
        return unchanged();
    };
    let mut statement = &parsed;
    let query = loop {
        match statement {
            TrinoStatement::SetSession(value) if is_novarocks_property(&value.name) => {
                return (None, vec![omitted(&value.name, OmittedForm::SetSession)]);
            }
            TrinoStatement::ResetSession(value) if is_novarocks_property(&value.name) => {
                return (None, vec![omitted(&value.name, OmittedForm::ResetSession)]);
            }
            TrinoStatement::Explain(value) => statement = &value.statement,
            TrinoStatement::ExplainAnalyze(value) => statement = &value.statement,
            TrinoStatement::Query(query) => break query,
            _ => return unchanged(),
        }
    };
    let properties = &query.session_properties;
    let omissions = properties
        .iter()
        .filter(|property| is_novarocks_property(&property.name))
        .map(|property| omitted(&property.name, OmittedForm::WithSession))
        .collect::<Vec<_>>();
    if omissions.is_empty() {
        return unchanged();
    }
    let kept = properties
        .iter()
        .filter(|property| !is_novarocks_property(&property.name))
        .map(|property| &original[property.span.start()..property.span.end()])
        .collect::<Vec<_>>();
    let end = properties[properties.len() - 1].span.end();
    let submit = if kept.is_empty() {
        format!(
            "{}{}",
            &original[..query.span.start()],
            original[end..].trim_start()
        )
    } else {
        format!(
            "{}{}{}",
            &original[..properties[0].span.start()],
            kept.join(", "),
            &original[end..]
        )
    };
    (Some(submit), omissions)
}

/// Removes NovaRocks-only properties the runner would send as session headers.
pub(crate) fn align_reference_session(
    session: &mut novarocks_test_trino_client::ClientSession,
) -> Vec<Omission> {
    let names = session
        .properties
        .keys()
        .filter(|name| is_novarocks_name(name))
        .cloned()
        .collect::<Vec<_>>();
    names
        .into_iter()
        .map(|property| {
            session.properties.remove(&property);
            Omission {
                property,
                form: OmittedForm::SessionHeader,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
