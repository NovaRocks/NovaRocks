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

//! Coordinator-owned UPDATE and MERGE application use cases.

use crate::dml::error::DmlError;
use crate::execution::mutation::{OwnedMutationStatement, RowMutationTarget};
use crate::execution::mutation_flow::{
    PreparedMergeAction, PreparedMergeClause, PreparedMergeNotMatchedAction,
    PreparedMergeStatement, PreparedMutationAssignment, PreparedUpdateStatement,
};
use novarocks_query::sql::dml_admission::DmlAdmissionError;
use novarocks_sql_parser::{
    Span,
    ast::{self, TrinoMerge, TrinoMergeCase, TrinoUpdate},
};

fn merge_admit_error(source: &str, span: Span, message: &'static str) -> DmlError {
    DmlError::admit(DmlAdmissionError::MergeUnsupportedForm.to_user_error(source, span, message))
}

pub fn prepare_trino_update_shape(
    statement: TrinoUpdate,
    source: &str,
) -> Result<OwnedMutationStatement, DmlError> {
    if statement.table.query_period.is_some() {
        return Err(DmlError::admit(
            DmlAdmissionError::UpdateUnsupportedForm.to_user_error(
                source,
                statement.table.span,
                "UPDATE target cannot select a historical table snapshot",
            ),
        ));
    }
    if statement.assignments.is_empty() {
        return Err(DmlError::executor(
            "UPDATE requires at least one assignment".to_owned(),
        ));
    }
    Ok(OwnedMutationStatement::Update(Box::new(
        PreparedUpdateStatement {
            table: RowMutationTarget::from_trino(statement.table.name, statement.table.branch),
            alias: None,
            assignments: statement
                .assignments
                .into_iter()
                .map(|assignment| PreparedMutationAssignment {
                    column: assignment.name.value,
                    column_span: assignment.name.span,
                    value: assignment.value,
                })
                .collect(),
            source: None,
            selection: statement.predicate,
        },
    )))
}

pub fn prepare_trino_merge_shape(
    statement: TrinoMerge,
    source: &str,
) -> Result<OwnedMutationStatement, DmlError> {
    let unsupported_shape = || {
        merge_admit_error(
            source,
            statement.span,
            "MERGE form is not supported by the current coordinator capability",
        )
    };
    let (target, target_alias) =
        merge_relation_base(statement.target).ok_or_else(unsupported_shape)?;
    let ast::Relation::Table(target) = target else {
        return Err(unsupported_shape());
    };
    if target.query_period.is_some() {
        return Err(unsupported_shape());
    }
    if statement.cases.is_empty() {
        return Err(merge_admit_error(
            source,
            statement.span,
            "MERGE requires at least one WHEN clause",
        ));
    }
    let mut clauses = Vec::with_capacity(statement.cases.len());
    for case in statement.cases {
        let span = case.span();
        match case {
            TrinoMergeCase::Update {
                condition,
                assignments,
                ..
            } => {
                if assignments.is_empty() {
                    return Err(DmlError::executor(
                        "MERGE WHEN MATCHED UPDATE requires at least one assignment".to_owned(),
                    ));
                }
                clauses.push(PreparedMergeClause {
                    span,
                    predicate: condition,
                    action: PreparedMergeAction::Update {
                        assignments: assignments
                            .into_iter()
                            .map(|assignment| PreparedMutationAssignment {
                                column: assignment.target.value,
                                column_span: assignment.target.span,
                                value: assignment.value,
                            })
                            .collect(),
                    },
                });
            }
            TrinoMergeCase::Delete { condition, .. } => {
                clauses.push(PreparedMergeClause {
                    span,
                    predicate: condition,
                    action: PreparedMergeAction::Delete,
                });
            }
            TrinoMergeCase::Insert {
                condition,
                columns,
                values,
                ..
            } => {
                if !columns.is_empty() && columns.len() != values.len() {
                    return Err(merge_admit_error(
                        source,
                        span,
                        "MERGE INSERT column and value counts differ",
                    ));
                }
                clauses.push(PreparedMergeClause {
                    span,
                    predicate: condition,
                    action: PreparedMergeAction::Insert(PreparedMergeNotMatchedAction {
                        columns: columns.into_iter().map(|column| column.value).collect(),
                        values: values.into_inner(),
                    }),
                });
            }
        }
    }
    let target = target.into_inner();
    Ok(OwnedMutationStatement::Merge(Box::new(
        PreparedMergeStatement {
            table: RowMutationTarget::from_trino(target.name, target.branch),
            target_alias,
            source: statement.source,
            on: statement.predicate,
            clauses,
        },
    )))
}

fn merge_relation_base(relation: ast::Relation) -> Option<(ast::Relation, Option<ast::Ident>)> {
    match relation {
        ast::Relation::Aliased(alias) => {
            let alias = alias.into_inner();
            if alias.column_names.is_some() {
                return None;
            }
            Some((alias.relation.into_inner(), Some(alias.alias)))
        }
        relation => Some((relation, None)),
    }
}

#[cfg(test)]
mod trino_tests {
    use super::*;
    use novarocks_sql_parser::{ast::TrinoStatement, parser};

    #[test]
    fn trino_update_keeps_authored_assignment_order_and_explicit_branch() {
        let sql = r#"UPDATE c.s.tag_named@"dev branch" SET "other" = 4, id = 7 WHERE id = 9"#;
        let TrinoStatement::Update(update) = parser::parse_statement(sql).unwrap() else {
            panic!("expected UPDATE");
        };
        let OwnedMutationStatement::Update(update) =
            prepare_trino_update_shape(update, sql).unwrap()
        else {
            panic!("expected prepared UPDATE");
        };
        let (name, reference) = update.table.table_and_reference().unwrap();
        assert_eq!(name.parts, ["c", "s", "tag_named"]);
        assert_eq!(reference, "dev branch");
        assert_eq!(update.assignments.len(), 2);
        let (first, second) = (&update.assignments[0], &update.assignments[1]);
        assert_eq!((&*first.column, &*second.column), ("other", "id"));
        assert_eq!(
            &sql[first.column_span.start()..first.column_span.end()],
            "\"other\""
        );
        let span = second.value.span();
        assert_eq!(&sql[span.start()..span.end()], "7");
        let span = update.selection.unwrap().span();
        assert_eq!(&sql[span.start()..span.end()], "id = 9");
    }
}
