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

use crate::fixtures::{session, table_free_request, without_builtins};
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{
    SqlCompileControl, SqlCompileError, SqlCompileProgress, SqlCompileProgressError, SqlCompiler,
};

fn compile(text: &str) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let control = SqlCompileControl::unbounded();
    let request = table_free_request(
        without_builtins(),
        text,
        session(Default::default(), true),
        &control,
    );
    SqlCompiler::start(request.try_into_completion()?, &control)
}

#[test]
fn exclude_columns_expands_without_a_worker_function() {
    for text in [
        "SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a,2 b), DESCRIPTOR(a)))",
        "SELECT x FROM TABLE(system.builtin.exclude_columns(columns => DESCRIPTOR(a), \"INPUT\" => TABLE(SELECT 1,2,3) t(a,b,A))) s(x)",
        "WITH src AS (SELECT 1 a, 2 b) SELECT b FROM TABLE(exclude_columns(TABLE(src), DESCRIPTOR(a,a)))",
        "SELECT x,y FROM TABLE(exclude_columns(TABLE(SELECT 1 a,2 b,3 b), DESCRIPTOR(a))) t(x,y)",
        "SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1,2 a), DESCRIPTOR(a)))",
    ] {
        compile(text)
            .unwrap_or_else(|e| panic!("{text}: {e:?}"))
            .into_complete()
            .unwrap();
    }
}

#[test]
fn exclude_columns_reports_argument_and_layout_errors() {
    use AnalyzeErrorKind::*;
    for (args, kind, message) in [
        ("", MissingArgument, "INPUT"),
        ("TABLE(SELECT 1 a)", MissingArgument, "COLUMNS"),
        ("columns => DESCRIPTOR(a)", MissingArgument, "INPUT"),
        (
            "columns => 1",
            InvalidFunctionArgument,
            "Expected descriptor",
        ),
        ("1", InvalidFunctionArgument, "Expected table"),
        (
            "TABLE(SELECT 1 a), columns => DESCRIPTOR(a)",
            InvalidArgument,
            "by name",
        ),
        ("1,2,3", InvalidArgument, "Too many"),
        (
            "input => TABLE(SELECT 1 a), input => 1",
            InvalidFunctionArgument,
            "Duplicate",
        ),
        (
            "\"input\" => TABLE(SELECT 1 a)",
            InvalidFunctionArgument,
            "Unexpected",
        ),
        (
            "sequence(1), DESCRIPTOR(a)",
            UnsupportedExpression,
            "Table functions",
        ),
        (
            "TABLE(SELECT 1 a), DESCRIPTOR()",
            InvalidFunctionArgument,
            "formatted",
        ),
        (
            "TABLE(SELECT 1 a), CAST(NULL AS DESCRIPTOR)",
            InvalidFunctionArgument,
            "is null",
        ),
        (
            "TABLE(SELECT 1 a), DESCRIPTOR(a BIGINT)",
            InvalidFunctionArgument,
            "contains types",
        ),
        (
            "TABLE(SELECT 1 a), DESCRIPTOR(a nosuchtype)",
            TypeMismatch,
            "nosuchtype",
        ),
        (
            "TABLE(SELECT 1 a), DESCRIPTOR(a)",
            InvalidFunctionArgument,
            "All columns",
        ),
        (
            "TABLE(SELECT 1 a), DESCRIPTOR(foo,bar)",
            InvalidFunctionArgument,
            "[bar, foo]",
        ),
        (
            "TABLE(SELECT 1,2 a), DESCRIPTOR(_col0)",
            InvalidFunctionArgument,
            "_col0",
        ),
        (
            "TABLE(SELECT 1 a) PARTITION BY a, DESCRIPTOR(a)",
            InvalidFunctionArgument,
            "Partitioning",
        ),
        (
            "TABLE(SELECT 1 a) ORDER BY a, DESCRIPTOR(a)",
            InvalidFunctionArgument,
            "Ordering",
        ),
        (
            "TABLE(SELECT 1 a) KEEP WHEN EMPTY, DESCRIPTOR(a)",
            InvalidFunctionArgument,
            "Empty behavior",
        ),
        (
            "TABLE(SELECT 1 a,2 b) t, DESCRIPTOR(a) COPARTITION(t,t)",
            InvalidCopartitioning,
            "Multiple references",
        ),
    ] {
        let text = format!("SELECT * FROM TABLE(exclude_columns({args}))");
        let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = compile(&text)
        else {
            panic!("expected analysis rejection for {text}")
        };
        assert_eq!(error.kind(), kind, "{text}: {error}");
        assert!(
            error.to_string().contains(message) && error.span().is_some(),
            "{text}: {error}"
        );
    }
}
