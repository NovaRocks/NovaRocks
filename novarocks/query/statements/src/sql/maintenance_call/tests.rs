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
use novarocks_sql_parser::{ast::TrinoStatement, parser};

fn prepare(sql: &str) -> Result<PreparedMaintenanceCall, CommandError> {
    let TrinoStatement::Call(call) = parser::parse_statement(sql).unwrap() else {
        panic!("expected CALL");
    };
    PreparedMaintenanceCall::from_trino(&call)
}

#[test]
fn named_call_retains_literal_spelling_and_source_spans() {
    let sql = r#"CALL lake.system.proc("table" => 's.t', keep_last => 2)"#;
    let call = prepare(sql).unwrap();
    assert_eq!(
        call.procedure
            .parts
            .iter()
            .map(|part| part.value.as_str())
            .collect::<Vec<_>>(),
        ["lake", "system", "proc"]
    );
    assert_eq!(call.argument_mode, ProcedureArgumentModeSql::Named);
    let [table, keep_last] = call.arguments.as_slice() else {
        panic!("expected two named arguments");
    };
    assert_eq!(table.name.as_ref().unwrap().value, "table");
    assert!(matches!(&table.value.kind, LiteralKind::String(value) if value == "s.t"));
    assert_eq!(
        &sql[table.value.span.start()..table.value.span.end()],
        "'s.t'"
    );
    assert_eq!(keep_last.name.as_ref().unwrap().value, "keep_last");
    assert!(matches!(&keep_last.value.kind, LiteralKind::Long { spelling, .. } if spelling == "2"));
    assert_eq!(
        &sql[keep_last.span.start()..keep_last.span.end()],
        "keep_last => 2"
    );
}

#[test]
fn unsupported_call_arguments_and_invalid_argument_modes_remain_distinct() {
    for sql in [
        "CALL lake.system.proc(1 + 2)",
        "CALL lake.system.proc(DATE '2026-12-17')",
    ] {
        assert_eq!(
            prepare(sql).unwrap_err().kind(),
            CommandErrorKind::Unsupported,
            "{sql}"
        );
    }
    for sql in [
        "CALL lake.system.proc(x => 1, 2)",
        "CALL lake.system.proc(x => 1, X => 2)",
    ] {
        assert_eq!(
            prepare(sql).unwrap_err().kind(),
            CommandErrorKind::Invalid,
            "{sql}"
        );
    }
}
