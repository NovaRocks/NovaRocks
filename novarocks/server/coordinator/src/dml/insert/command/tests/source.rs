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

//! The INSERT command retains the complete parsed query.

use super::convert;
use novarocks_sql_parser::ast;

#[test]
fn retains_source_filters_limits_and_union_branches() {
    for sql in [
        "INSERT INTO t SELECT 40 + 2 WHERE false",
        "INSERT INTO t SELECT DISTINCT 1 LIMIT 0",
        "INSERT INTO t SELECT 1 UNION ALL SELECT 2",
        "INSERT INTO t SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3",
        "INSERT INTO t SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT 3)",
        "INSERT INTO t SELECT id FROM src ORDER BY id LIMIT 3",
        "INSERT INTO t VALUES (abs(-11), length('abc'))",
    ] {
        let ast::TrinoStatement::Insert(insert) =
            novarocks_sql_parser::parser::parse_statement(sql).unwrap()
        else {
            panic!("INSERT");
        };
        assert_eq!(*convert(sql).unwrap().source, *insert.query.as_ref());
    }
}
