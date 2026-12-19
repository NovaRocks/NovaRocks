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

//! Compare the private byte counts of the need and its answer separately.

use super::super::{CatalogRelationFact, SqlFactBatch, SqlNeedBatch};
use crate::compiler::{SqlCapturedCatalogPreparation, SqlCompileControl};

fn query(sql: &str) -> novarocks_sql_parser::ast::Query {
    let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
    query.clone()
}

#[test]
fn selection_request_and_reply_strings_consume_the_existing_exchange_budget() {
    let bytes = |name: &str| {
        let source = SqlCapturedCatalogPreparation::try_new(
            query(&format!(
                "SELECT x FROM ice.db.t FOR VERSION AS OF '{name}'"
            )),
            Some("ice"),
            "db",
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let needs = source.needs().to_vec();
        let need_bytes = SqlNeedBatch::CatalogRelations(needs.clone().into())
            .accounted_bytes()
            .unwrap();
        let fact = CatalogRelationFact::missing(&needs[0], "absent").unwrap();
        let fact_bytes = SqlFactBatch::CatalogRelations(vec![fact].into())
            .accounted_bytes()
            .unwrap();
        (need_bytes, fact_bytes)
    };
    let small = bytes("a");
    let large = bytes(&"a".repeat(1001));
    assert_eq!(large.0 - small.0, 2000);
    assert_eq!(large.1 - small.1, 2000);
}
