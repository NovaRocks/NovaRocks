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

//! The private ledger can exercise rejection and attribution without a MinIO
//! process. Only an upstream success in the System scenario proves a signature.

use super::*;

fn headers(id: &str, token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        format!("AWS4-HMAC-SHA256 Credential={id}/scope, SignedHeaders=host, Signature=fixture")
            .parse()
            .unwrap(),
    );
    headers.insert("x-amz-security-token", token.parse().unwrap());
    headers
}

fn ledger() -> Ledger {
    let mut ledger = Ledger::default();
    for (role, table, id) in [(1, "orders", "first"), (2, "refunds", "second")] {
        ledger.issued.insert(
            fingerprint(id, "synthetic"),
            Grant {
                root: format!("warehouse/db/{table}"),
                issue: StorageIssue {
                    table: table.into(),
                    role,
                    user: Some("alice".into()),
                    generation: role + 2,
                    scope: 0,
                    source: "load_table",
                },
            },
        );
    }
    ledger
}

#[test]
fn same_advertised_prefix_does_not_authorize_a_different_table_or_sibling() {
    let mut ledger = ledger();
    let orders = headers("first", "synthetic");
    let refunds = headers("second", "synthetic");
    let path = "/warehouse/db/orders/data/part.parquet".parse().unwrap();
    let (file, accepted) = ledger.evaluate(&Method::GET, &path, &orders);
    assert!(accepted && file.matched && file.data);
    assert_eq!(file.generation, Some(3));
    assert_eq!(file.role, Some(1));
    assert!(!ledger.evaluate(&Method::GET, &path, &refunds).1);
    assert!(
        !ledger
            .evaluate(&Method::GET, &path, &headers("first", "different"))
            .1
    );
    let sibling = "/warehouse/db/orders_old/data/file".parse().unwrap();
    assert!(!ledger.evaluate(&Method::PUT, &sibling, &orders).1);
    let list = "/warehouse?list-type=2&prefix=db%2Forders%2F"
        .parse()
        .unwrap();
    assert!(ledger.evaluate(&Method::GET, &list, &orders).1);
    assert!(!ledger.evaluate(&Method::GET, &list, &refunds).1);
    let exported = serde_json::to_string(&file).unwrap();
    for sensitive in [
        "synthetic",
        "first",
        "Signature",
        "part.parquet",
        "warehouse",
    ] {
        assert!(!exported.contains(sensitive));
    }
    let path = "/warehouse/db/refunds/data/file".parse().unwrap();
    toggle(&mut ledger.revoked, "refunds".into(), true);
    assert!(!ledger.evaluate(&Method::GET, &path, &refunds).1);
    assert!(ledger.evaluate(&Method::GET, &list, &orders).1);
    toggle(&mut ledger.revoked, "refunds".into(), false);
    assert!(ledger.evaluate(&Method::DELETE, &path, &refunds).1);
}

#[test]
fn only_the_last_scope_covers_the_table_in_the_many_prefix_input() {
    let scopes = StorageScope::many("s3://warehouse/", 65, StorageRoute::Relative);
    assert_eq!(scopes.len(), 65);
    let matches = scopes
        .iter()
        .enumerate()
        .filter_map(|(index, scope)| {
            "s3://warehouse/db/orders/data/file"
                .starts_with(scope.prefix.as_deref()?)
                .then_some(index)
        })
        .collect::<Vec<_>>();
    assert_eq!(matches, [64]);
    assert!(scopes[64].route == StorageRoute::Relative);
}

#[test]
fn temporary_outage_and_role_refusal_restore_independently() {
    let mut ledger = ledger();
    let key = ("orders".to_owned(), 1);
    toggle(&mut ledger.denied, key.clone(), true);
    assert_eq!(ledger.refusal("orders", 1), Some(StatusCode::FORBIDDEN));
    assert_eq!(ledger.refusal("orders", 2), None);
    assert_eq!(ledger.refusal("refunds", 1), None);
    toggle(&mut ledger.unavailable, "orders".into(), true);
    assert_eq!(
        ledger.refusal("orders", 2),
        Some(StatusCode::SERVICE_UNAVAILABLE)
    );
    toggle(&mut ledger.unavailable, "orders".into(), false);
    assert_eq!(ledger.refusal("orders", 1), Some(StatusCode::FORBIDDEN));
    toggle(&mut ledger.denied, key, false);
    assert_eq!(ledger.refusal("orders", 1), None);
}
