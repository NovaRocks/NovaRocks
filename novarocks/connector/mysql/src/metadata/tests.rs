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
#[test]
fn metadata_search_uses_exact_bound_names_even_for_like_characters() {
    let (point, params) = column_query("d_b", &["t%".into()]);
    assert!(point.contains("TABLE_NAME = CAST(? AS BINARY)"));
    assert!(!point.contains("t%"));
    assert!(point.contains("k.ORDINAL_POSITION"));
    assert!(point.contains("k.CONSTRAINT_NAME='PRIMARY'"));
    assert_eq!(params, [Value::from("d_b"), Value::from("t%")]);
    let (page, params) = column_query("d", &["a".into(), "b".into()]);
    assert!(page.contains("TABLE_NAME IN (CAST(? AS BINARY),CAST(? AS BINARY))"));
    assert_eq!(params.len(), 3);
    assert!(!page.contains("LIKE"));
}
#[test]
fn missing_entries_are_distinct_from_uncached_and_expire() {
    let mut cache = Cache::new(1);
    let ttl = Duration::from_secs(60);
    cache.insert("table", None::<u32>, ttl);
    assert_eq!(cache.get(&"table", ttl), Some(None));
    cache.entries.get_mut("table").unwrap().0 -= ttl;
    assert_eq!(cache.get(&"table", ttl), None);
    cache.insert("other", Some(42), ttl);
    assert_eq!(cache.entries.len(), 1);
    assert_eq!(cache.get(&"other", ttl), Some(Some(42)));
    cache.insert("disabled", Some(44), Duration::ZERO);
    assert_eq!(cache.get(&"disabled", ttl), None);
}
#[test]
fn access_denial_and_transient_failures_are_not_absence() {
    assert_eq!(
        remote(Failure::Rejected {
            stage: crate::Stage::Connect,
            code: 1045,
            state: "28000".into()
        })
        .kind(),
        Kind::PermissionDenied
    );
    assert_eq!(
        remote(Failure::CertificateRejected).kind(),
        Kind::Unavailable
    );
    assert_eq!(remote(Failure::Interrupted).kind(), Kind::Unavailable);
}
