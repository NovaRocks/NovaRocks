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

use std::sync::Arc;

use novarocks_result_types::{
    CheckedClientBody, ClientBodyError, ClientBodyHolder, ClientRowProfile, ClientRowStreamCursor,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct Shared(Arc<[u8]>);
impl ClientBodyHolder for Shared {
    fn client_body(&self) -> &[u8] {
        &self.0
    }
}

fn check(
    start: ClientRowStreamCursor,
    body: &Shared,
) -> Result<CheckedClientBody<Shared>, ClientBodyError> {
    start.check_body(ClientRowProfile::try_new(16, 64).unwrap(), body.clone())
}

fn spans(checked: &CheckedClientBody<Shared>) -> Vec<(Vec<u8>, bool)> {
    checked
        .client_rows()
        .payload_spans()
        .map(|span| (span.bytes.to_vec(), span.completes_row))
        .collect()
}

#[test]
fn clones_borrow_the_same_bytes_until_the_last_one_exits() {
    let body = Shared(Arc::from([1, 0, 0, 0, b'a', 2, 0, 0, 0, b'b']));
    let last_owner = Arc::downgrade(&body.0);
    let checked = check(ClientRowStreamCursor::new(), &body).unwrap();
    drop(body);
    let alias = checked.clone();
    assert!(std::ptr::eq(
        checked.client_rows().body(),
        alias.client_rows().body()
    ));
    assert_eq!((alias.rows(), alias.after().remaining()), (1, 1));
    drop(checked);
    for _ in 0..2 {
        assert_eq!(
            spans(&alias),
            [(b"a".to_vec(), true), (b"b".to_vec(), false)]
        );
    }
    drop(alias);
    assert!(last_owner.upgrade().is_none());
}

#[test]
fn another_start_cursor_checks_the_same_body_again() {
    let first = Shared(Arc::from([3, 0, 0, 0, b'a']));
    let next = Shared(Arc::from([b'b', b'c', 1, 0, 0, 0, b'd']));
    let start = check(ClientRowStreamCursor::new(), &first).unwrap().after();
    let checked = check(start, &next).unwrap();
    assert_eq!(checked.rows(), 2);
    assert_eq!(
        spans(&checked),
        [(b"bc".to_vec(), true), (b"d".to_vec(), true)]
    );
    assert_eq!(
        check(ClientRowStreamCursor::new(), &next).unwrap_err(),
        ClientBodyError::InvalidRowLength
    );
}

#[test]
fn a_damaged_suffix_releases_the_holder_without_a_checked_value() {
    let body = Shared(Arc::from([1, 0, 0, 0, b'a', 0, 0, 0, 0, b'b']));
    assert_eq!(
        check(ClientRowStreamCursor::new(), &body).unwrap_err(),
        ClientBodyError::InvalidRowLength
    );
    assert_eq!(Arc::strong_count(&body.0), 1);
}
