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
fn tenth_catalog_can_finish_but_cannot_redirect_again() {
    let mut path = Path {
        current: CatalogName::parse("c0").unwrap(),
        previous: vec![],
    };
    for i in 1..10 {
        path.advance(&format!("c{i}")).unwrap();
    }
    assert_eq!(path.current.as_str(), "c9");
    assert!(
        path.advance("c10")
            .unwrap_err()
            .to_string()
            .contains("too many")
    );
}

#[test]
fn repeated_catalog_is_a_loop_even_before_the_limit() {
    let mut path = Path {
        current: CatalogName::parse("orders").unwrap(),
        previous: vec![],
    };
    assert!(
        path.advance("orders")
            .unwrap_err()
            .to_string()
            .contains("loop")
    );
    path.advance("refunds").unwrap();
    assert!(
        path.advance("orders")
            .unwrap_err()
            .to_string()
            .contains("loop")
    );
}
