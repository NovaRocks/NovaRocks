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

use super::{parse, secured};

fn addresses(list: &str) -> Vec<(String, String)> {
    parse(list)
        .unwrap()
        .iter()
        .map(|a| (a.url.to_string(), a.base("ou=p")))
        .collect()
}

#[test]
fn a_list_keeps_order_ports_and_decoded_search_roots() {
    for (list, expected) in [
        (
            "ldaps://a:636 LDAP://b ",
            vec![("ldaps://a:636", "ou=p"), ("ldap://b", "ou=p")],
        ),
        ("ldap://[::1]:389", vec![("ldap://[::1]:389", "ou=p")]),
        (
            "ldap://a/ou=a%20b,dc=ex",
            vec![("ldap://a", "ou=p,ou=a b,dc=ex")],
        ),
        ("ldap://a/dc=x?cn?base", vec![("ldap://a", "ou=p,dc=x")]),
        ("ldap:///", vec![("ldap://localhost", "ou=p")]),
        ("ldap://:1389", vec![("ldap://localhost:1389", "ou=p")]),
    ] {
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(url, base)| (url.to_owned(), base.to_owned()))
            .collect();
        assert_eq!(addresses(list), expected, "{list}");
    }
    let root = &parse("ldap://a/dc=x").unwrap()[0];
    assert_eq!(root.base(""), "dc=x");
    assert_eq!(parse("ldap://a").unwrap()[0].base(""), "");
}

#[test]
fn one_invalid_address_rejects_the_list() {
    for list in [
        "",
        "ldap://",
        "ldap://a,ldap://b",
        "ldap://a:389,ldap://b:389",
        "ldap://a http://b",
        "ldap://a b",
        "ldap://user:secret@a",
        "ldap://a/dc=x#fragment",
        "ldap:///dc=example,dc=com",
        "ldap://a:port",
    ] {
        assert!(parse(list).is_err(), "{list}");
    }
}

#[test]
fn configured_tls_keeps_the_original_default_port() {
    for (address, expected) in [
        ("ldap://a", "ldaps://a:389"),
        ("ldap://a:1389", "ldaps://a:1389"),
        ("ldaps://a", "ldaps://a"),
    ] {
        assert_eq!(secured(&parse(address).unwrap()[0].url).as_str(), expected);
    }
}
