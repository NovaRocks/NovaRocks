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

use super::{normalize, render};
use ldap3::asn1::{ASNTag, write};

fn ber(filter: &str) -> String {
    let tag = ldap3::parse_filter(filter).unwrap().into_structure();
    let mut bytes = bytes::BytesMut::new();
    write::encode_into(&mut bytes, tag).unwrap();
    hex::encode(bytes)
}

// The expected bytes were produced by the JDK 21 LDAP provider.
#[test]
fn rendered_filters_encode_the_same_bytes_as_jndi() {
    for (template, expected) in [
        ("uid={0}", "a30b0403756964040441283129"),
        ("(uid={0})", "a30b0403756964040441283129"),
        (" (uid={0}) ", "a30b0403756964040441283129"),
        ("(uid={0} )", "a30c040375696404054128312920"),
        (
            "(&((cn=a*))(m={0}))",
            "a016a4090402636e3003800161a30904016d040441283129",
        ),
        (
            "(& (cn=a) (m={0}) )",
            "a014a3070402636e040161a30904016d040441283129",
        ),
        (
            "(&( cn=a)(m={0}))",
            "a014a3070402636e040161a30904016d040441283129",
        ),
        (
            "(&(!((cn=a)))(m={0}))",
            "a016a209a3070402636e040161a30904016d040441283129",
        ),
        (
            "(&((&(cn=a)(cn=b)))(m={0}))",
            "a01fa012a3070402636e040161a3070402636e040162a30904016d040441283129",
        ),
        (
            "(&((cn=a) (cn=b))(m=c))",
            "a01aa3070402636e040161a3070402636e040162a30604016d040163",
        ),
        ("(cn=)", "a3060402636e0400"),
        ("(&)", "a000"),
        ("(cn=*)", "8702636e"),
        ("(cn=a**b)", "a40c0402636e3006800161820162"),
        (r"(cn=a\*b)", "a3090402636e0403612a62"),
        ("(cn>=a*b)", "a5090402636e0403612a62"),
        ("(cn=中)", "a3090402636e0403e4b8ad"),
        (r"(cn=\e4\b8\ad)", "a3090402636e0403e4b8ad"),
        (r"(cn=\e4)", "a3070402636e0401e4"),
        ("(cn=a(b)c)", "a30b0402636e04056128622963"),
        (r"(cn=\{0})", "a3090402636e04037b307d"),
        ("(cn>={0})", "a50a0402636e040441283129"),
    ] {
        let rendered = render(template, &["A(1)"]).unwrap();
        assert_eq!(ber(&rendered), expected, "{template} became {rendered}");
    }
}

#[test]
fn arguments_are_literals_and_matching_rules_are_kept() {
    assert_eq!(
        render("(uid={0})", &["*()\\\0"]).unwrap(),
        r"(uid=\2a\28\29\5c\00)"
    );
    assert_eq!(
        render(
            "(member:1.2.840.113556.1.4.1941:={0})",
            &[r"cn=Smith\, J (x),dc=ex"]
        )
        .unwrap(),
        r"(member:1.2.840.113556.1.4.1941:=cn=Smith\5c, J \28x\29,dc=ex)"
    );
    // The value of an already substituted filter may contain braces.
    assert_eq!(normalize("(cn={0})").unwrap(), "(cn={0})");
}

#[test]
fn filters_rejected_by_jndi_or_the_server_are_errors() {
    for template in [
        "",
        " ",
        "( uid={0})",
        "((uid={0}))",
        "(&(((cn=a)))(m={0}))",
        "(!(cn=a)(cn=b))",
        "(!)",
        "(cn={1})",
        "(cn={ 0 })",
        "(cn={0)",
        "(cn=a",
        "(&(cn=a)(m={0})",
        "(cn=a)(m={0})",
        "(&()(m={0}))",
        "(&( )(m={0}))",
        "(={0})",
        "(cn=**)",
        r"(cn=a\2)",
        "(&(cn=a) x)",
        "(&((cn=a) )(m=b))",
        "(group_name=a)",
    ] {
        assert!(render(template, &["alice"]).is_err(), "{template}");
    }
    assert!(render("(cn={0})", &[]).is_err());
}
