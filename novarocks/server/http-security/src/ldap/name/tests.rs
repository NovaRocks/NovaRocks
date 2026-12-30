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

use super::{GroupName, group_name};

fn name(dn: &str) -> Option<String> {
    match group_name(dn, "cn") {
        Ok(GroupName::Value(name)) => Some(name),
        Ok(GroupName::WholeDn) => panic!("{dn} has another type"),
        Err(_) => None,
    }
}

// Expected values were observed with javax.naming.ldap.LdapName in JDK 21.
#[test]
fn the_first_component_supplies_an_unescaped_name() {
    for (dn, expected) in [
        ("CN=Dev_Team,ou=groups,dc=ex", "Dev_Team"),
        (r"cn=Smith\, John,ou=groups,dc=ex", "Smith, John"),
        ("ou=aa+cn=Multi2,ou=groups,dc=ex", "Multi2"),
        ("cn=b+cn=a", "a"),
        (r"cn=a\2cb", "a,b"),
        (r"cn=\e4\b8\ad", "中"),
        ("cn=a;dc=x", "a"),
        (r"cn=a\ ,dc=x", "a "),
        (r"cn=\20a", " a"),
        ("cn=\"a,b\" ,dc=x", "a,b"),
        (r#"cn="a\"b",dc=x"#, "a\"b"),
        (" cn = a b , dc=x", "a b"),
        ("cn=a=b,dc=x", "a=b"),
        (r"cn=\#a", "#a"),
        ("cn=a,", "a"),
        ("cn=x,ou=,dc=#0402", "x"),
    ] {
        assert_eq!(name(dn).as_deref(), Some(expected), "{dn}");
    }
}

#[test]
fn malformed_empty_and_binary_names_are_ignored() {
    for dn in [
        "",
        "not a dn",
        "cn=",
        "cn=\"\"",
        "cn=#04024869",
        "cn=#0402486",
        r"cn=a\zz",
        r"cn=a\2",
        r"cn=a\",
        "cn=a,dc",
        "cn=a,,dc=x",
        "cn=a+b,dc=x",
        "=b",
        "cn=\"a",
        "cn=\"a\"b",
        r"cn=x,ou=\zz",
    ] {
        assert_eq!(name(dn), None, "{dn}");
    }
}

#[test]
fn another_type_keeps_the_whole_name() {
    for dn in ["ou=Ops,ou=groups,dc=ex", "2.5.4.3=a", "ou=#0402"] {
        assert_eq!(group_name(dn, "cn"), Ok(GroupName::WholeDn), "{dn}");
    }
}
