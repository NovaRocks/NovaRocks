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

//! Observe private reference matches, injected lookup and error projection.

use super::{EnvNamespaces, NamespaceErrorKind, ReferenceShape, References, ResolveError};

fn namespaces(input: Option<&[u8]>) -> EnvNamespaces {
    EnvNamespaces::parse(input).expect("namespace declaration")
}

#[test]
fn scans_exact_namespaces_and_uses_the_first_closing_brace() {
    let scanned =
        References::scan(r"α${0ENV:ignored}${ENV:}${bad.name:ignored}${EnV:key ${literal:name}}ω");
    assert_eq!(scanned.shape(), ReferenceShape::Mixed);
    let [matched] = scanned.matches.as_slice() else {
        panic!("expected one private match");
    };
    assert_eq!(matched.namespace, "EnV");
    assert_eq!(matched.key, "key ${literal:name");
    assert_eq!(
        &scanned.value[matched.span.clone()],
        "${EnV:key ${literal:name}"
    );
    assert_eq!(References::scan("${env:X}").shape(), ReferenceShape::Whole);
    assert_eq!(References::scan("${env:}").shape(), ReferenceShape::Literal);
    assert_eq!(
        References::scan("${env:key").shape(),
        ReferenceShape::Literal
    );
}

#[test]
fn expands_in_order_and_inserts_literal_values_only_once() {
    let namespaces = namespaces(Some(b"[Team-1]\nsecrets-provider.name = 'env'\n"));
    let references = References::scan(r"pre.${TEAM-1:with space}/${team-1:second}post");
    let mut keys = Vec::new();
    let result = references
        .resolve(&namespaces, &mut |key| {
            keys.push(key.to_owned());
            match key {
                "with space" => Some(r"${TEAM-1:third}\$1".into()),
                "second" => Some("".into()),
                _ => None,
            }
        })
        .expect("references resolved");
    assert_eq!(keys, ["with space", "second"]);
    assert_eq!(result, r"pre.${TEAM-1:third}\$1/post");
}

#[test]
fn declarations_replace_the_built_in_namespace() {
    let reference = References::scan("${ENV:NAME}");
    let mut lookup = |_: &str| Some("value".into());
    let expanded = reference.resolve(&namespaces(None), &mut lookup);
    assert_eq!(expanded.as_deref(), Ok("value"));

    for input in [b"".as_slice(), b"[another]\nsecrets-provider.name='env'"] {
        let result = reference.resolve(&namespaces(Some(input)), &mut |_| {
            panic!("undeclared namespace queried the environment")
        });
        assert_eq!(result, Err(ResolveError::UndeclaredNamespace));
    }
    let explicit = namespaces(Some(b"[Env]\nsecrets-provider.name='env'"));
    let result = reference.resolve(&explicit, &mut |_| Some("".into()));
    assert_eq!(result.as_deref(), Ok(""));
}

#[test]
fn connector_declaration_errors_keep_only_safe_facts() {
    for (input, kind) in [
        (
            "[broken]\nsecrets-connector.name = 'private-value",
            NamespaceErrorKind::InvalidToml,
        ),
        (
            "[env]\nother-setting='private-value'\n",
            NamespaceErrorKind::InvalidDeclaration,
        ),
        (
            "[\"private.value\"]\nsecrets-connector.name='env'",
            NamespaceErrorKind::InvalidNamespace,
        ),
        (
            "[env]\nsecrets-connector.name='env'\n[ENV]\nsecrets-connector.name='env'",
            NamespaceErrorKind::DuplicateNamespace,
        ),
        (
            "[env]\nsecrets-connector.name='private-value'\nother-setting='private-value'",
            NamespaceErrorKind::UnsupportedConnector,
        ),
    ] {
        let Err(error) = EnvNamespaces::parse(Some(input.as_bytes())) else {
            panic!("invalid namespace declaration was accepted");
        };
        assert_eq!(error.kind, kind);
        assert!(!format!("{error:?}").contains("private"));
        if kind == NamespaceErrorKind::DuplicateNamespace {
            assert_eq!(error.line, 3);
        }
    }
}

#[test]
fn lookup_failures_do_not_carry_raw_expression_fields() {
    let namespaces = namespaces(None);
    let references = References::scan("template-canary${env:key-canary}suffix-canary");
    let error = references
        .resolve(&namespaces, &mut |_| None)
        .expect_err("environment key is missing");
    assert_eq!(error, ResolveError::MissingEnvironment);
    assert!(!format!("{error:?}").contains("canary"));
}

#[cfg(unix)]
#[test]
fn distinguishes_invalid_utf8_from_a_missing_environment_value() {
    use std::os::unix::ffi::OsStringExt;

    let namespaces = namespaces(None);
    let reference = References::scan("${ENV:NAME}");
    let result = reference.resolve(&namespaces, &mut |_| {
        Some(std::ffi::OsString::from_vec(
            b"resolved-canary\xff".to_vec(),
        ))
    });
    assert_eq!(result, Err(ResolveError::NonUtf8Environment));
}
