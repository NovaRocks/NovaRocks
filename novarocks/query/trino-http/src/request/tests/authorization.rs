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

//! Check the parsed capability and private effect projection before dispatch.
use super::*;

#[test]
fn authorization_capability_uses_exact_tokens_from_the_first_header() {
    const NAME: &str = "x-trino-client-capabilities";
    assert!(!parse(&headers()).unwrap().supports_session_authorization());
    for (first, later, supported) in [
        (" NUMBER,, SESSION_AUTHORIZATION ,", "VARIANT", true),
        (
            "NUMBER,session_authorization",
            "SESSION_AUTHORIZATION",
            false,
        ),
        (
            "SESSION_AUTHORIZATIONS,NUMBER",
            "SESSION_AUTHORIZATION",
            false,
        ),
    ] {
        let mut input = headers();
        input.append(NAME, HeaderValue::from_static(first));
        input.append(NAME, HeaderValue::from_static(later));
        let mut request = parse(&input).unwrap();
        assert_eq!(request.supports_session_authorization(), supported);
        assert_eq!(
            request.session_value().unwrap().presentation(),
            &ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
                number: true,
                ..TrinoJsonFacts::default()
            })
        );
    }
    let mut input = headers();
    input.insert(NAME, HeaderValue::from_bytes(&[0xff]).unwrap());
    assert_eq!(parse(&input).unwrap_err().status, StatusCode::BAD_REQUEST);
}

#[test]
fn original_roles_allow_none_without_enabling_role_selection_or_transactions() {
    const ROLES: &str = "x-trino-original-roles";
    let mut input = headers();
    input.insert(ROLES, HeaderValue::from_static(" NONE "));
    assert!(parse(&input).unwrap().session_value().is_ok());

    for (name, value) in [
        (ROLES, "ALL"),
        (ROLES, "ROLE{admin}"),
        ("x-trino-role", "NONE"),
        ("x-trino-transaction-id", "existing"),
    ] {
        let mut unsupported = input.clone();
        unsupported.insert(name, HeaderValue::from_static(value));
        assert!(matches!(
            parse(&unsupported).unwrap().session_value(),
            Err(RequestSessionError::Unsupported(_))
        ));
    }
}

#[test]
fn authorization_headers_round_trip_without_form_encoding_and_reset_replaces_set() {
    let mut effects = SessionEffects::authorization(AuthorizationChange::Set("A+B %20".into()));
    assert!(!effects.is_empty());
    effects.append(SessionEffects::deallocate_prepare("q".into()));
    let set = session_effect_headers(&effects).unwrap();
    assert_eq!(set["x-trino-set-authorization-user"], "A+B %20");
    assert_eq!(set["x-trino-set-original-roles"], "NONE");
    assert_eq!(set["x-trino-deallocated-prepare"], "q");
    assert!(!set.contains_key("x-trino-reset-authorization-user"));

    effects.append(SessionEffects::authorization(AuthorizationChange::Reset));
    let reset = session_effect_headers(&effects).unwrap();
    assert_eq!(reset["x-trino-reset-authorization-user"], "true");
    assert_eq!(reset["x-trino-deallocated-prepare"], "q");
    assert!(!reset.contains_key("x-trino-set-authorization-user"));
    assert!(!reset.contains_key("x-trino-set-original-roles"));
}

#[test]
fn an_unrepresentable_identity_fails_instead_of_switching_to_another_user() {
    for user in [" user", "user ", "user\nname", "用户"] {
        let effects = SessionEffects::authorization(AuthorizationChange::Set(user.into()));
        assert!(session_effect_headers(&effects).is_err());
    }
}
