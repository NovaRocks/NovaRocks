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

//! Private issuer checks keep authorization and rotation independent of
//! storage connectivity. System verifies real GETs with actual role tokens.

use super::*;

fn endpoint() -> Endpoint {
    Endpoint {
        object: Object {
            namespace: "sales".into(),
            name: "orders".into(),
            kind: "table",
        },
        location: "s3://warehouse/db/orders".into(),
        prefix: None,
        token: None,
        stage: false,
    }
}

#[test]
fn root_refresh_and_literal_scheme_refresh_select_different_issuances() {
    let mut endpoint = endpoint();
    let scopes = [
        StorageScope::root(StorageRoute::Relative),
        StorageScope::new("s3://", StorageRoute::Absolute),
        StorageScope::new("s3a://", StorageRoute::Load),
    ];
    assert_eq!(endpoint.select(&scopes)[0].0, 0);
    endpoint.prefix = Some("s3://".into());
    assert_eq!(endpoint.select(&scopes)[0].0, 1);
    assert!(endpoint.select(&scopes[..1]).is_empty());
}

#[test]
fn deployment_and_object_endpoints_do_not_exchange_bearers() {
    let mut endpoint = endpoint();
    let mut identity = Identity {
        role: 1,
        user: None,
        object: None,
        phase: "deployment",
        expires: None,
        generation: 0,
    };
    let local = fingerprint("deployment");
    let prefix = fingerprint("prefix");
    assert!(endpoint.allows(local, &identity));
    endpoint.token = Some(prefix);
    assert!(!endpoint.allows(local, &identity));
    identity.role = 0;
    identity.object = Some(endpoint.object.clone());
    assert!(!endpoint.allows(local, &identity));
    assert!(endpoint.allows(prefix, &identity));
    identity.expires = Some(0);
    assert!(!endpoint.allows(prefix, &identity));
    identity.expires = None;
    endpoint.token = None;
    assert!(!endpoint.allows(prefix, &identity));
}
