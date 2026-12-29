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

//! Private clock and key control distinguish session expiry from access expiry.
use super::super::session::{Grant, SessionCodec, protected_header};
use super::*;
use crate::config::{RefreshKey, RefreshTokens};

pub(super) fn refresh_settings() -> RefreshTokens {
    RefreshTokens {
        key: None,
        timeout: Duration::from_secs(3600),
        issuer: "Trino_coordinator".into(),
        audience: "Trino_coordinator".into(),
    }
}

#[test]
fn only_the_issuing_trust_domain_can_use_a_live_session() {
    let now = UNIX_EPOCH + Duration::from_secs(100);
    let grant = Grant {
        access: "short-access".into(),
        expires: now,
        refresh: Some("private".into()),
    };
    for size in [16, 24, 32] {
        let mut settings = refresh_settings();
        settings.key = Some(RefreshKey(vec![1; size]));
        let sender = SessionCodec::new(&settings, "v1").unwrap();
        let issued = sender.issue(&grant, "alice", now).unwrap();
        let token = issued.expose_secret();
        let header = protected_header(token).unwrap();
        assert!(!token.contains("private"));
        let receiver = SessionCodec::new(&settings, "v1").unwrap();
        let received = receiver.open(token, &header, now).unwrap();
        assert_eq!(received.expires, now);
        assert!(received.access == grant.access && received.refresh == grant.refresh);
        assert!(
            receiver
                .open(token, &header, now + settings.timeout)
                .is_none()
        );
        let mut changed = token.to_owned();
        let index = changed.rfind('.').unwrap() + 1;
        let replacement = if &changed[index..index + 1] == "A" {
            "B"
        } else {
            "A"
        };
        changed.replace_range(index..index + 1, replacement);
        assert!(receiver.open(&changed, &header, now).is_none());
        assert!(
            SessionCodec::new(&settings, "v2")
                .unwrap()
                .open(token, &header, now)
                .is_none()
        );
        for other in [
            RefreshTokens {
                issuer: "other".into(),
                ..settings.clone()
            },
            RefreshTokens {
                audience: "other".into(),
                ..settings.clone()
            },
            RefreshTokens {
                key: Some(RefreshKey(vec![2; size])),
                ..settings.clone()
            },
        ] {
            assert!(
                SessionCodec::new(&other, "v1")
                    .unwrap()
                    .open(token, &header, now)
                    .is_none()
            );
        }
    }
    let config = refresh_settings();
    let sender = SessionCodec::new(&config, "same").unwrap();
    let receiver = SessionCodec::new(&config, "same").unwrap();
    let issued = sender.issue(&grant, "alice", now).unwrap();
    let token = issued.expose_secret();
    assert!(
        receiver
            .open(token, &protected_header(token).unwrap(), now)
            .is_none()
    );
    assert!(protected_header("opaque.token.with.five.parts").is_none());
}
