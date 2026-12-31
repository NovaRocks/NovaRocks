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

//! Shard boundaries and the session clock are internal to this module.

use super::*;
use novarocks_secret::SecretValue;
use std::time::UNIX_EPOCH;

const DAY: Duration = Duration::from_secs(86_400);

fn sessions(secret: &str) -> Sessions {
    Sessions::new(
        UiSessionKey::from_secret(&SecretValue::new(secret.to_owned())),
        DAY,
    )
}

fn start_time() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_800_000_000)
}

/// The `Cookie` header a browser sends after applying these responses.
fn sent(cookies: &[HeaderValue]) -> HeaderMap {
    let pairs: Vec<_> = cookies
        .iter()
        .map(|cookie| cookie.to_str().unwrap().split(';').next().unwrap())
        .collect();
    HeaderMap::from_iter([(header::COOKIE, pairs.join("; ").parse().unwrap())])
}

#[test]
fn long_tokens_use_consecutive_shards_and_need_every_one() {
    let sessions = sessions("one");
    let now = start_time();
    let user = "u".repeat(9_000);
    let cookies = sessions.start(&HeaderMap::new(), &user, true, now);
    assert_eq!(cookies.len(), 3);
    for (index, cookie) in cookies.iter().enumerate() {
        let cookie = Cookie::parse(cookie.to_str().unwrap()).unwrap();
        assert_eq!(cookie.name(), shard_name(NAME, index));
        // Trino 484: 4096 bytes less "Trino-UI-Token_999".
        assert!(cookie.value().len() <= 4_078);
        assert_eq!(cookie.path(), Some("/ui"));
        assert_eq!(cookie.http_only(), Some(true));
        assert_eq!(cookie.secure(), Some(true));
        assert!(cookie.max_age().is_none() && cookie.expires().is_none());
    }
    assert_eq!(sessions.viewer(&sent(&cookies), now), Some(user));
    for missing in 0..cookies.len() {
        let mut partial = cookies.clone();
        partial.remove(missing);
        assert_eq!(sessions.viewer(&sent(&partial), now), None, "{missing}");
    }
}

#[test]
fn sessions_end_at_their_lifetime_and_with_their_key() {
    let first = sessions("one");
    let now = start_time();
    let cookies = sent(&first.start(&HeaderMap::new(), "alice", false, now));
    let last = now + DAY - Duration::from_secs(1);
    assert_eq!(first.viewer(&cookies, last).as_deref(), Some("alice"));
    assert_eq!(first.viewer(&cookies, now + DAY), None);
    assert_eq!(
        sessions("one").viewer(&cookies, now).as_deref(),
        Some("alice")
    );
    assert_eq!(sessions("two").viewer(&cookies, now), None);
    let random = || Sessions::new(UiSessionKey::random(), DAY);
    let restarted = sent(&random().start(&HeaderMap::new(), "alice", false, now));
    assert_eq!(random().viewer(&restarted, now), None);
}

#[test]
fn a_new_login_and_logout_remove_the_shards_the_browser_still_holds() {
    let sessions = sessions("one");
    let now = start_time();
    let removed = |cookies: &[HeaderValue]| -> Vec<String> {
        cookies
            .iter()
            .map(|value| Cookie::parse(value.to_str().unwrap()).unwrap())
            .filter(|cookie| cookie.max_age() == Some(time::Duration::ZERO))
            .map(|cookie| {
                assert_eq!((cookie.value(), cookie.path()), ("delete", Some("/ui")));
                cookie.name().to_owned()
            })
            .collect()
    };
    let long = sent(&sessions.start(&HeaderMap::new(), &"u".repeat(9_000), false, now));
    let short = sessions.start(&long, "alice", false, now);
    assert_eq!(removed(&short), ["Trino-UI-Token_1", "Trino-UI-Token_2"]);
    let kept: Vec<_> = short[..1].to_vec();
    assert_eq!(sessions.viewer(&sent(&kept), now).as_deref(), Some("alice"));

    let other = HeaderMap::from_iter([(
        header::COOKIE,
        "Trino-UI-Token_x=1; Trino-UI-Token_4=1; theme=dark"
            .parse()
            .unwrap(),
    )]);
    assert_eq!(removed(&clear(&other, false)), [NAME, "Trino-UI-Token_4"]);
    assert_eq!(removed(&clear(&HeaderMap::new(), true)), [NAME]);
}
