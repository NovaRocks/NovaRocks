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

//! Only the private shard codec can vary the two opaque values, hide old
//! shards from a callback and set the exact browser deadline independently.

use super::*;
use axum::http::header;
use cookie::{Cookie, time};
use std::time::Duration;

fn expires() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000)
}

fn login(token: &str, id: Option<&str>) -> Vec<HeaderValue> {
    issue(&HeaderMap::new(), token, id, expires()).unwrap()
}

fn parsed(value: &HeaderValue) -> Cookie<'_> {
    Cookie::parse(value.to_str().unwrap()).unwrap()
}

fn request(cookies: &[HeaderValue]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in cookies {
        let cookie = parsed(value);
        let pair = format!("{}={}", cookie.name(), cookie.value());
        headers.append(header::COOKIE, pair.parse().unwrap());
    }
    headers
}

fn removed(values: &[HeaderValue]) -> Vec<String> {
    values
        .iter()
        .map(parsed)
        .filter(|c| c.max_age() == Some(time::Duration::ZERO))
        .map(|c| {
            assert_eq!(c.path(), Some("/ui/"));
            assert_eq!(c.secure(), Some(true));
            assert_eq!(c.http_only(), Some(true));
            c.name().to_owned()
        })
        .collect()
}

#[test]
fn both_sets_follow_the_browser_deadline_and_own_name_budget() {
    let token = "token;=, ".repeat(1_000);
    let id = "id.".repeat(2_000);
    let mut cookies = login(&token, Some(&id));
    let mut counts = [0, 0];
    for value in &cookies {
        assert!(value.is_sensitive());
        let cookie = parsed(value);
        let group = usize::from(cookie.name().starts_with(ID));
        let base = [TOKEN, ID][group];
        assert_eq!(cookie.name(), shard_name(base, counts[group]));
        assert!(cookie.value().len() + base.len() + "_999".len() <= 4096);
        assert_eq!(cookie.path(), Some("/ui/"));
        assert_eq!(cookie.secure(), Some(true));
        assert_eq!(cookie.http_only(), Some(true));
        assert_eq!(
            cookie.expires_datetime().unwrap().unix_timestamp(),
            1_800_000_000
        );
        counts[group] += 1;
    }
    assert!(counts.iter().all(|&count| count > 1));
    cookies.reverse();
    let session = read(&request(&cookies)).unwrap();
    assert_eq!(session.token, token);
    assert_eq!(session.id, Some(id));
    assert!(session.stale.is_empty());
}

#[test]
fn absent_or_mixed_session_fragments_require_login_but_id_loss_only_drops_the_hint() {
    let token = "a".repeat(6_000);
    let cookies = login(&token, Some(&"i".repeat(6_000)));
    let other = login(&"b".repeat(6_000), Some(&"j".repeat(6_000)));
    for index in 0..cookies.len() {
        let mut missing = cookies.clone();
        missing.remove(index);
        let mut mixed = cookies.clone();
        mixed[index] = other[index].clone();
        for partial in [missing, mixed] {
            let session = read(&request(&partial));
            if parsed(&cookies[index]).name().starts_with(TOKEN) {
                assert!(session.is_none());
            } else {
                let session = session.unwrap();
                assert_eq!(session.token, token);
                assert_eq!(session.id, None);
                assert!(
                    removed(&session.stale)
                        .iter()
                        .all(|name| name.starts_with(ID))
                );
            }
        }
    }
}

#[test]
fn a_short_callback_does_not_adopt_old_tails_or_an_old_id() {
    let long = login(&"a".repeat(6_000), Some(&"i".repeat(6_000)));
    for id in [None, Some("new-id")] {
        // A callback receives no /ui/ cookies. Its Set-Cookie only overwrites
        // the names it actually sets, so the next request still has old tails.
        let mut cookies = login("new", id);
        let old: Vec<_> = long
            .iter()
            .filter(|v| !cookies.iter().any(|c| parsed(c).name() == parsed(v).name()))
            .cloned()
            .collect();
        cookies.extend(old.iter().cloned());
        let session = read(&request(&cookies)).unwrap();
        assert_eq!(session.token, "new");
        assert_eq!(session.id.as_deref(), id);
        let mut expected: Vec<_> = old.iter().map(|v| parsed(v).name().to_owned()).collect();
        expected.sort();
        assert_eq!(removed(&session.stale), expected);
    }
}

#[test]
fn refresh_replaces_both_expirations_and_clears_only_unused_names() {
    let long = login(&"a".repeat(6_000), Some("same-id"));
    let renewed = issue(
        &request(&long),
        "short",
        Some("same-id"),
        expires() + Duration::from_secs(600),
    )
    .unwrap();
    assert_eq!(removed(&renewed), [format!("{TOKEN}_1")]);
    for value in &renewed[..2] {
        assert_eq!(
            parsed(value).expires_datetime().unwrap().unix_timestamp(),
            1_800_000_600
        );
    }
    let extended = issue(&request(&renewed[..2]), &"b".repeat(6_000), None, expires()).unwrap();
    assert_eq!(removed(&extended), [ID]);
    let session = read(&request(&extended[..2])).unwrap();
    assert_eq!(session.token, "b".repeat(6_000));
    assert!(session.id.is_none());
}

#[test]
fn logout_clears_the_bases_and_actual_suffixes_only() {
    let fields = format!("{TOKEN}_7=x; {ID}_1=y; {ID}_x=z; Trino-UI-Token=v");
    let headers = HeaderMap::from_iter([(header::COOKIE, fields.parse().unwrap())]);
    assert_eq!(
        removed(&clear(&headers)),
        [
            ID.to_owned(),
            format!("{ID}_1"),
            TOKEN.to_owned(),
            format!("{TOKEN}_7")
        ]
    );
    assert_eq!(removed(&clear(&HeaderMap::new())), [ID, TOKEN]);
}
