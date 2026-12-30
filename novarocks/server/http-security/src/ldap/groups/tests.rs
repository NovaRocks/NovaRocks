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
use crate::{
    DirectoryResult,
    config::GroupCase,
    ldap::{
        directory::Item,
        tests::{Reply, Script, connection, direct, entry, login, plugin},
    },
};
use futures::poll;
use novarocks_secret::SecretValue;
use std::{
    sync::{Mutex, atomic::Ordering},
    time::Duration,
};

fn member_of() -> LdapGroups {
    LdapGroups {
        connection: connection("ldap://a"),
        admin_user: "cn=admin".into(),
        admin_password: SecretValue::new("admin-secret"),
        user_base: "ou=people".into(),
        user_filter: "(uid={0})".into(),
        name_attribute: "cn".into(),
        lookup: GroupLookup::MemberOf {
            attribute: "memberOf".into(),
        },
        case: GroupCase::Keep,
    }
}

fn search(filter: Option<&str>) -> LdapGroups {
    LdapGroups {
        lookup: GroupLookup::Search {
            base: "ou=groups".into(),
            filter: filter.map(str::to_owned),
            member_attribute: "member".into(),
        },
        ..member_of()
    }
}

fn provider(config: LdapGroups, script: &Script) -> LdapGroupProvider {
    shared(config, script, Arc::new(Semaphore::new(200)))
}

fn shared(config: LdapGroups, script: &Script, permits: Arc<Semaphore>) -> LdapGroupProvider {
    let mut provider = LdapGroupProvider::new(config, permits);
    provider.servers.directory = Box::new(script.clone());
    provider
}

fn with(dn: &str, attribute: &str, values: &[&str]) -> Item {
    Item::Entry(Entry {
        dn: dn.into(),
        attributes: vec![(
            attribute.into(),
            values.iter().map(|&value| value.into()).collect(),
        )],
    })
}

async fn names(provider: &LdapGroupProvider) -> Vec<String> {
    provider
        .groups("alice")
        .await
        .unwrap()
        .into_iter()
        .collect()
}

fn refused() -> Reply {
    Reply {
        bind_code: 49,
        ..Reply::default()
    }
}

#[tokio::test]
async fn the_first_user_entry_supplies_membership_names() {
    let script = Script::default();
    let provider = provider(member_of(), &script);
    script.entries(vec![
        with(
            "uid=alice",
            "MEMBEROF",
            &[
                "CN=Dev_Team,ou=groups",
                "cn=Dev_Team,ou=other",
                "ou=Ops,dc=ex",
                "not a dn",
                "cn=",
                r"cn=a\zz",
                r"cn=Smith\, John",
            ],
        ),
        with("uid=second", "memberOf", &["cn=ignored"]),
    ]);
    assert_eq!(
        names(&provider).await,
        ["Dev_Team", "Smith, John", "ou=Ops,dc=ex"]
    );
    // Neither an unknown user nor one without the attribute is an error.
    script.entries(vec![]);
    assert!(names(&provider).await.is_empty());
    script.entries(vec![entry("uid=alice")]);
    assert!(names(&provider).await.is_empty());
    assert_eq!(script.count(), 3);
    assert_eq!(
        script.searches.lock().unwrap()[0],
        ("ou=people".into(), "(uid=alice)".into())
    );
    provider.shutdown().await;
}

#[tokio::test]
async fn group_entries_are_found_by_the_users_escaped_dn() {
    let script = Script::default();
    let provider = provider(search(Some("(cn=trino_*)")), &script);
    script.entries(vec![entry(r"cn=Alice (A)\, B"), entry("uid=second")]);
    script.entries(vec![
        with("cn=x,ou=groups", "cn", &["trino_x", "alias"]),
        with("cn=y,ou=groups", "CN", &["trino_a"]),
        with("cn=z,ou=groups", "cn", &[" "]),
        entry("ou=unnamed,ou=groups"),
    ]);
    assert_eq!(
        names(&provider).await,
        ["ou=unnamed,ou=groups", "trino_a", "trino_x"]
    );
    assert_eq!(
        script.searches.lock().unwrap()[1],
        (
            "ou=groups".into(),
            r"(&(cn=trino_*)(member=cn=Alice \28A\29\5c, B))".into()
        )
    );
    script.entries(vec![]);
    assert!(names(&provider).await.is_empty());
    assert_eq!(script.count(), 3);
    provider.shutdown().await;
}

#[tokio::test]
async fn names_are_converted_before_duplicates_are_removed() {
    for (case, expected) in [
        (GroupCase::Keep, vec!["Dev", "dev"]),
        (GroupCase::Lower, vec!["dev"]),
        (GroupCase::Upper, vec!["DEV"]),
    ] {
        let script = Script::default();
        let provider = provider(
            LdapGroups {
                case,
                ..member_of()
            },
            &script,
        );
        script.entries(vec![with("uid=a", "memberOf", &["cn=dev", "cn=Dev"])]);
        assert_eq!(names(&provider).await, expected);
        provider.shutdown().await;
    }
}

/// Collects what the lookup reports, on this thread only.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_directory_that_cannot_answer_yields_no_groups_and_one_error() {
    let log = Log::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let at = |url| LdapGroups {
        connection: crate::config::LdapConnection {
            // Suppress the unrelated plaintext warning.
            force_tls: true,
            ..connection(url)
        },
        ..search(None)
    };
    let ignoring = || {
        let mut config = at("ldap://a");
        config.connection.ignore_referrals = true;
        config
    };
    let wrong_filter = LdapGroups {
        user_filter: "((uid={0}))".into(),
        ..at("ldap://a")
    };
    let user = || Reply {
        items: [entry("uid=a"), Item::Done(0, vec![])].into(),
        ..Reply::default()
    };
    let ends = |last| Reply {
        items: [with("cn=g", "cn", &["g"]), last].into(),
        ..Reply::default()
    };
    let slow = Reply {
        read_delay: Duration::from_secs(61),
        ..user()
    };
    let elsewhere = || Item::Reference(vec!["ldap://b".into()]);
    let cases: Vec<(LdapGroups, Vec<Reply>, &str)> = vec![
        (at("ldap://offline"), vec![], "transport or protocol"),
        (at("ldap://a,ldap://b"), vec![], "invalid directory address"),
        (at("ldap://a"), vec![slow], "timeout"),
        (
            at("ldap://a"),
            vec![ends(Item::Done(0, vec![])), ends(Item::Done(4, vec![]))],
            "directory result 4",
        ),
        (
            at("ldap://a"),
            vec![user(), ends(Item::Done(32, vec![]))],
            "search base not found",
        ),
        // The connection closes after the first group.
        (
            at("ldap://a"),
            vec![
                user(),
                Reply {
                    items: [with("cn=g", "cn", &["g"])].into(),
                    ..Reply::default()
                },
            ],
            "transport or protocol",
        ),
        (wrong_filter, vec![], "invalid filter condition"),
        // Only the first bind decides whether the credentials are refused.
        (
            at("ldap://a"),
            vec![user(), ends(elsewhere()), refused()],
            "transport or protocol",
        ),
        (
            at("ldap://a"),
            vec![
                user(),
                Reply {
                    items: [elsewhere(), Item::Done(0, vec![])].into(),
                    ..Reply::default()
                },
                refused(),
            ],
            "no usable target",
        ),
        (
            ignoring(),
            vec![
                user(),
                Reply {
                    items: [
                        with("cn=g", "cn", &["g"]),
                        elsewhere(),
                        Item::Done(0, vec![]),
                    ]
                    .into(),
                    ..Reply::default()
                },
            ],
            "ignored referral",
        ),
    ];
    for (config, replies, reason) in cases {
        let script = Script::default();
        let provider = provider(config, &script);
        for reply in replies {
            script.push(reply);
        }
        assert!(names(&provider).await.is_empty(), "{reason}");
        let text = String::from_utf8(std::mem::take(&mut *log.0.lock().unwrap())).unwrap();
        assert_eq!(text.lines().count(), 1, "{reason}: {text}");
        assert!(
            text.contains(" ERROR ") && text.contains(reason),
            "{reason}: {text}"
        );
        assert!(
            text.contains("alice") && !text.contains("admin-secret"),
            "{text}"
        );
        provider.shutdown().await;
    }
}

#[tokio::test]
async fn refused_credentials_are_reported_even_with_a_malformed_filter() {
    for user_filter in ["(uid={0})", "((uid={0}))"] {
        let script = Script::default();
        let provider = provider(
            LdapGroups {
                user_filter: user_filter.into(),
                ..member_of()
            },
            &script,
        );
        script.push(refused());
        assert_eq!(provider.groups("alice").await, Err(GroupFailure::Rejected));
        provider.shutdown().await;
    }
}

#[tokio::test]
async fn stopping_wakes_queued_and_running_lookups_without_granting_empty_groups() {
    for queued in [true, false] {
        let script = Script {
            gate: Some(Arc::new(Semaphore::new(0))),
            ..Script::default()
        };
        let permits = Arc::new(Semaphore::new(usize::from(!queued)));
        let provider = shared(member_of(), &script, permits.clone());
        let mut lookup = Box::pin(provider.groups("alice"));
        assert!(poll!(&mut lookup).is_pending());
        assert_eq!(script.count(), usize::from(!queued));
        provider.stop();
        assert_eq!(lookup.await, Err(GroupFailure::Unavailable));
        provider.shutdown().await;
        assert_eq!(script.connections.load(Ordering::Relaxed), 0);
        assert_eq!(permits.available_permits(), usize::from(!queued));
        assert_eq!(
            provider.groups("alice").await,
            Err(GroupFailure::Unavailable)
        );
    }
}

#[tokio::test]
async fn an_abandoned_lookup_closes_its_connection_and_returns_its_permit() {
    let script = Script {
        gate: Some(Arc::new(Semaphore::new(0))),
        ..Script::default()
    };
    let permits = Arc::new(Semaphore::new(1));
    let provider = shared(member_of(), &script, permits.clone());
    let mut lookup = Box::pin(provider.groups("alice"));
    assert!(poll!(&mut lookup).is_pending());
    assert_eq!(script.connections.load(Ordering::Relaxed), 1);
    assert_eq!(permits.available_permits(), 0);
    drop(lookup);
    assert_eq!(script.connections.load(Ordering::Relaxed), 0);
    assert_eq!(permits.available_permits(), 1);
    provider.shutdown().await;
}

#[tokio::test]
async fn lookups_wait_for_the_permits_held_by_logins() {
    let gate = Arc::new(Semaphore::new(0));
    let script = Script {
        gate: Some(gate.clone()),
        ..Script::default()
    };
    let permits = Arc::new(Semaphore::new(1));
    let logins = plugin(direct(), &script, permits.clone());
    let provider = shared(member_of(), &script, permits);
    let mut held = Box::pin(login(&logins, "bob"));
    assert!(poll!(&mut held).is_pending());
    let mut lookup = Box::pin(provider.groups("alice"));
    assert!(poll!(&mut lookup).is_pending());
    assert_eq!(script.count(), 1);
    script.entries(vec![with("uid=alice", "memberOf", &["cn=staff"])]);
    gate.add_permits(2);
    assert_eq!(held.await, DirectoryResult::Accept);
    assert_eq!(lookup.await, Ok(["staff".to_owned()].into()));
    logins.shutdown().await;
    provider.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn zero_timeouts_wait_for_a_slow_directory() {
    let script = Script::default();
    let mut config = member_of();
    config.connection.connect_timeout = Duration::ZERO;
    config.connection.read_timeout = Duration::ZERO;
    let provider = provider(config, &script);
    let day = Duration::from_secs(86_400);
    script.push(Reply {
        bind_delay: day,
        read_delay: day,
        items: [with("uid=alice", "memberOf", &["cn=staff"])].into(),
        ..Reply::default()
    });
    assert_eq!(names(&provider).await, ["staff"]);
    provider.shutdown().await;
}
