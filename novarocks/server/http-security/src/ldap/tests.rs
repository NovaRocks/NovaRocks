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

//! Observe private directory stages, transient permits and cancellation of
//! the shared future. The System tests supply real directory interactions.

use super::*;
use crate::config::{LdapBind, LdapConnection, LdapSearch};
use DirectoryResult::{Accept, DirectoryFailure, LocalUnavailable, Reject};
use async_trait::async_trait;
use directory::{Connection, Directory, Entry, Item, Request};
use futures::poll;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::time::{advance, sleep};
use url::Url;

#[derive(Default)]
pub(super) struct Reply {
    pub(super) bind_code: u32,
    pub(super) bind_delay: Duration,
    pub(super) read_delay: Duration,
    pub(super) items: VecDeque<Item>,
}

#[derive(Clone, Default)]
pub(super) struct Script {
    pub(super) replies: Arc<Mutex<VecDeque<Reply>>>,
    pub(super) binds: Arc<Mutex<Vec<String>>>,
    pub(super) searches: Arc<Mutex<Vec<(String, String)>>>,
    pub(super) urls: Arc<Mutex<Vec<String>>>,
    pub(super) connections: Arc<AtomicUsize>,
    pub(super) gate: Option<Arc<Semaphore>>,
}

impl Script {
    pub(super) fn push(&self, reply: Reply) {
        self.replies.lock().unwrap().push_back(reply);
    }

    pub(super) fn entries(&self, mut items: Vec<Item>) {
        items.push(Item::Done(0, vec![]));
        self.push(Reply {
            items: items.into(),
            ..Reply::default()
        });
    }

    pub(super) fn count(&self) -> usize {
        self.binds.lock().unwrap().len()
    }
}

struct Session {
    host: String,
    reply: Reply,
    script: Script,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.script.connections.fetch_sub(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl Directory for Script {
    async fn connect(&self, url: &Url) -> Result<Box<dyn Connection>, ()> {
        self.urls.lock().unwrap().push(url.to_string());
        let host = url.host_str().unwrap();
        if host == "offline" {
            return Err(());
        }
        self.connections.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(Session {
            host: host.to_owned(),
            reply: self.replies.lock().unwrap().pop_front().unwrap_or_default(),
            script: self.clone(),
        }))
    }
}

#[async_trait]
impl Connection for Session {
    async fn bind(&mut self, dn: &str, _: &SecretValue) -> Result<u32, ()> {
        self.script
            .binds
            .lock()
            .unwrap()
            .push(format!("{}:{dn}", self.host));
        if let Some(gate) = &self.script.gate {
            gate.acquire().await.unwrap().forget();
        }
        if !self.reply.bind_delay.is_zero() {
            sleep(self.reply.bind_delay).await;
        }
        Ok(self.reply.bind_code)
    }

    async fn search(&mut self, request: &Request<'_>) -> Result<(), ()> {
        self.script
            .searches
            .lock()
            .unwrap()
            .push((request.base.to_owned(), request.filter.to_owned()));
        Ok(())
    }

    async fn next(&mut self) -> Result<Item, ()> {
        if !self.reply.read_delay.is_zero() {
            sleep(self.reply.read_delay).await;
        }
        self.reply.items.pop_front().ok_or(())
    }
}

pub(super) fn entry(dn: &str) -> Item {
    Item::Entry(Entry {
        dn: dn.into(),
        ..Entry::default()
    })
}

fn query() -> LdapSearch {
    LdapSearch {
        base: "dc=test".into(),
        filter: "(uid=${USER})".into(),
    }
}

pub(super) fn connection(url: &str) -> LdapConnection {
    LdapConnection {
        url: url.into(),
        force_tls: false,
        tls: None,
        ignore_referrals: false,
        connect_timeout: Duration::from_secs(60),
        read_timeout: Duration::from_secs(60),
    }
}

pub(super) fn direct() -> LdapConfig {
    LdapConfig {
        connection: connection("ldap://a"),
        bind: LdapBind::Direct {
            patterns: vec!["uid=${USER}".into()],
            group: None,
        },
        cache_ttl: Duration::from_secs(3600),
    }
}

fn service() -> LdapConfig {
    LdapConfig {
        bind: LdapBind::Service {
            dn: "cn=service".into(),
            password: SecretValue::new("service"),
            search: query(),
        },
        ..direct()
    }
}

pub(super) fn plugin(
    config: LdapConfig,
    script: &Script,
    permits: Arc<Semaphore>,
) -> LdapAuthenticator {
    let mut auth =
        LdapAuthenticator::new(config, hmac::Key::new(hmac::HMAC_SHA256, &[1; 32]), permits);
    Arc::get_mut(&mut auth.servers).unwrap().directory = Box::new(script.clone());
    auth
}

fn auth(config: LdapConfig, script: &Script) -> LdapAuthenticator {
    plugin(config, script, Arc::new(Semaphore::new(200)))
}

pub(super) async fn login(auth: &LdapAuthenticator, name: &str) -> DirectoryResult {
    auth.authenticate(name, &SecretValue::new("pass")).await
}

#[tokio::test]
async fn direct_binds_keep_order_and_stop_at_the_first_group_match() {
    let script = Script::default();
    let auth = auth(
        LdapConfig {
            bind: LdapBind::Direct {
                patterns: vec![
                    "cn=${USER}".into(),
                    "ou=${USER}".into(),
                    "uid=${USER},dc=${USER}".into(),
                ],
                group: Some(query()),
            },
            ..direct()
        },
        &script,
    );
    for bad in ["", " alice", "alice\r", "a*b", "a\0b", "a(b)", "c=d"] {
        assert_eq!(login(&auth, bad).await, Reject);
    }
    assert_eq!(script.count(), 0);
    script.push(Reply {
        bind_code: 49,
        ..Reply::default()
    });
    script.entries(vec![]);
    script.push(Reply {
        items: [entry("group")].into(),
        ..Reply::default()
    });
    assert_eq!(login(&auth, "alice").await, Accept);
    assert_eq!(
        *script.binds.lock().unwrap(),
        ["a:cn=alice", "a:ou=alice", "a:uid=alice,dc=alice"]
    );
    assert_eq!(script.searches.lock().unwrap()[0].1, "(uid=alice)");
    script.push(Reply {
        bind_code: 52,
        ..Reply::default()
    });
    assert_eq!(login(&auth, "bob").await, DirectoryFailure);
    assert_eq!(script.count(), 4);
    auth.shutdown().await;
}

#[tokio::test]
async fn service_binds_require_a_complete_unique_dn_and_reject_wrong_passwords() {
    let script = Script::default();
    let auth = auth(service(), &script);
    script.push(Reply {
        bind_code: 49,
        ..Reply::default()
    });
    assert_eq!(login(&auth, "a").await, Reject);
    script.entries(vec![]);
    assert_eq!(login(&auth, "a").await, Reject);
    script.entries(vec![entry("uid=a"), entry("uid=b")]);
    assert_eq!(login(&auth, "a").await, Reject);
    assert_eq!(script.count(), 3);
    script.entries(vec![entry("uid=a")]);
    script.push(Reply {
        bind_code: 49,
        ..Reply::default()
    });
    assert_eq!(login(&auth, "a").await, Reject);
    script.entries(vec![entry("uid=a"), entry("uid=a")]);
    assert_eq!(login(&auth, "a").await, Accept);
    assert_eq!(script.count(), 7);
    assert_eq!(script.binds.lock().unwrap().last().unwrap(), "a:uid=a");
    auth.shutdown().await;
}

#[tokio::test]
async fn service_search_follows_each_group_and_one_usable_uri_per_group() {
    let script = Script::default();
    let auth = auth(service(), &script);
    script.entries(vec![
        entry("uid=a"),
        Item::Reference(vec![
            "ldap://offline".into(),
            "ldap://b/dc=other??sub?%28uid%3Da%29".into(),
            "ldap://unused".into(),
        ]),
        Item::Reference(vec!["ldap://c".into()]),
    ]);
    script.entries(vec![entry("uid=a")]);
    script.entries(vec![entry("uid=b")]);
    assert_eq!(login(&auth, "a").await, Reject);
    assert_eq!(
        *script.binds.lock().unwrap(),
        ["a:cn=service", "b:cn=service", "c:cn=service"]
    );
    assert_eq!(
        script.searches.lock().unwrap()[1],
        ("dc=other".into(), "(uid=a)".into())
    );
    script.entries(vec![
        entry("uid=a"),
        Item::Reference(vec!["ldap://b".into()]),
    ]);
    script.entries(vec![entry("uid=a")]);
    assert_eq!(login(&auth, "a").await, Accept);
    assert_eq!(script.count(), 6);
    auth.shutdown().await;
}

#[tokio::test]
async fn incomplete_search_and_required_referral_failures_never_publish() {
    let script = Script::default();
    let plugin = auth(service(), &script);
    for last in [
        Item::Done(4, vec![]),
        Item::Reference(vec!["ldap://offline".into()]),
        Item::Reference(vec!["ldap://a".into()]),
    ] {
        script.entries(vec![entry("uid=a"), last]);
        assert_eq!(login(&plugin, "a").await, DirectoryFailure);
    }
    script.push(Reply {
        items: [entry("uid=a")].into(),
        ..Reply::default()
    });
    assert_eq!(login(&plugin, "a").await, DirectoryFailure);
    assert_eq!(script.count(), 4);
    assert!(plugin.state.lock().unwrap().accepted.is_empty());
    plugin.shutdown().await;
    let ignore = auth(
        LdapConfig {
            connection: LdapConnection {
                ignore_referrals: true,
                ..connection("ldap://a")
            },
            ..service()
        },
        &script,
    );
    script.entries(vec![
        entry("uid=a"),
        Item::Done(10, vec!["ldap://b".into()]),
    ]);
    assert_eq!(login(&ignore, "a").await, DirectoryFailure);
    assert_eq!(script.count(), 5);
    script.entries(vec![
        entry("uid=a"),
        Item::Reference(vec!["ldap://b".into()]),
    ]);
    assert_eq!(login(&ignore, "a").await, DirectoryFailure);
    assert_eq!(script.count(), 6);
    ignore.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn service_bind_user_bind_and_search_each_use_their_own_timer() {
    let short = Duration::from_secs(1);
    let delay = Duration::from_secs(2);
    let long = Duration::from_secs(3);
    for (service_delay, read_delay, user_delay, connect_timeout, read_timeout, expected) in [
        (
            delay,
            Duration::ZERO,
            Duration::ZERO,
            short,
            long,
            DirectoryFailure,
        ),
        (
            Duration::ZERO,
            Duration::ZERO,
            delay,
            short,
            long,
            DirectoryFailure,
        ),
        (
            Duration::ZERO,
            delay,
            Duration::ZERO,
            long,
            short,
            DirectoryFailure,
        ),
        (delay, Duration::ZERO, delay, long, short, Accept),
        (Duration::ZERO, delay, Duration::ZERO, short, long, Accept),
    ] {
        let script = Script::default();
        let plugin = auth(
            LdapConfig {
                connection: LdapConnection {
                    connect_timeout,
                    read_timeout,
                    ..connection("ldap://a")
                },
                ..service()
            },
            &script,
        );
        script.push(Reply {
            bind_delay: service_delay,
            read_delay,
            items: [entry("uid=a"), Item::Done(0, vec![])].into(),
            ..Reply::default()
        });
        script.push(Reply {
            bind_delay: user_delay,
            ..Reply::default()
        });
        assert_eq!(login(&plugin, "a").await, expected);
        assert_eq!(script.connections.load(Ordering::Relaxed), 0);
        plugin.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn successful_credentials_expire_from_write_and_are_private_to_a_plugin() {
    let script = Script::default();
    let first = auth(direct(), &script);
    let second = auth(direct(), &script);
    assert_eq!(login(&first, "a").await, Accept);
    assert_eq!(login(&second, "a").await, Accept);
    assert_eq!(
        first.authenticate("a", &SecretValue::new("other")).await,
        Accept
    );
    assert_eq!(script.count(), 3);
    advance(Duration::from_secs(3500)).await;
    assert_eq!(login(&first, "a").await, Accept);
    assert_eq!(script.count(), 3);
    advance(Duration::from_secs(101)).await;
    tokio::task::yield_now().await;
    assert!(second.state.lock().unwrap().accepted.is_empty());
    assert!(first.state.lock().unwrap().expiry.is_empty());
    assert_eq!(login(&first, "a").await, Accept);
    assert_eq!(script.count(), 4);
    first.shutdown().await;
    second.shutdown().await;
}

#[tokio::test]
async fn cancelling_one_waiter_keeps_the_same_queue_entry_and_bind_even_without_cache() {
    for queued in [true, false] {
        let gate = Arc::new(Semaphore::new(0));
        let script = Script {
            gate: Some(gate.clone()),
            ..Script::default()
        };
        let permits = Arc::new(Semaphore::new(usize::from(!queued)));
        let auth = plugin(
            LdapConfig {
                cache_ttl: Duration::ZERO,
                ..direct()
            },
            &script,
            permits.clone(),
        );
        let mut first = Box::pin(login(&auth, "a"));
        let mut second = Box::pin(login(&auth, "a"));
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert_eq!(script.count(), usize::from(!queued));
        drop(first);
        assert_eq!(auth.state.lock().unwrap().pending.len(), 1);
        if queued {
            permits.add_permits(1);
        }
        gate.add_permits(2);
        assert_eq!(second.await, Accept);
        assert_eq!(script.count(), 1);
        assert_eq!(permits.available_permits(), 1);
        assert!(auth.state.lock().unwrap().pending.is_empty());
        assert_eq!(login(&auth, "a").await, Accept);
        assert_eq!(script.count(), 2);
        auth.shutdown().await;
    }
}

#[tokio::test]
async fn final_withdrawal_discards_queued_and_connected_work_without_caching() {
    for queued in [true, false] {
        let gate = Arc::new(Semaphore::new(0));
        let script = Script {
            gate: Some(gate.clone()),
            ..Script::default()
        };
        let permits = Arc::new(Semaphore::new(usize::from(!queued)));
        let auth = plugin(direct(), &script, permits.clone());
        let mut first = Box::pin(login(&auth, "a"));
        let mut second = Box::pin(login(&auth, "a"));
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        drop(first);
        drop(second);
        assert_eq!(script.connections.load(Ordering::Relaxed), 0);
        assert!(auth.state.lock().unwrap().pending.is_empty());
        assert!(auth.tasks.is_empty());
        if queued {
            permits.add_permits(1);
        }
        assert_eq!(permits.available_permits(), 1);
        gate.add_permits(1);
        assert_eq!(login(&auth, "a").await, Accept);
        assert_eq!(script.count(), 1 + usize::from(!queued));
        auth.shutdown().await;
    }
}

#[tokio::test]
async fn two_plugins_share_the_role_permits_and_stop_wakes_all_waiters() {
    let gate = Arc::new(Semaphore::new(1));
    let script = Script {
        gate: Some(gate),
        ..Script::default()
    };
    let permits = Arc::new(Semaphore::new(200));
    let a = plugin(direct(), &script, permits.clone());
    let b = plugin(direct(), &script, permits.clone());
    assert_eq!(login(&a, "cached").await, Accept);
    let users: Vec<_> = (0..200).map(|i| i.to_string()).collect();
    let mut active = Vec::new();
    for (i, name) in users.iter().enumerate() {
        let mut request = Box::pin(login(if i % 2 == 0 { &a } else { &b }, name));
        assert!(poll!(&mut request).is_pending());
        active.push(request);
        if i % 20 == 0 {
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(script.connections.load(Ordering::Relaxed), 200);
    assert_eq!(permits.available_permits(), 0);
    let mut queued = Box::pin(login(&a, "queued"));
    assert!(poll!(&mut queued).is_pending());
    assert_eq!(login(&a, "cached").await, Accept);
    drop(queued);
    let mut waiting = Box::pin(login(&a, "waiting"));
    assert!(poll!(&mut waiting).is_pending());
    a.stop();
    assert_eq!(waiting.await, LocalUnavailable);
    drop(active.pop());
    assert_eq!(permits.available_permits(), 1);
    assert_eq!(script.count(), 201);
    b.stop();
    for request in active {
        assert_eq!(request.await, LocalUnavailable);
    }
    assert_eq!(login(&a, "cached").await, LocalUnavailable);
    a.shutdown().await;
    b.shutdown().await;
    assert_eq!(script.connections.load(Ordering::Relaxed), 0);
    assert_eq!(permits.available_permits(), 200);
    assert_eq!(script.count(), 201);
}

fn service_at(url: &str) -> LdapConfig {
    LdapConfig {
        connection: connection(url),
        ..service()
    }
}

#[tokio::test]
async fn servers_are_tried_in_order_until_one_answers_the_bind() {
    let script = Script::default();
    let login_at = async |url| {
        let auth = auth(service_at(url), &script);
        let result = login(&auth, "a").await;
        auth.shutdown().await;
        (result, std::mem::take(&mut *script.binds.lock().unwrap()))
    };
    // Unreachable and failing servers are skipped, for each connection alike.
    script.push(Reply {
        bind_code: 52,
        ..Reply::default()
    });
    script.entries(vec![entry("uid=a")]);
    let (result, binds) = login_at("ldap://offline ldap://b ldap://c").await;
    assert_eq!(result, Accept);
    assert_eq!(binds, ["b:cn=service", "c:cn=service", "b:uid=a"]);
    // Refused credentials and failed searches do not reach the next server.
    script.push(Reply {
        bind_code: 49,
        ..Reply::default()
    });
    assert_eq!(login_at("ldap://a ldap://b").await.0, Reject);
    script.entries(vec![Item::Done(32, vec![])]);
    let (result, binds) = login_at("ldap://a ldap://b").await;
    assert_eq!((result, binds.len()), (DirectoryFailure, 1));
    // The whole value is checked on first use.
    let (result, binds) = login_at("ldap://a,ldap://b").await;
    assert_eq!((result, binds.len()), (DirectoryFailure, 0));
}

#[tokio::test]
async fn an_address_path_roots_every_search_but_not_a_referral() {
    let script = Script::default();
    let auth = auth(service_at("ldap://a/dc=root"), &script);
    script.entries(vec![Item::Reference(vec!["ldap://b/dc=other".into()])]);
    script.entries(vec![entry("uid=a")]);
    assert_eq!(login(&auth, "a").await, Accept);
    let bases: Vec<_> = script.searches.lock().unwrap().drain(..).collect();
    assert_eq!(bases[0].0, "dc=test,dc=root");
    assert_eq!(bases[1].0, "dc=other");
    auth.shutdown().await;
}

#[tokio::test]
async fn configured_certificates_secure_addresses_and_referrals() {
    for (force_tls, expected) in [
        (true, ["ldaps://a:389", "ldaps://b:389", "ldaps://c:1636"]),
        (false, ["ldap://a", "ldap://b", "ldaps://c:1636"]),
    ] {
        let script = Script::default();
        let mut config = service();
        config.connection.force_tls = force_tls;
        let auth = auth(config, &script);
        script.entries(vec![
            entry("uid=a"),
            Item::Reference(vec!["ldap://b".into()]),
            Item::Reference(vec!["ldaps://c:1636".into()]),
        ]);
        script.entries(vec![]);
        script.entries(vec![]);
        assert_eq!(login(&auth, "a").await, Accept);
        assert_eq!(script.urls.lock().unwrap()[..3], expected);
        auth.shutdown().await;
    }
}

#[tokio::test]
async fn an_ignored_referral_matters_only_when_the_whole_result_is_needed() {
    let script = Script::default();
    let mut config = direct();
    config.connection.ignore_referrals = true;
    config.bind = LdapBind::Direct {
        patterns: vec!["uid=${USER}".into()],
        group: Some(query()),
    };
    let auth = auth(config, &script);
    script.entries(vec![
        Item::Reference(vec!["ldap://b".into()]),
        entry("cn=group"),
    ]);
    assert_eq!(login(&auth, "a").await, Accept);
    script.entries(vec![Item::Reference(vec!["ldap://b".into()])]);
    assert_eq!(login(&auth, "b").await, DirectoryFailure);
    assert_eq!(script.count(), 2);
    auth.shutdown().await;
}

#[tokio::test]
async fn an_abandoned_referral_target_leaves_no_entries() {
    let script = Script::default();
    let auth = auth(service(), &script);
    script.entries(vec![Item::Reference(vec![
        "ldap://b".into(),
        "ldap://c".into(),
    ])]);
    // The first target fails after sending another user.
    script.push(Reply {
        items: [entry("uid=other"), Item::Done(51, vec![])].into(),
        ..Reply::default()
    });
    script.entries(vec![entry("uid=a")]);
    assert_eq!(login(&auth, "a").await, Accept);
    assert_eq!(script.binds.lock().unwrap().last().unwrap(), "a:uid=a");
    auth.shutdown().await;
}

#[tokio::test]
async fn a_filter_is_checked_after_the_bind_and_accepts_extra_parentheses() {
    let script = Script::default();
    let login_with = async |filter: &str| {
        let mut config = service();
        let LdapBind::Service { search, .. } = &mut config.bind else {
            unreachable!()
        };
        search.filter = filter.into();
        let auth = auth(config, &script);
        let result = login(&auth, "a").await;
        auth.shutdown().await;
        result
    };
    script.entries(vec![entry("uid=a")]);
    assert_eq!(login_with("(&((uid=${USER})) (cn=x) )").await, Accept);
    assert_eq!(script.searches.lock().unwrap()[0].1, "(&(uid=a)(cn=x))");
    assert_eq!(login_with("((uid=${USER}))").await, DirectoryFailure);
    assert_eq!(script.count(), 3);
    script.push(Reply {
        bind_code: 49,
        ..Reply::default()
    });
    assert_eq!(login_with("((uid=${USER}))").await, Reject);
}
