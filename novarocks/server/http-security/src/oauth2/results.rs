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

//! One FE retains the first result for all polls of the same authorization.
use novarocks_secret::SecretValue;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

pub(super) const POLL: Duration = Duration::from_secs(10);
const EXPIRED: &str = "Authentication has timed out";
const STOPPED: &str = "Authentication service stopped";
pub(super) type Outcome = Result<SecretValue, &'static str>;

#[derive(Default)]
struct Entries {
    results: HashMap<Arc<str>, watch::Sender<Option<Outcome>>>,
    // All logins use the same challenge lifetime. Both queues stay in deadline order.
    deadlines: VecDeque<(Instant, Arc<str>)>,
    eviction: VecDeque<(Instant, Arc<str>)>,
}

impl Entries {
    fn advance(&mut self, now: Instant) -> Option<Instant> {
        while let Some((at, key)) = self.deadlines.pop_front_if(|(at, _)| *at <= now) {
            if let Some(result) = self.results.get(&key) {
                result.send_if_modified(|value| finish(value, Err(EXPIRED)));
            }
            self.eviction.push_back((at + POLL * 10, key));
        }
        while let Some((_, key)) = self.eviction.pop_front_if(|(at, _)| *at <= now) {
            self.results.remove(&key);
        }
        self.deadlines
            .front()
            .into_iter()
            .chain(self.eviction.front())
            .map(|(at, _)| *at)
            .min()
    }
}

fn finish(current: &mut Option<Outcome>, outcome: Outcome) -> bool {
    if current.is_some() {
        return false;
    }
    *current = Some(outcome);
    true
}

pub(super) struct LoginResults {
    lifetime: Duration,
    entries: Mutex<Entries>,
    changed: Notify,
    pub(super) stop: CancellationToken,
}

impl LoginResults {
    pub(super) fn new(lifetime: Duration) -> Self {
        Self {
            lifetime,
            entries: Mutex::default(),
            changed: Notify::new(),
            stop: CancellationToken::new(),
        }
    }

    fn entry<T>(
        &self,
        key: &str,
        use_result: impl FnOnce(&watch::Sender<Option<Outcome>>) -> T,
    ) -> T {
        let mut entries = self.entries.lock().expect("OAuth2 results");
        let now = Instant::now();
        entries.advance(now);
        if let Some(sender) = entries.results.get(key) {
            return use_result(sender);
        }
        let key: Arc<str> = key.into();
        entries
            .deadlines
            .push_back((now + self.lifetime, key.clone()));
        self.changed.notify_one();
        use_result(
            entries
                .results
                .entry(key)
                .or_insert_with(|| watch::channel(None).0),
        )
    }

    pub(super) fn publish(&self, key: &str, outcome: Outcome) {
        self.entry(key, |result| {
            result.send_if_modified(|value| finish(value, outcome))
        });
    }

    pub(super) async fn poll(&self, key: &str) -> Option<Outcome> {
        let mut rx = self.entry(key, watch::Sender::subscribe);
        tokio::select! {
            biased;
            _=self.stop.cancelled()=>Some(Err(STOPPED)),
            result=timeout(POLL,rx.wait_for(Option::is_some))=>match result {
                Ok(Ok(outcome))=>outcome.clone(),
                Ok(Err(_))=>Some(Err(STOPPED)),
                Err(_)=>None,
            }
        }
    }

    pub(super) async fn run(&self) {
        loop {
            let next = self
                .entries
                .lock()
                .expect("OAuth2 results")
                .advance(Instant::now());
            tokio::select! {
                biased;
                _=self.stop.cancelled()=>break,
                _=self.changed.notified()=>{},
                _=async {if let Some(at)=next {sleep_until(at).await} else {std::future::pending::<()>().await}}=>{},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cancellation_timeout_and_eviction_follow_creation_time() {
        let r = LoginResults::new(POLL * 2);
        let scenario = async {
            r.publish("deleted", Err("client finished"));
            r.publish("deleted", Ok(SecretValue::new("late")));
            assert_eq!(r.poll("deleted").await, Some(Err("client finished")));
            let token = Ok(SecretValue::new("access"));
            r.publish("ready", token.clone());
            r.publish("ready", Err("later failure"));
            assert_eq!(r.poll("ready").await, Some(token.clone()));
            assert_eq!(r.poll("pending").await, None);
            tokio::time::advance(POLL).await;
            r.publish("pending", token.clone());
            assert_eq!(r.poll("pending").await, Some(Err(EXPIRED)));
            assert_eq!(r.poll("ready").await, Some(token));
            tokio::time::advance(POLL * 10).await;
            assert_eq!(r.poll("ready").await, None);
            let stop = async {
                tokio::task::yield_now().await;
                r.stop.cancel()
            };
            let (result, ()) = tokio::join!(r.poll("waiting"), stop);
            assert_eq!(result, Some(Err(STOPPED)));
        };
        tokio::join!(r.run(), scenario);
    }

    #[tokio::test(start_paused = true)]
    async fn disconnect_only_ends_one_waiter() {
        let r = LoginResults::new(POLL * 2);
        let token = Ok(SecretValue::new("access"));
        let first = async {
            tokio::select! {
                biased;
                _=r.poll("client")=>panic!("unexpected completion"),
                _=tokio::task::yield_now()=>{}
            }
            r.publish("client", token.clone());
        };
        let (_, a, b) = tokio::join!(first, r.poll("client"), r.poll("client"));
        assert_eq!(a, Some(token.clone()));
        assert_eq!(b, Some(token.clone()));
        assert_eq!(r.poll("client").await, Some(token));
    }
}
