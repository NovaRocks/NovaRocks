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
//! The file task publishes the result independently of request cancellation.

use super::key::Key;
use crate::files::FileTasks;
use novarocks_http_access::AuthenticationError;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

enum Entry {
    Loading(watch::Receiver<Option<Arc<Key>>>),
    Loaded(Arc<Key>),
}

pub(super) struct Template {
    path: String,
    entries: Arc<Mutex<HashMap<String, Entry>>>,
}

impl Template {
    pub(super) fn new(path: String) -> Self {
        Self {
            path,
            entries: Arc::default(),
        }
    }

    pub(super) async fn locate(
        &self,
        kid: Option<&str>,
        files: &FileTasks,
    ) -> Result<Option<Arc<Key>>, AuthenticationError> {
        // Trino's CharMatcher replaces one Java char (UTF-16 code unit) at a time.
        let id: String = kid
            .unwrap_or("default-key")
            .encode_utf16()
            .map(|unit| match u8::try_from(unit) {
                Ok(c) if c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-') => char::from(c),
                _ => '_',
            })
            .collect();
        let (mut receiver, start) = {
            let mut entries = self.entries.lock().expect("JWT key cache");
            match entries.get(&id) {
                Some(Entry::Loaded(key)) => return Ok(Some(key.clone())),
                Some(Entry::Loading(rx)) if rx.has_changed().is_ok() => (rx.clone(), None),
                _ => {
                    let (tx, rx) = watch::channel(None);
                    entries.insert(id.clone(), Entry::Loading(rx.clone()));
                    (rx, Some(tx))
                }
            }
        };
        if let Some(sender) = start {
            let path = self.path.replace("${KID}", &id);
            let cache = self.entries.clone();
            files
                .run(move || {
                    let key = Key::load(path.as_ref()).map(Arc::new);
                    let mut entries = cache.lock().expect("JWT key cache");
                    if let Some(key) = key.as_ref() {
                        entries.insert(id, Entry::Loaded(key.clone()));
                    } else {
                        entries.remove(&id);
                    }
                    sender.send_replace(key);
                })
                .await?;
        }
        receiver
            .changed()
            .await
            .map_err(|_| AuthenticationError::Unavailable)?;
        Ok(receiver.borrow().clone())
    }
}
