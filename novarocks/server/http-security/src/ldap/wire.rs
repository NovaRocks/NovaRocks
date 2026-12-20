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

//! Poll the LDAP socket together with its request. No independently spawned
//! connection driver can retain a socket after a timeout or request withdrawal.

use super::directory::{Connection, Directory, Item, Query};
use async_trait::async_trait;
use futures::{
    FutureExt,
    future::{BoxFuture, Fuse},
};
use ldap3::{Ldap, LdapConnAsync, LdapConnSettings, SearchStream};
use novarocks_secret::SecretValue;
use std::{future::Future, sync::Arc};
use url::Url;

pub(super) struct Client(pub Option<Arc<rustls::ClientConfig>>);

type Driver = Fuse<BoxFuture<'static, ()>>;

struct Session {
    ldap: Ldap,
    driver: Driver,
    stream: Option<SearchStream<'static, &'static str, [&'static str; 1]>>,
}

#[async_trait]
impl Directory for Client {
    async fn connect(&self, url: &Url) -> Result<Box<dyn Connection>, ()> {
        let mut settings = LdapConnSettings::new();
        if url.scheme() == "ldaps" {
            settings = settings.set_config(self.0.clone().ok_or(())?);
        }
        let (conn, ldap) = LdapConnAsync::from_url_with_settings(settings, url)
            .await
            .map_err(|_| ())?;
        let driver = async move {
            // Transport errors also close all pending LDAP response channels.
            let _ = conn.drive().await;
        }
        .boxed()
        .fuse();
        Ok(Box::new(Session {
            ldap,
            driver,
            stream: None,
        }))
    }
}

async fn drive<T>(
    driver: &mut Driver,
    response: impl Future<Output = ldap3::result::Result<T>>,
) -> Result<T, ()> {
    tokio::pin!(response);
    tokio::select! {
        biased;
        result = &mut response => result,
        // The peer may have closed immediately after sending its response.
        // Drain that response or observe the closed channel.
        _ = driver => response.await,
    }
    .map_err(|_| ())
}

#[async_trait]
impl Connection for Session {
    async fn bind(&mut self, dn: &str, password: &SecretValue) -> Result<u32, ()> {
        let request = self.ldap.simple_bind(dn, password.expose_secret());
        Ok(drive(&mut self.driver, request).await?.rc)
    }

    async fn search(&mut self, query: &Query) -> Result<(), ()> {
        // RFC 4511 §4.5.1.8: request no attributes. Only DNs are needed.
        let request = self
            .ldap
            .streaming_search(&query.base, query.scope, &query.filter, ["1.1"]);
        self.stream = Some(drive(&mut self.driver, request).await?);
        Ok(())
    }

    async fn next(&mut self) -> Result<Item, ()> {
        let stream = self.stream.as_mut().ok_or(())?;
        loop {
            let Some(entry) = drive(&mut self.driver, stream.next()).await? else {
                let done = stream.finish().await;
                return Ok(Item::Done(done.rc, done.refs));
            };
            if entry.is_ref() {
                return Ok(Item::Reference(ldap3::parse_refs(entry.0)));
            }
            if !entry.is_intermediate() {
                return Ok(Item::Entry(ldap3::SearchEntry::construct(entry).dn));
            }
        }
    }
}
