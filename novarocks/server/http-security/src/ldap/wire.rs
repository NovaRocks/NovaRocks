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

use super::directory::{Connection, Directory, Entry, Item, Request};
use async_trait::async_trait;
use futures::{
    FutureExt,
    future::{BoxFuture, Fuse},
};
use ldap3::{
    DerefAliases, Ldap, LdapConnAsync, LdapConnSettings, ResultEntry, SearchOptions, SearchStream,
    asn1::StructureTag, controls::ManageDsaIt,
};
use novarocks_secret::SecretValue;
use std::{future::Future, sync::Arc};
use url::Url;

pub(super) struct Client(pub Option<Arc<rustls::ClientConfig>>);

type Driver = Fuse<BoxFuture<'static, ()>>;

struct Session {
    ldap: Ldap,
    driver: Driver,
    stream: Option<SearchStream<'static, String, [String; 1]>>,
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

    async fn search(&mut self, request: &Request<'_>) -> Result<(), ()> {
        self.ldap
            .with_search_options(SearchOptions::new().deref(DerefAliases::Always));
        if request.manage_dsa_it {
            self.ldap.with_controls(ManageDsaIt);
        }
        // RFC 4511 §4.5.1.8: "1.1" requests no attributes.
        let attributes = [request.attribute.unwrap_or("1.1").to_owned()];
        let search =
            self.ldap
                .streaming_search(request.base, request.scope, request.filter, attributes);
        self.stream = Some(drive(&mut self.driver, search).await?);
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
                return entry_fields(entry).map(Item::Entry).ok_or(());
            }
        }
    }
}

/// Keep value order and tolerate values that are not UTF-8, which the library's
/// own conversion does not.
fn entry_fields(entry: ResultEntry) -> Option<Entry> {
    fn text(tag: StructureTag) -> Option<String> {
        Some(String::from_utf8_lossy(&tag.expect_primitive()?).into_owned())
    }
    let mut fields = entry.0.expect_constructed()?.into_iter();
    let dn = text(fields.next()?)?;
    let attributes = fields
        .next()?
        .expect_constructed()?
        .into_iter()
        .map(|attribute| {
            let mut parts = attribute.expect_constructed()?.into_iter();
            let name = text(parts.next()?)?;
            let values = parts.next()?.expect_constructed()?.into_iter();
            Some((name, values.map(text).collect::<Option<_>>()?))
        })
        .collect::<Option<_>>()?;
    Some(Entry { dn, attributes })
}
