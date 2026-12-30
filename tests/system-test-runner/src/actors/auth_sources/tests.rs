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

//! The test clients speak directly to private fixture sockets. No production
//! authenticator, Docker image or remote service is needed for these assertions.
use super::*;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[test]
fn issuer_rotates_public_keys_and_counts_each_role_over_tls() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let tls = TlsFixture::new(dir.path())?;
    let old = SigningKey::new("first", Algorithm::Es256)?;
    let new = SigningKey::new("next", Algorithm::Es512)?;
    let mut issuer = Issuer::start(Some(&tls), &[&old])?;
    let root = reqwest::Certificate::from_der(tls.ca.as_ref())?;
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .tls_built_in_root_certs(false)
        .add_root_certificate(root)
        .timeout(Duration::from_secs(5))
        .build()?;
    let read = |role: &str| {
        client
            .get(issuer.url(role))
            .send()?
            .error_for_status()?
            .json::<serde_json::Value>()
    };
    assert_eq!(read("fe")?["keys"][0], old.jwk());
    issuer.publish(&[&new]);
    assert_eq!(read("be0")?["keys"][0]["crv"], "P-521");
    issuer.pause(true);
    thread::scope(|scope| -> Result<()> {
        let fetch = scope.spawn(|| read("paused"));
        while issuer.requests("paused") == 0 {
            ensure!(
                !fetch.is_finished(),
                "JWKS request ended before reaching the source"
            );
            thread::yield_now();
        }
        ensure!(!fetch.is_finished(), "Paused source sent an early reply");
        issuer.pause(false);
        assert_eq!(fetch.join().unwrap()?["keys"][0], new.jwk());
        Ok(())
    })?;
    issuer.reply(503, "unavailable");
    assert_eq!(client.get(issuer.url("fe")).send()?.status().as_u16(), 503);
    assert_eq!((issuer.requests("fe"), issuer.requests("be0")), (2, 1));
    issuer.close()
}

#[tokio::test]
async fn directory_holds_only_the_target_bind_and_releases_on_disconnect() -> Result<()> {
    // One RFC 4511 simple BindRequest (uid=u, password x) and BindResponse.
    const REQUEST: &[u8] = b"\x30\x12\x02\x01\x01\x60\x0d\x02\x01\x03\x04\x05uid=u\x80\x01x";
    const RESPONSE: &[u8] = b"\x30\x0c\x02\x01\x01\x61\x07\x0a\x01\x00\x04\x00\x04\x00";
    let upstream = Listener::start(None, false, |mut client| async move {
        let mut buf = [0; REQUEST.len()];
        client.read_exact(&mut buf).await?;
        assert_eq!(buf, REQUEST);
        client.write_all(RESPONSE).await?;
        Ok(())
    })?;
    let mut proxy = LdapProxy::start(upstream.address, None, false)?;
    let address = proxy.url().trim_start_matches("ldap://").to_owned();
    tokio::time::timeout(Duration::from_secs(5), async {
        for cancel in [false, true] {
            proxy.pause_bind(Some("u"));
            let mut client = TcpStream::connect(&address).await?;
            client.write_all(REQUEST).await?;
            while proxy.pending() != 1 {
                tokio::task::yield_now().await;
            }
            if !cancel {
                proxy.pause_bind(None);
                let mut response = [0; RESPONSE.len()];
                client.read_exact(&mut response).await?;
                assert_eq!(response, RESPONSE);
            }
            drop(client);
            while proxy.pending() != 0 {
                tokio::task::yield_now().await;
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    assert_eq!(proxy.binds("u"), 2);
    proxy.close()
}

#[tokio::test]
async fn directory_adds_references_unless_the_client_manages_them() -> Result<()> {
    // One SearchResultDone per request, for message IDs 1 and 2.
    let upstream = Listener::start(None, false, |mut client| async move {
        let mut buf = [0; 512];
        for id in 1.. {
            if client.read(&mut buf).await? == 0 {
                break;
            }
            let done = [0x30, 12, 2, 1, id, 0x65, 7, 10, 1, 0, 4, 0, 4, 0];
            client.write_all(&done).await?;
        }
        Ok(())
    })?;
    let mut proxy = LdapProxy::start(upstream.address, None, false)?;
    proxy.referral(Some("ldap://elsewhere"));
    let (connection, mut ldap) = ldap3::LdapConnAsync::new(&proxy.url()).await?;
    let driver = tokio::spawn(connection.drive());
    for managed in [false, true] {
        if managed {
            ldap.with_controls(ldap3::controls::ManageDsaIt);
        }
        let result = ldap
            .with_timeout(Duration::from_secs(5))
            .search(BASE, ldap3::Scope::Base, "(uid=a)", ["1.1"])
            .await?;
        // The library collects references apart from entries.
        assert_eq!(result.1.refs.is_empty(), managed);
    }
    drop(ldap);
    driver.await??;
    proxy.close()
}
