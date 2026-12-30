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

//! The directory owns all real credential decisions. The LDAP proxy uses the
//! client's BER codec to hold replies, inject referrals and count cold binds.
use super::{Connection, Listener, TlsFixture, docker::Container};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Buf, BytesMut};
use ldap3::asn1::{PL, StructureTag, TagClass, parse_tag, write};
use std::{
    collections::BTreeMap,
    fmt::Write,
    fs,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::watch,
};

pub(crate) const BASE: &str = "dc=auth,dc=test";
/// Users of the group lookups. `alice` is present only as an alias.
pub(crate) const PEOPLE: &str = "ou=people,dc=auth,dc=test";
/// The credential of `uid=lookup`, which appears nowhere else.
pub(crate) const LOOKUP_PASSWORD: &str = "lookup-7d41f0c2";
const CONFIG: &str = r#"include /etc/ldap/schema/core.schema
include /etc/ldap/schema/cosine.schema
include /etc/ldap/schema/inetorgperson.schema
attributetype ( 1.2.840.113556.1.2.102 NAME 'memberOf'
  EQUALITY distinguishedNameMatch SYNTAX 1.3.6.1.4.1.1466.115.121.1.12 )
objectclass ( 1.3.6.1.4.1.32473.1.1 NAME 'groupMember' SUP top AUXILIARY MAY memberOf )
pidfile /tmp/slapd.pid
argsfile /tmp/slapd.args
modulepath /usr/lib/ldap
moduleload back_mdb
database mdb
suffix "dc=auth,dc=test"
rootdn "uid=service,dc=auth,dc=test"
directory /tmp/db
access to attrs=userPassword by anonymous auth by * none
access to * by users read by * none
"#;

/// Group entries, and the same memberships as attributes of their users. The
/// server stores no malformed names, so unit tests cover those.
const GROUPS: &str = r"dn: ou=people,dc=auth,dc=test
objectClass: organizationalUnit
ou: people

dn: ou=groups,dc=auth,dc=test
objectClass: organizationalUnit
ou: groups

dn: uid=alice,ou=people,dc=auth,dc=test
objectClass: alias
objectClass: extensibleObject
uid: alice
aliasedObjectName: uid=alice,dc=auth,dc=test

dn: uid=carol,ou=people,dc=auth,dc=test
objectClass: inetOrgPerson
objectClass: groupMember
uid: carol
cn: carol
sn: carol
memberOf: cn=trino_analysts,ou=groups,dc=auth,dc=test
memberOf: cn=trino_admins,ou=groups,dc=auth,dc=test

dn: uid=erin,ou=people,dc=auth,dc=test
objectClass: inetOrgPerson
uid: erin
cn: erin
sn: erin

dn: cn=trino_analysts,ou=groups,dc=auth,dc=test
objectClass: groupOfNames
cn: trino_analysts
member: uid=service,dc=auth,dc=test
member: uid=alice,dc=auth,dc=test
member: uid=carol,ou=people,dc=auth,dc=test

dn: cn=trino_admins,ou=groups,dc=auth,dc=test
objectClass: groupOfNames
cn: trino_admins
member: uid=carol,ou=people,dc=auth,dc=test

dn: cn=Staff,ou=groups,dc=auth,dc=test
objectClass: groupOfNames
cn: Staff
member: uid=alice,dc=auth,dc=test

dn: ou=Ops,ou=groups,dc=auth,dc=test
objectClass: organizationalUnit
objectClass: extensibleObject
ou: Ops
member: uid=alice,dc=auth,dc=test

";
const ALICE_GROUPS: &str = r"objectClass: groupMember
memberOf: cn=trino_analysts,ou=groups,dc=auth,dc=test
memberOf: CN=Staff,ou=groups,dc=auth,dc=test
memberOf: cn=Smith\, John,ou=groups,dc=auth,dc=test
memberOf: ou=aa+cn=Multi2,ou=groups,dc=auth,dc=test
memberOf: ou=Ops,ou=groups,dc=auth,dc=test
";

const START: &str = r#"set -eu
mkdir /tmp/db
slapadd -f /input/slapd.conf -l /input/users.ldif
exec slapd -d 0 -f /input/slapd.conf -h ldap://0.0.0.0:1389/"#;

pub(crate) struct Directory {
    container: Container,
    image: String,
    id: String,
    address: SocketAddr,
    files: TempDir,
}

impl Directory {
    pub(crate) fn start(
        root: &Path,
        image: &str,
        password: &str,
        deadline: Instant,
    ) -> Result<Self> {
        let files = tempfile::tempdir()?;
        fs::write(files.path().join("slapd.conf"), CONFIG)?;
        fs::write(files.path().join("password"), password)?;
        let mut entries = format!("dn: {BASE}\nobjectClass: domain\ndc: auth\n\n");
        for name in ["service", "lookup", "alice", "bob"]
            .into_iter()
            .map(String::from)
            .chain((0..205).map(|n| format!("cold{n}")))
        {
            let (password, groups) = match name.as_str() {
                "lookup" => (LOOKUP_PASSWORD, ""),
                "alice" => (password, ALICE_GROUPS),
                _ => (password, ""),
            };
            writeln!(
                entries,
                "dn: uid={name},{BASE}\nobjectClass: inetOrgPerson\n{groups}uid: {name}\ncn: {name}\nsn: {name}\ndescription: member\nuserPassword:: {}\n",
                STANDARD.encode(password)
            )?;
        }
        entries.push_str(GROUPS);
        fs::write(files.path().join("users.ldif"), entries)?;
        let mount = format!(
            "type=bind,src={},dst=/input,readonly",
            files.path().canonicalize()?.display()
        );
        let (container, id) = Container::start(
            root,
            &[
                "-d",
                "--publish",
                "127.0.0.1::1389",
                "--mount",
                &mount,
                "--entrypoint",
                "/bin/sh",
                image,
                "-c",
                START,
            ],
            deadline,
        )?;
        let endpoint = container.command(&["port", &id, "1389/tcp"], deadline)?;
        let address = endpoint.parse::<SocketAddr>()?;
        ensure!(address.ip().is_loopback());
        // A Docker-published TCP port may accept before slapd has loaded the database.
        let wait_for_directory = r#"
          until ldapsearch -LLL -x -H ldap://127.0.0.1:1389 -D uid=service,dc=auth,dc=test -y /input/password -b uid=cold204,dc=auth,dc=test -s base dn >/dev/null 2>&1; do sleep 0.1; done
        "#;
        container.command(
            &["exec", &id, "/bin/sh", "-ec", wait_for_directory],
            deadline,
        )?;
        Ok(Self {
            container,
            image: image.to_owned(),
            id,
            address,
            files,
        })
    }

    pub(crate) fn proxy(
        &self,
        tls: Option<&TlsFixture>,
        require_client: bool,
    ) -> Result<LdapProxy> {
        LdapProxy::start(self.address, tls, require_client)
    }

    pub(crate) fn set_member(&self, user: &str, member: bool, deadline: Instant) -> Result<()> {
        ensure!(user.bytes().all(|b| b.is_ascii_alphanumeric()));
        let group = if member { "member" } else { "revoked" };
        self.modify(
            &format!("dn: uid={user},{BASE}\nchangetype: modify\nreplace: description\ndescription: {group}\n"),
            deadline,
        )
    }

    /// Add `dn` to a group entry or remove it.
    pub(crate) fn set_group_member(
        &self,
        group: &str,
        dn: &str,
        member: bool,
        deadline: Instant,
    ) -> Result<()> {
        let action = if member { "add" } else { "delete" };
        self.modify(
            &format!("dn: cn={group},ou=groups,{BASE}\nchangetype: modify\n{action}: member\nmember: {dn}\n"),
            deadline,
        )
    }

    /// The image also provides OpenSSL.
    pub(crate) fn image(&self) -> &str {
        &self.image
    }

    fn modify(&self, change: &str, deadline: Instant) -> Result<()> {
        let filename = format!("{}.ldif", uuid::Uuid::now_v7());
        fs::write(self.files.path().join(&filename), change)?;
        self.container.command(
            &[
                "exec",
                &self.id,
                "ldapmodify",
                "-x",
                "-H",
                "ldap://127.0.0.1:1389",
                "-D",
                "uid=service,dc=auth,dc=test",
                "-y",
                "/input/password",
                "-f",
                &format!("/input/{filename}"),
            ],
            deadline,
        )?;
        Ok(())
    }
    pub(crate) fn close(&mut self) -> Result<()> {
        self.container.close()
    }
}

#[derive(Default, Clone)]
struct Controls {
    paused: Option<String>,
    reject: Option<String>,
    pause_search: bool,
    offline: bool,
    referral: Option<String>,
    different_dn: bool,
}
#[derive(Default)]
struct State {
    controls: watch::Sender<Controls>,
    binds: Mutex<BTreeMap<String, usize>>,
    searches: AtomicUsize,
    pending: AtomicUsize,
}

pub(crate) struct LdapProxy {
    listener: Listener,
    tls: bool,
    state: Arc<State>,
}

impl LdapProxy {
    pub(super) fn start(
        address: SocketAddr,
        tls: Option<&TlsFixture>,
        require_client: bool,
    ) -> Result<Self> {
        let state = Arc::new(State::default());
        let shared = state.clone();
        let listener = Listener::start(tls, require_client, move |client| {
            forward(client, address, shared.clone())
        })?;
        Ok(Self {
            listener,
            tls: tls.is_some(),
            state,
        })
    }
    pub(crate) fn url(&self) -> String {
        format!(
            "{}://{}",
            if self.tls { "ldaps" } else { "ldap" },
            self.listener.address
        )
    }
    pub(crate) fn pause_bind(&self, prefix: Option<&str>) {
        self.state
            .controls
            .send_modify(|c| c.paused = prefix.map(str::to_owned));
    }
    pub(crate) fn reject_bind(&self, prefix: Option<&str>) {
        self.state
            .controls
            .send_modify(|c| c.reject = prefix.map(str::to_owned));
    }
    pub(crate) fn pause_search(&self, paused: bool) {
        self.state.controls.send_modify(|c| c.pause_search = paused);
    }
    pub(crate) fn offline(&self, offline: bool) {
        self.state.controls.send_modify(|c| c.offline = offline);
    }
    pub(crate) fn referral(&self, url: Option<&str>) {
        self.state
            .controls
            .send_modify(|c| c.referral = url.map(str::to_owned));
    }
    pub(crate) fn different_dn(&self, value: bool) {
        self.state.controls.send_modify(|c| c.different_dn = value);
    }
    pub(crate) fn binds(&self, user: &str) -> usize {
        self.state
            .binds
            .lock()
            .unwrap()
            .get(user)
            .copied()
            .unwrap_or_default()
    }
    pub(crate) fn searches(&self) -> usize {
        self.state.searches.load(Ordering::SeqCst)
    }
    pub(crate) fn pending(&self) -> usize {
        self.state.pending.load(Ordering::SeqCst)
    }
    pub(crate) fn close(&mut self) -> Result<()> {
        self.listener.close()
    }
}

struct Pending<'a>(&'a AtomicUsize);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Frames<S> {
    stream: S,
    buffer: BytesMut,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Frames<S> {
    fn new(stream: S) -> Self {
        Self {
            stream,
            buffer: BytesMut::new(),
        }
    }
    async fn next(&mut self) -> Result<Vec<StructureTag>> {
        loop {
            if let Ok((rest, tag)) = parse_tag(&self.buffer) {
                self.buffer.advance(self.buffer.len() - rest.len());
                let parts = tag.expect_constructed().context("Expected LDAP sequence")?;
                ensure!(parts.len() >= 2);
                return Ok(parts);
            }
            ensure!(
                self.stream.read_buf(&mut self.buffer).await? != 0,
                "LDAP stream closed"
            );
        }
    }

    async fn send(&mut self, parts: Vec<StructureTag>) -> Result<()> {
        let mut encoded = BytesMut::new();
        write::encode_into(
            &mut encoded,
            StructureTag {
                class: TagClass::Universal,
                id: 16,
                payload: PL::C(parts),
            },
        )?;
        self.stream.write_all(&encoded).await?;
        Ok(())
    }

    async fn wait(&mut self, state: &State, held: impl Fn(&Controls) -> bool) -> Result<()> {
        let mut control = state.controls.subscribe();
        if !held(&control.borrow()) {
            return Ok(());
        }
        // A disconnected waiter must not occupy a proxy slot indefinitely.
        tokio::select! {
            changed=control.wait_for(|c|c.offline || !held(c))=>ensure!(!changed?.offline),
            _=self.next()=>anyhow::bail!("Client cancelled held LDAP reply"),
        }
        Ok(())
    }
}

fn field(value: &mut StructureTag, index: usize) -> Result<&mut Vec<u8>> {
    let PL::C(parts) = &mut value.payload else {
        anyhow::bail!("Expected LDAP operation")
    };
    let Some(StructureTag {
        payload: PL::P(bytes),
        ..
    }) = parts.get_mut(index)
    else {
        anyhow::bail!("Expected LDAP field")
    };
    Ok(bytes)
}

/// RFC 3296: the client asks for referral objects as ordinary entries, so a
/// server does not generate references.
fn manages_dsa_it(request: &[StructureTag]) -> bool {
    let Some(StructureTag {
        payload: PL::C(controls),
        ..
    }) = request.get(2)
    else {
        return false;
    };
    controls.iter().any(|control| {
        matches!(&control.payload, PL::C(fields)
            if matches!(fields.first(), Some(StructureTag { payload: PL::P(oid), .. })
                if oid == b"2.16.840.1.113730.3.4.2"))
    })
}

async fn forward(stream: Connection, address: SocketAddr, state: Arc<State>) -> Result<()> {
    if state.controls.borrow().offline {
        return Ok(());
    }
    let mut client = Frames::new(stream);
    let mut server = Frames::new(TcpStream::connect(address).await?);
    loop {
        let mut request = client.next().await?;
        match request[1].id {
            0 => {
                let name = std::str::from_utf8(field(&mut request[1], 1)?)?
                    .split(',')
                    .next()
                    .unwrap_or_default()
                    .trim_start_matches("uid=")
                    .to_owned();
                *state.binds.lock().unwrap().entry(name.clone()).or_default() += 1;
                if state
                    .controls
                    .borrow()
                    .reject
                    .as_ref()
                    .is_some_and(|p| name.starts_with(p))
                {
                    // Still obtain an actual invalidCredentials reply from slapd.
                    field(&mut request[1], 2)?.extend_from_slice(b"-rejected");
                }
                server.send(request).await?;
                let response = server.next().await?;
                ensure!(response[1].id == 1);
                state.pending.fetch_add(1, Ordering::SeqCst);
                let _pending = Pending(&state.pending);
                client
                    .wait(&state, |c| {
                        c.paused.as_ref().is_some_and(|p| name.starts_with(p))
                    })
                    .await?;
                client.send(response).await?;
            }
            3 => {
                state.searches.fetch_add(1, Ordering::SeqCst);
                let manage_dsa_it = manages_dsa_it(&request);
                server.send(request).await?;
                client.wait(&state, |c| c.pause_search).await?;
                loop {
                    let mut response = server.next().await?;
                    let settings = state.controls.borrow().clone();
                    let done = response[1].id == 5;
                    if response[1].id == 4 && settings.different_dn {
                        *field(&mut response[1], 0)? = format!("uid=alic2,{BASE}").into_bytes();
                    }
                    if done
                        && !manage_dsa_it
                        && let Some(url) = settings.referral
                    {
                        let target = StructureTag {
                            class: TagClass::Universal,
                            id: 4,
                            payload: PL::P(format!("{url}/{BASE}??sub").into_bytes()),
                        };
                        let reference = StructureTag {
                            class: TagClass::Application,
                            id: 19,
                            payload: PL::C(vec![target]),
                        };
                        client.send(vec![response[0].clone(), reference]).await?;
                    }
                    client.send(response).await?;
                    if done {
                        break;
                    }
                }
            }
            2 => {
                server.send(request).await?;
                client.stream.shutdown().await?;
                return Ok(());
            }
            _ => anyhow::bail!("Unexpected operation in password directory"),
        }
    }
}
