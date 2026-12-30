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

//! A loopback LDAP server that answers from closures and records every request.

use ldap3::asn1::{PL, StructureTag, parse_tag};
use novarocks_http_security::config::LdapConnection;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    Bind {
        dn: String,
    },
    Search {
        base: String,
        /// RFC 4511 derefAliases.
        aliases: u8,
        attributes: Vec<String>,
        manage_dsa_it: bool,
        /// The concatenated octets of the filter.
        filter: Vec<u8>,
    },
}

/// Distinguished name and one attribute with its values.
pub type Entry = (&'static str, &'static str, Vec<&'static str>);
pub type Answer = dyn Fn(&Request) -> (u8, Vec<Entry>) + Send + Sync;

pub struct LdapServer {
    pub address: SocketAddr,
    requests: Arc<Mutex<Vec<Request>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for LdapServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl LdapServer {
    /// `answer` returns the result code and the entries that precede it.
    #[expect(
        clippy::disallowed_methods,
        reason = "Dropping the server aborts its accept task, whose JoinSet owns every connection."
    )]
    pub async fn start(
        answer: impl Fn(&Request) -> (u8, Vec<Entry>) + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::<Mutex<Vec<Request>>>::default();
        let seen = requests.clone();
        let task = tokio::spawn(async move {
            // Connections end with this task.
            let mut connections = tokio::task::JoinSet::new();
            let answer: Arc<Answer> = Arc::new(answer);
            while let Ok((socket, _)) = listener.accept().await {
                connections.spawn(serve(socket, answer.clone(), seen.clone()));
            }
        });
        Self {
            address,
            requests,
            task,
        }
    }

    pub fn connection(&self) -> LdapConnection {
        LdapConnection {
            url: format!("ldap://{}", self.address),
            force_tls: false,
            tls: None,
            ignore_referrals: false,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
        }
    }

    pub fn take(&self) -> Vec<Request> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

async fn serve(mut socket: TcpStream, answer: Arc<Answer>, seen: Arc<Mutex<Vec<Request>>>) {
    let mut input = Vec::new();
    loop {
        let message = loop {
            if let Ok((rest, message)) = parse_tag(&input) {
                let used = input.len() - rest.len();
                input.drain(..used);
                break message;
            }
            match socket.read_buf(&mut input).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        };
        let mut fields = children(message).into_iter();
        let id = bytes(fields.next().unwrap());
        let operation = fields.next().unwrap();
        let controls = fields.next().map(children).unwrap_or_default();
        let request = match operation.id {
            0 => {
                let mut fields = children(operation).into_iter();
                Request::Bind {
                    dn: text(fields.nth(1).unwrap()),
                }
            }
            3 => {
                let mut fields = children(operation).into_iter();
                let base = text(fields.next().unwrap());
                let aliases = bytes(fields.nth(1).unwrap())[0];
                let filter = octets(fields.nth(3).unwrap());
                Request::Search {
                    base,
                    aliases,
                    filter,
                    attributes: children(fields.next().unwrap())
                        .into_iter()
                        .map(text)
                        .collect(),
                    manage_dsa_it: controls.into_iter().any(|control| {
                        let mut fields = children(control).into_iter();
                        let manage = text(fields.next().unwrap()) == "2.16.840.1.113730.3.4.2";
                        // Criticality is absent unless it is true.
                        assert!(!manage || fields.next().is_none());
                        manage
                    }),
                }
            }
            _ => return,
        };
        let (code, entries) = answer(&request);
        let done = match request {
            Request::Bind { .. } => 0x61,
            Request::Search { .. } => 0x65,
        };
        seen.lock().unwrap().push(request);
        let reply = |body: Vec<u8>| tlv(0x30, &[tlv(2, &id), body].concat());
        let mut output = Vec::new();
        for (dn, attribute, values) in entries {
            let values: Vec<u8> = values.iter().flat_map(|v| tlv(4, v.as_bytes())).collect();
            let attribute = [tlv(4, attribute.as_bytes()), tlv(0x31, &values)].concat();
            let body = [tlv(4, dn.as_bytes()), tlv(0x30, &tlv(0x30, &attribute))].concat();
            output.extend(reply(tlv(0x64, &body)));
        }
        output.extend(reply(tlv(done, &[10, 1, code, 4, 0, 4, 0])));
        if socket.write_all(&output).await.is_err() {
            return;
        }
    }
}

fn children(tag: StructureTag) -> Vec<StructureTag> {
    match tag.payload {
        PL::C(children) => children,
        PL::P(_) => panic!("expected a constructed value"),
    }
}

fn bytes(tag: StructureTag) -> Vec<u8> {
    match tag.payload {
        PL::P(bytes) => bytes,
        PL::C(_) => panic!("expected a primitive value"),
    }
}

fn octets(tag: StructureTag) -> Vec<u8> {
    match tag.payload {
        PL::C(children) => children.into_iter().flat_map(octets).collect(),
        PL::P(bytes) => bytes,
    }
}

fn text(tag: StructureTag) -> String {
    String::from_utf8(bytes(tag)).unwrap()
}

fn tlv(tag: u8, body: &[u8]) -> Vec<u8> {
    let len = u16::try_from(body.len()).unwrap().to_be_bytes();
    [&[tag, 0x82, len[0], len[1]], body].concat()
}
