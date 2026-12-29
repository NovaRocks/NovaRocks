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

//! Read only object authorization properties. A malformed grant affects
//! necessary finalization independently of the publication evidence.
use super::auth::oauth2::object::OBJECT_KEYS;
use super::json::{JsonScanner, Key, Scalar, ScanError, ValueKind, ViewSink};
use super::minimal_view::CREDENTIAL_VALUE_LIMIT;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::collections::HashMap;

type Config = HashMap<String, String>;
#[derive(Clone, Copy)]
enum Node {
    Root,
    Config,
    Property(&'static str),
}

#[derive(Default)]
struct Sink {
    seen: bool,
    config: Config,
}

impl ViewSink for Sink {
    type Node = Node;
    type View = Config;
    fn retention_cap(&self) -> usize {
        CREDENTIAL_VALUE_LIMIT
    }
    fn root(&self) -> Node {
        Node::Root
    }
    fn open(&mut self, node: Node, kind: ValueKind) -> Result<usize, ScanError> {
        match (node, kind) {
            (Node::Root | Node::Config, ValueKind::Object) => Ok(0),
            (Node::Property(_), ValueKind::String) => Ok(CREDENTIAL_VALUE_LIMIT),
            _ => Err(ScanError::UnexpectedType("object authorization")),
        }
    }
    fn member(&mut self, node: Node, key: Key<'_>) -> Result<Option<Node>, ScanError> {
        match (node, key) {
            (Node::Root, Key::Text("config")) => {
                if std::mem::replace(&mut self.seen, true) {
                    return Err(ScanError::DuplicateField("config"));
                }
                Ok(Some(Node::Config))
            }
            (Node::Config, Key::Text(key)) => Ok(OBJECT_KEYS
                .into_iter()
                .chain(["token-expires-in-ms"])
                .find(|k| *k == key)
                .map(Node::Property)),
            _ => Ok(None),
        }
    }
    fn element(&mut self, _: Node, _: u64) -> Result<Option<Node>, ScanError> {
        Ok(None)
    }
    fn scalar(&mut self, node: Node, value: Scalar<'_>) -> Result<(), ScanError> {
        let (Node::Property(key), Scalar::Str(value)) = (node, value) else {
            return Err(ScanError::InvalidValue("object authorization"));
        };
        if self.config.insert(key.into(), value.into()).is_some() {
            return Err(ScanError::DuplicateField("object authorization"));
        }
        Ok(())
    }
    fn close(&mut self, _: Node) -> Result<(), ScanError> {
        Ok(())
    }
    fn finish(self) -> Result<Config, ScanError> {
        Ok(self.config)
    }
}

pub(crate) struct Capture(Option<JsonScanner<Sink>>);

impl Capture {
    pub(crate) fn new() -> Self {
        Self(Some(JsonScanner::new(Sink::default())))
    }
    pub(crate) fn push(&mut self, chunk: &[u8]) {
        if let Some(scanner) = &mut self.0
            && scanner.feed(chunk).is_err()
        {
            self.0 = None
        }
    }
    pub(crate) fn finish(self) -> Result<Config, ConnectorError> {
        self.0.and_then(|s| s.finish().ok()).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Invalid REST object authorization properties",
            )
        })
    }
}

pub(crate) fn parse(bytes: &[u8]) -> Result<Config, ConnectorError> {
    let mut capture = Capture::new();
    capture.push(bytes);
    capture.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn response_grants_are_top_level_only_and_independent_of_chunk_boundaries() {
        let bytes=br#"{"metadata":{"config":{"token":"unrelated"}},"config":{"credential":"ignored","token":"selected","s3.access-key-id":"ignored"}}"#;
        for i in 0..=bytes.len() {
            let mut capture = Capture::new();
            capture.push(&bytes[..i]);
            capture.push(&bytes[i..]);
            assert_eq!(
                capture.finish().unwrap(),
                HashMap::from([("token".into(), "selected".into())])
            );
        }
        assert!(parse(br#"{"config":{"token":"first","token":"second"}}"#).is_err());
    }
}
