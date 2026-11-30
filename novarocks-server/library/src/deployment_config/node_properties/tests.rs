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

//! Observe the private Launcher byte values before any owner selects a text field.

use super::{PropertyError, PropertyErrorKind, read};

#[test]
fn matches_launcher_node_properties_decode_and_whitespace() {
    let input = b"# reader probe\nnode.data-dir=/tmp/caf\xc3\xa9\ncfg.path=/tmp/caf\xc3\xa9\ncfg.trim=trail  \ncfg.join=one\\\r\n    two  \ncfg.key\\:part=one\ncfg.key\\:part=last\\t  \ncfg.unicode=\\ud83d\\ude03\n";
    let properties = read(input).expect("node property file");
    let actual: Vec<_> = properties
        .iter()
        .map(|(key, entry)| (key.as_str(), entry.value.as_slice(), entry.line))
        .collect();
    assert_eq!(
        actual,
        [
            ("cfg.join", b"onetwo  ".as_slice(), 5),
            ("cfg.key:part", b"last\t  ".as_slice(), 8),
            ("cfg.path", "/tmp/café".as_bytes(), 3),
            ("cfg.trim", b"trail  ".as_slice(), 4),
            ("cfg.unicode", "��".as_bytes(), 9),
            ("node.data-dir", "/tmp/café".as_bytes(), 2),
        ]
    );
}

#[test]
fn defers_value_text_validation_and_rejects_invalid_decoded_keys() {
    let properties = read(b"node.id=\xff  \n").expect("node property bytes");
    assert_eq!(properties["node.id"].value, b"\xff  ");
    assert_eq!(properties["node.id"].line, 1);

    let Err(error) = read(b"\nnode.\xff=private-input\n") else {
        panic!("invalid property key was decoded");
    };
    assert_eq!(
        error,
        PropertyError {
            line: 2,
            kind: PropertyErrorKind::NonUtf8Key,
            key: None,
        }
    );
    assert!(!format!("{error:?}").contains("private-input"));
}
