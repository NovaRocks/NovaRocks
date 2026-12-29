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

//! Observe decoded bytes and the original property locations for diagnostics.

use super::{PropertyError, PropertyErrorKind, read};

#[test]
fn invalid_task_inputs_are_rejected_at_the_role_property_on_both_roles() {
    use crate::deployment_config::{Diagnostic, DiagnosticKind, FilePurpose};
    use crate::launch::tests::prepare_task_config;
    use novarocks_cluster_types::ClusterRole;
    let fixture = tempfile::tempdir().unwrap();
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        for (name, values) in [
            ("task.concurrency", &["0", "3", "-1", "2147483648"][..]),
            (
                "task.max-worker-threads",
                &["0", "-1", "0C", "C", "2c", "1.5C", "2147483648C"][..],
            ),
            ("task.max-drivers-per-task", &["0", "-1", "2147483648"][..]),
            ("task.min-drivers", &["0", "1C"][..]),
            ("task.min-drivers-per-task", &["-1", "2147483648"][..]),
            ("task.initial-splits-per-node", &["0", "1.5"][..]),
            (
                "task.split-concurrency-adjustment-interval",
                &["0ms", "999us", "1"][..],
            ),
        ] {
            for value in values {
                let property = format!("{name}={value}\n");
                let Err(error) = prepare_task_config(fixture.path(), role, &property, "") else {
                    panic!("accepted {property}");
                };
                let diagnostic = error.downcast_ref::<Diagnostic>().unwrap();
                assert_eq!(diagnostic.kind, DiagnosticKind::InvalidValue, "{property}");
                assert_eq!(diagnostic.source.key.as_deref(), Some(name));
                assert_eq!(diagnostic.source.purpose, FilePurpose::Server);
                assert!(diagnostic.source.line.is_some());
            }
        }
    }
}

#[test]
fn matches_java_input_stream_and_airlift_trim() {
    // Same input bytes as the Launcher test. Java's ISO-8859-1 decode maps
    // C3 A9 to two code points. Java trim drops trailing tab and spaces.
    let input = b"# reader probe\nnode.data-dir=/tmp/caf\xc3\xa9\ncfg.path=/tmp/caf\xc3\xa9\ncfg.trim=trail  \ncfg.join=one\\\r\n    two  \ncfg.key\\:part=one\ncfg.key\\:part=last\\t  \ncfg.unicode=\\ud83d\\ude03\n";
    let properties = read(input).expect("Java property file");
    let actual: Vec<_> = properties
        .iter()
        .map(|(key, entry)| (key.as_str(), entry.value.as_slice(), entry.line))
        .collect();
    assert_eq!(
        actual,
        [
            ("cfg.join", b"onetwo".as_slice(), 5),
            ("cfg.key:part", b"last".as_slice(), 8),
            ("cfg.path", "/tmp/cafÃ©".as_bytes(), 3),
            ("cfg.trim", b"trail".as_slice(), 4),
            ("cfg.unicode", "😃".as_bytes(), 9),
            ("node.data-dir", "/tmp/cafÃ©".as_bytes(), 2),
        ]
    );
}

#[test]
fn uses_decoded_keys_and_preserves_non_java_whitespace() {
    let input =
        b"! ignored \\\r  \\ name : first\r\\u0020name=\\u0000\\t\\u00a0next\\u00a0\\u001f\rbare";
    let properties = read(input).expect("Java property file");
    assert_eq!(properties.len(), 2);
    assert_eq!(properties[" name"].line, 3);
    assert_eq!(properties[" name"].value, "\u{00a0}next\u{00a0}".as_bytes());
    assert_eq!(properties["bare"].line, 4);
    assert!(properties["bare"].value.is_empty());
}

#[test]
fn reports_malformed_unicode_or_unpaired_surrogates_at_the_logical_origin() {
    for (input, kind, key) in [
        (
            b"k=literal\\\n  \\u1fg4".as_slice(),
            PropertyErrorKind::MalformedUnicodeEscape,
            Some("k"),
        ),
        (
            b"k=\\ud800".as_slice(),
            PropertyErrorKind::UnpairedSurrogate,
            Some("k"),
        ),
        (
            b"\\udc00=v".as_slice(),
            PropertyErrorKind::UnpairedSurrogate,
            None,
        ),
    ] {
        let Err(error) = read(input) else {
            panic!("invalid property was decoded");
        };
        assert_eq!(
            error,
            PropertyError {
                line: 1,
                kind,
                key: key.map(str::to_owned)
            }
        );
    }
}

#[test]
fn continues_comment_characters_after_a_nonempty_segment() {
    let properties = read(b"one = before\\\n   #data\\\r\n  !data\nfile = path\\\\\n")
        .expect("Java property file");
    assert_eq!(properties["one"].value, b"before#data!data");
    assert_eq!(properties["one"].line, 1);
    assert_eq!(properties["file"].value, b"path\\");
    assert_eq!(properties["file"].line, 4);
}
