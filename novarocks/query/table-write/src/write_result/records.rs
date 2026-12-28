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

use super::*;
pub(super) struct Row {
    pub(super) kind: i8,
    pub(super) target: Option<i32>,
    pub(super) row_count: Option<i64>,
    pub(super) fragment: Option<Vec<u8>>,
    pub(super) ordinal: usize,
    pub(super) body: Option<Vec<u8>>,
}

pub(super) fn summary(row_count: i64) -> Row {
    Row {
        kind: RootRowKind::ROW_COUNT,
        target: None,
        row_count: Some(row_count),
        fragment: None,
        ordinal: 0,
        body: None,
    }
}

/// Backend record encoder with the original session's real outer envelope.
#[cfg(novarocks_dev_controls)]
pub fn component_write_body(fragment: Vec<u8>) -> Vec<u8> {
    [fragment_record(fragment), row_count_record(3)].concat()
}

pub fn row_count_record(rows: i64) -> Vec<u8> {
    records(vec![summary(rows)]).pop().unwrap()
}

pub fn fragment_record(fragment: Vec<u8>) -> Vec<u8> {
    records(vec![Row {
        kind: RootRowKind::PREPARED_FRAGMENT,
        target: Some(0),
        row_count: None,
        fragment: Some(fragment),
        ordinal: 0,
        body: None,
    }])
    .pop()
    .unwrap()
}

// Construct the documented payload independently of the Worker cursor.
pub(super) fn records(rows: Vec<Row>) -> Vec<Vec<u8>> {
    use novarocks_rpc_codec::root_write_commit_codec::WriteCommitRecordHeader as Header;
    let mut stream = Vec::new();
    for row in rows {
        match row.kind {
            RootRowKind::ROW_COUNT => stream.extend(
                Header::row_count_record(row.row_count.unwrap())
                    .unwrap()
                    .bytes(),
            ),
            RootRowKind::PREPARED_FRAGMENT => {
                let payload = row.fragment.unwrap();
                stream.extend(
                    Header::fragment(row.target.unwrap(), payload.len())
                        .unwrap()
                        .bytes(),
                );
                stream.extend(payload);
            }
            RootRowKind::ARTIFACT_DRAFT => {
                let body = row.body.unwrap();
                stream.extend(
                    Header::artifact(row.target.unwrap(), row.ordinal, body.len())
                        .unwrap()
                        .bytes(),
                );
                stream.extend(body);
            }
            kind => panic!("unexpected record kind {kind}"),
        }
    }
    let mut assembly = RootRecordAssembly::<()>::write_commit();
    let mut out = Vec::new();
    for body in stream.chunks(5) {
        assembly
            .push(
                body,
                |_| Ok(()),
                |record| {
                    out.push(record.to_vec());
                    Ok::<(), std::convert::Infallible>(())
                },
            )
            .unwrap();
    }
    assembly.finish().unwrap();
    out
}
