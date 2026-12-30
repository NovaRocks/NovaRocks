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

/// An Arrow page can end before, at or after a commit boundary.
pub struct BatchWindow {
    pending: usize,
    size: usize,
}

impl BatchWindow {
    pub fn new(size: std::num::NonZeroUsize) -> Self {
        Self {
            pending: 0,
            size: size.get(),
        }
    }
    pub fn pending(&self) -> usize {
        self.pending
    }
    pub fn appended(&mut self) -> bool {
        self.pending += 1;
        if self.pending == self.size {
            self.pending = 0;
            true
        } else {
            false
        }
    }
}

/// One completed sink contributes its signed 64-bit identifier exactly once.
pub fn encode_sink_id(id: i64) -> [u8; 8] {
    id.to_be_bytes()
}
pub fn decode_sink_id(bytes: &[u8]) -> Option<i64> {
    Some(i64::from_be_bytes(bytes.try_into().ok()?))
}
#[test]
fn sink_receipts_are_fixed_width() {
    for id in [i64::MIN, -1, 0, 42, i64::MAX] {
        assert_eq!(decode_sink_id(&encode_sink_id(id)), Some(id));
    }
    assert!(decode_sink_id(&[0; 7]).is_none());
    assert!(decode_sink_id(&[0; 9]).is_none());
}
#[test]
fn full_commits_span_pages_and_only_a_partial_batch_needs_a_final_commit() {
    let mut window = BatchWindow::new(std::num::NonZeroUsize::new(3).unwrap());
    let mut full = Vec::new();
    let mut rows = 0;
    for page in [0, 1, 5, 0, 1] {
        for _ in 0..page {
            rows += 1;
            if window.appended() {
                full.push(rows);
            }
        }
        assert_eq!(window.pending, rows % 3);
    }
    assert_eq!(full, [3, 6]);
    assert_eq!(window.pending, 1);
}
