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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Counts bytes accepted by one physical I/O owner. A child also contributes
/// those same events to its parent, for example from a scan into its Task.
#[derive(Clone, Debug, Default)]
pub struct ConnectorIoBytes(Arc<IoBytes>);

/// Write-only observation capability handed to the original I/O producer.
#[derive(Clone, Debug)]
pub struct ConnectorIoBytesRecorder(ConnectorIoBytes);

#[derive(Debug, Default)]
struct IoBytes {
    total: AtomicU64,
    overflowed: AtomicBool,
    parent: Option<ConnectorIoBytes>,
}

impl ConnectorIoBytes {
    pub fn child(&self) -> Self {
        Self(Arc::new(IoBytes {
            parent: Some(self.clone()),
            ..IoBytes::default()
        }))
    }

    pub fn recorder(&self) -> ConnectorIoBytesRecorder {
        ConnectorIoBytesRecorder(self.clone())
    }

    fn record(&self, bytes: u64) {
        let mut current = Some(self);
        while let Some(counter) = current {
            if counter
                .0
                .total
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                    total.checked_add(bytes)
                })
                .is_err()
            {
                counter.0.overflowed.store(true, Ordering::Release);
            }
            current = counter.0.parent.as_ref();
        }
    }

    pub fn snapshot(&self) -> Option<u64> {
        if self.0.overflowed.load(Ordering::Acquire) {
            return None;
        }
        Some(self.0.total.load(Ordering::Relaxed))
    }
}

impl ConnectorIoBytesRecorder {
    pub fn record(&self, bytes: u64) {
        self.0.record(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::ConnectorIoBytes;

    #[test]
    fn accepted_events_are_shared_with_the_parent_and_overflow_is_unavailable() {
        let task = ConnectorIoBytes::default();
        let left = task.child();
        let right = task.child();
        left.recorder().record(12);
        right.recorder().record(20);
        assert_eq!(left.snapshot(), Some(12));
        assert_eq!(right.snapshot(), Some(20));
        assert_eq!(task.snapshot(), Some(32));

        right.recorder().record(u64::MAX - 20);
        assert_eq!(right.snapshot(), Some(u64::MAX));
        assert_eq!(task.snapshot(), None);
        right.recorder().record(1);
        assert_eq!(right.snapshot(), None);
    }
}
