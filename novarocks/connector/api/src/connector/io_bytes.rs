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

// Design: ADR-0453 (docs/adr/ADR-0453-count-physical-input-at-reader-delivery.md)
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Counts bytes accepted by one physical I/O owner, the time their reads took
/// and the rows a page source delivered. A child also contributes those same
/// events to its parent, for example from a scan into its Task.
#[derive(Clone, Debug, Default)]
pub struct ConnectorIoBytes(Arc<IoBytes>);

/// Write-only observation capability handed to the original I/O producer.
#[derive(Clone, Debug)]
pub struct ConnectorIoBytesRecorder {
    physical: ConnectorIoBytes,
}

#[derive(Debug, Default)]
struct IoBytes {
    total: Total,
    read_nanos: Total,
    rows: Total,
    parent: Option<ConnectorIoBytes>,
    sources: Option<ReadSources>,
}

#[derive(Debug, Default)]
struct Total {
    value: AtomicU64,
    overflowed: AtomicBool,
}

impl Total {
    fn add(&self, amount: u64) {
        if self
            .value
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                total.checked_add(amount)
            })
            .is_err()
        {
            self.overflowed.store(true, Ordering::Release);
        }
    }

    fn get(&self) -> Option<u64> {
        (!self.overflowed.load(Ordering::Acquire)).then(|| self.value.load(Ordering::Relaxed))
    }
}

#[derive(Debug)]
struct ReadSources {
    cache: ConnectorIoBytes,
    external: ConnectorIoBytes,
}

impl ConnectorIoBytes {
    pub fn child(&self) -> Self {
        Self(Arc::new(IoBytes {
            parent: Some(self.clone()),
            ..IoBytes::default()
        }))
    }

    /// Bind one reader's physical input to the Task. The two source counters
    /// belong to the scan operator and may span multiple reader bindings.
    pub fn child_with_read_sources(&self, cache: Self, external: Self) -> Self {
        Self(Arc::new(IoBytes {
            parent: Some(self.clone()),
            sources: Some(ReadSources { cache, external }),
            ..IoBytes::default()
        }))
    }

    pub fn recorder(&self) -> ConnectorIoBytesRecorder {
        ConnectorIoBytesRecorder {
            physical: self.clone(),
        }
    }

    fn record(&self, bytes: u64) {
        self.each(|counter| counter.total.add(bytes));
    }

    fn each(&self, add: impl Fn(&IoBytes)) {
        let mut current = Some(self);
        while let Some(counter) = current {
            add(&counter.0);
            current = counter.0.parent.as_ref();
        }
    }

    /// Account for what a page source reported since its last observation. Its
    /// time excludes the file reads that already contributed with their bytes.
    pub fn record_page_source(&self, rows: u64, read_nanos: u64) {
        if rows != 0 || read_nanos != 0 {
            self.each(|counter| {
                counter.rows.add(rows);
                counter.read_nanos.add(read_nanos);
            });
        }
    }

    pub fn snapshot(&self) -> Option<u64> {
        self.0.total.get()
    }

    /// The summed duration of accepted reads. Concurrent reads add up.
    pub fn read_nanos(&self) -> Option<u64> {
        self.0.read_nanos.get()
    }

    pub fn rows(&self) -> Option<u64> {
        self.0.rows.get()
    }
}

impl ConnectorIoBytesRecorder {
    /// Account for bytes accepted by the original reader or writer.
    pub fn record(&self, bytes: u64) {
        self.physical.record(bytes);
    }

    /// Account for bytes together with the time their original read took.
    pub fn record_read(&self, bytes: u64, nanos: u64) {
        self.physical.each(|counter| {
            counter.total.add(bytes);
            counter.read_nanos.add(nanos);
        });
    }

    /// Account for the shared-cache portion at reader acceptance.
    pub fn record_cache(&self, bytes: u64) {
        if let Some(sources) = &self.physical.0.sources {
            sources.cache.record(bytes);
        }
    }

    /// Account for a complete source read, even if subsequently abandoned.
    pub fn record_external(&self, bytes: u64) {
        if let Some(sources) = &self.physical.0.sources {
            sources.external.record(bytes);
        }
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

        left.recorder().record_read(0, 5);
        right.record_page_source(3, 7);
        assert_eq!((left.rows(), left.read_nanos()), (Some(0), Some(5)));
        assert_eq!((task.rows(), task.read_nanos()), (Some(3), Some(12)));

        right.recorder().record(u64::MAX - 20);
        assert_eq!(right.snapshot(), Some(u64::MAX));
        assert_eq!(task.snapshot(), None);
        right.recorder().record(1);
        assert_eq!(right.snapshot(), None);
        assert_eq!((task.rows(), task.read_nanos()), (Some(3), Some(12)));
    }
}
