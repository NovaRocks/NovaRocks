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

use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::{Column, ColumnType, SessionOffset, Value};
use novarocks_connector_api::connector::{
    ConnectorReservationBackend, ConnectorResourceCheckpoint, ConnectorResourceLedger,
};
use novarocks_connector_types::ConnectorError;

struct Ledger {
    retained: Arc<AtomicU64>,
}

impl ConnectorResourceLedger for Ledger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(9))
    }

    fn try_reserve(
        &self,
        _class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        self.retained.fetch_add(bytes, Ordering::AcqRel);
        Ok(Box::new(TestReservation {
            bytes,
            retained: Arc::clone(&self.retained),
        }))
    }
}

struct TestReservation {
    bytes: u64,
    retained: Arc<AtomicU64>,
}

impl ConnectorReservationBackend for TestReservation {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        self.retained.fetch_add(additional, Ordering::AcqRel);
        self.bytes += additional;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        let released = self.bytes - bytes;
        self.retained.fetch_sub(released, Ordering::AcqRel);
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for TestReservation {
    fn drop(&mut self) {
        self.retained.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

struct Turn;
impl ConnectorTurnPort for Turn {
    fn is_elapsed(&self) -> bool {
        false
    }
    fn try_yield(&self, _: bool) -> bool {
        false
    }
}
fn row() -> Row {
    mysql_common::row::new_row(
        vec![Value::Int(1)],
        vec![Column::new(ColumnType::MYSQL_TYPE_LONG)].into(),
    )
}
#[tokio::test]
async fn pages_pull_only_on_demand_and_release_ownership() {
    let retained = Arc::<AtomicU64>::default();
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger {
        retained: retained.clone(),
    }));
    let counters = Counters::default();
    let turn = ConnectorTurn::new(Arc::new(Turn));
    let rows = ENGINE_OUTPUT_POLICY.max_rows.get() as usize;
    let pulled = AtomicU64::default();
    let input = futures::stream::iter((0..=rows).map(|_| {
        pulled.fetch_add(1, Relaxed);
        Ok(row())
    }));
    let mut output = Box::pin(pages(
        input,
        &[],
        SessionOffset(0),
        &resources,
        &turn,
        &counters,
    ));
    assert_eq!(pulled.load(Relaxed), 0);
    let first = output.next().await.unwrap().unwrap();
    assert_eq!(first.position_count(), rows);
    assert_eq!(pulled.load(Relaxed), rows as u64);
    assert_eq!(Some(retained.load(Relaxed)), first.output_memory_bytes());
    drop(first);
    assert_eq!(retained.load(Relaxed), 0);
    assert_eq!(output.next().await.unwrap().unwrap().position_count(), 1);
    assert!(output.next().await.is_none());
    assert_eq!(retained.load(Relaxed), 0);
}
#[tokio::test]
async fn pending_input_releases_staged_rows_when_consumer_stops() {
    let retained = Arc::<AtomicU64>::default();
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger {
        retained: retained.clone(),
    }));
    let counters = Counters::default();
    let turn = ConnectorTurn::new(Arc::new(Turn));
    let input = futures::stream::iter([Ok(row())]).chain(futures::stream::pending());
    let mut output = Box::pin(pages(
        input,
        &[],
        SessionOffset(0),
        &resources,
        &turn,
        &counters,
    ));
    assert!(futures::poll!(output.next()).is_pending());
    let held = retained.load(Relaxed);
    assert!(held > 0);
    assert!(futures::poll!(output.next()).is_pending());
    assert_eq!(retained.load(Relaxed), held);
    drop(output);
    assert_eq!(retained.load(Relaxed), 0);
    let input =
        futures::stream::iter([Ok(row()), Err(crate::Failure::UnexpectedResult), Ok(row())]);
    let mut output = Box::pin(pages(
        input,
        &[],
        SessionOffset(0),
        &resources,
        &turn,
        &counters,
    ));
    assert!(output.next().await.unwrap().is_err());
    assert!(output.next().await.is_none());
    assert_eq!(retained.load(Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn read_time_covers_server_waits_and_not_the_consumer() {
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger {
        retained: Default::default(),
    }));
    let counters = Counters::default();
    let turn = ConnectorTurn::new(Arc::new(Turn));
    let wait = std::time::Duration::from_millis(60);
    let millis = || counters.read_time_nanos() / 1_000_000;
    let rows = ENGINE_OUTPUT_POLICY.max_rows.get() as usize;
    // The first page is ready at once. The second one waits for the server.
    let input = futures::stream::iter((0..rows).map(|_| Ok(row()))).chain(futures::stream::once(
        async move {
            std::thread::sleep(wait);
            tokio::task::yield_now().await;
            std::thread::sleep(wait);
            Ok(row())
        },
    ));
    let mut output = Box::pin(pages(
        input,
        &[],
        SessionOffset(0),
        &resources,
        &turn,
        &counters,
    ));
    assert_eq!(output.next().await.unwrap().unwrap().position_count(), rows);
    let first = millis();
    assert!(first < 60);
    std::thread::sleep(wait);
    assert_eq!(millis(), first, "holding a page is not read time");
    assert!(futures::poll!(output.next()).is_pending());
    assert!(millis() >= first + 60, "an unfinished wait is visible");
    assert_eq!(output.next().await.unwrap().unwrap().position_count(), 1);
    assert!(millis() >= first + 120, "a wait spans its pending polls");
}
