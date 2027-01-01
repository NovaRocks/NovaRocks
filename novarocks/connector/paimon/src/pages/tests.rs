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
use crate::read_layout::count;
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorReservationBackend, ConnectorResourceCheckpoint,
    ConnectorResourceClass, ConnectorResourceLedger,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_resource_api::stop::StopSource;
use std::time::{Duration, Instant};

struct Ledger(u64);
struct Reservation(u64, u64);

impl ConnectorReservationBackend for Reservation {
    fn bytes(&self) -> u64 {
        self.0
    }
    fn try_grow(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.0 = self
            .0
            .checked_add(bytes)
            .filter(|total| *total <= self.1)
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "budget"))?;
        Ok(())
    }
    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.0 = bytes;
        Ok(())
    }
}

impl ConnectorResourceLedger for Ledger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(1))
    }
    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        assert_eq!(class, ConnectorResourceClass::ReaderOutput);
        let mut hold = Reservation(0, self.0);
        hold.try_grow(bytes)?;
        Ok(Box::new(hold))
    }
}

fn data() -> (RecordBatch, Vec<Key>) {
    let id = Arc::new(Int32Array::from(vec![Some(1), None, Some(1), Some(5)])) as ArrayRef;
    let name = Arc::new(StringArray::from(vec![
        Some("first"),
        None,
        Some("first"),
        Some("other"),
    ])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("id", id), ("name", name)]).unwrap();
    let columns = vec![
        Key::try_new(9, "id", Type::Int32, true, 0).unwrap(),
        Key::try_new(3, "name", Type::Utf8, true, 1).unwrap(),
    ];
    (batch, columns)
}
fn resources(stop: &StopSource, limit: u64) -> Resources {
    Resources::new(
        crate::resources::PaimonRequestControl::new(
            stop.view(),
            Instant::now() + Duration::from_secs(10),
        ),
        ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger(limit))),
    )
}

#[test]
fn sdk_slice_reorders_nullable_channels_and_keeps_the_source_hold() {
    let stop = StopSource::new();
    let resources = resources(&stop, u64::MAX);
    let (batch, keys) = data();
    let output = vec![keys[1].clone(), keys[0].clone()];
    let out = page(batch.slice(0, 3), &keys, &output, &resources).unwrap();
    assert_eq!(out.position_count(), 3);
    assert!(out.block(0).unwrap().is_null(1));
    assert_eq!(out.block(0).unwrap().data_type(), &DataType::Utf8View);
    assert!(out.block(1).unwrap().is_null(1));
    let (_, _, custody) = out.into_output_parts();
    assert_eq!(custody.source_holds.len(), 1);
    assert!(custody.new_output.is_some());
}
#[test]
fn zero_projection_preserves_rows_and_denial_returns_no_page() {
    let (batch, keys) = data();
    let stop = StopSource::new();
    let small = resources(&stop, 1);
    assert!(page(batch.clone(), &keys, &keys, &small).is_err());
    let output = [count().unwrap()];
    assert!(page(batch.clone(), &keys, &output, &small).is_err());
    let resources = resources(&stop, u64::MAX);
    let out = page(batch.clone(), &keys, &output, &resources).unwrap();
    assert_eq!(out.position_count(), 4);
    assert_eq!(out.block(0).unwrap().null_count(), 0);
    assert!(page(batch, &keys[1..], &output, &resources).is_err());
}
