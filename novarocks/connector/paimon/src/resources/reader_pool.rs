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

//! SDK estimates for decoded Parquet row groups, distinct from host output leases.
use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::ConnectorResourceReservation;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use paimon::resource::{MemoryPool, ResourceContext};

use super::PaimonExecutionResources;

struct Pool {
    resources: PaimonExecutionResources,
    held: Mutex<Option<ConnectorResourceReservation>>,
}

impl std::fmt::Debug for Pool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Paimon reader reservation")
    }
}

fn rejected(error: ConnectorError) -> paimon::Error {
    paimon::Error::UnexpectedError {
        message: "host reader reservation refused".into(),
        source: Some(Box::new(error)),
    }
}

impl MemoryPool for Pool {
    fn try_reserve(&self, bytes: usize) -> paimon::Result<()> {
        self.resources.checkpoint().map_err(rejected)?;
        if bytes == 0 {
            return Ok(());
        }
        let bytes = u64::try_from(bytes).map_err(|_| paimon::Error::ResourceExhausted {
            message: "reader reservation exceeds host byte range".into(),
        })?;
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(reservation) = held.as_mut() {
            reservation.bytes().checked_add(bytes).ok_or_else(|| {
                paimon::Error::ResourceExhausted {
                    message: "reader reservation overflow".into(),
                }
            })?;
            reservation.try_grow(bytes).map_err(rejected)?;
        } else {
            *held = Some(
                self.resources
                    .reserve_reader_state(bytes)
                    .map_err(rejected)?,
            );
        }
        Ok(())
    }

    fn release(&self, bytes: usize) {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(reservation) = held.as_mut()
            && let Ok(bytes) = u64::try_from(bytes)
            && let Some(remaining) = reservation.bytes().checked_sub(bytes)
        {
            if remaining == 0 {
                *held = None;
            } else {
                // On a backend refusal keep the original charge until the pool drops.
                let _ = reservation.shrink_to(remaining);
            }
        }
    }
}

pub struct ReaderBudget(ResourceContext);

impl ReaderBudget {
    pub(super) fn new(resources: PaimonExecutionResources) -> Result<Self, ConnectorError> {
        ResourceContext::builder()
            .memory_pool(Arc::new(Pool {
                resources,
                held: Mutex::new(None),
            }))
            .build()
            .map(Self)
            .map_err(|_| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "invalid Paimon reader budget",
                )
            })
    }

    pub fn held_bytes(&self) -> usize {
        self.context().metrics().reserved_memory_bytes
    }

    pub(crate) fn context(&self) -> &ResourceContext {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorExecutionResources, ConnectorReservationBackend, ConnectorResourceCheckpoint,
        ConnectorResourceClass, ConnectorResourceLedger,
    };
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};

    struct Ledger;
    struct Reservation(u64);

    impl ConnectorReservationBackend for Reservation {
        fn bytes(&self) -> u64 {
            self.0
        }
        fn try_grow(&mut self, bytes: u64) -> Result<(), ConnectorError> {
            self.0 = self
                .0
                .checked_add(bytes)
                .filter(|total| *total <= 10)
                .ok_or_else(|| {
                    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "budget")
                })?;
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
            assert_eq!(class, ConnectorResourceClass::ReaderState);
            let mut hold = Reservation(0);
            hold.try_grow(bytes)?;
            Ok(Box::new(hold))
        }
    }

    #[test]
    fn admission_is_atomic_and_release_can_follow_cancellation() {
        let stop = StopSource::new();
        let resources = PaimonExecutionResources::new(
            crate::resources::PaimonRequestControl::new(
                stop.view(),
                Instant::now() + Duration::from_secs(10),
            ),
            ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger)),
        );
        let budget = resources.reader_budget().unwrap();
        let mut a = budget.context().reservation();
        let mut b = budget.context().reservation();
        a.try_grow(8).unwrap();
        assert!(b.try_grow(3).is_err());
        assert_eq!(budget.held_bytes(), 8);
        a.try_resize(6).unwrap();
        b.try_grow(4).unwrap();
        assert_eq!(budget.held_bytes(), 10);
        stop.request_stop();
        std::thread::scope(|scope| scope.spawn(move || drop(b)).join().unwrap());
        assert!(a.try_grow(1).is_err());
        assert_eq!(budget.held_bytes(), 6);
        drop(a);
        assert_eq!(budget.held_bytes(), 0);
    }
}
