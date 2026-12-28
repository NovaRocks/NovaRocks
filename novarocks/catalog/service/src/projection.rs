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

//! Catalog admission notifications and query bindings.

use std::sync::{Arc, Mutex};

use crate::{CatalogApplicationError, CatalogApplicationErrorKind, CatalogRuntimePublisherSink};
use novarocks_connector_types::CatalogName;

/// A consumer of the moment a catalog runtime becomes admitted.
///
/// Notification is best-effort and deliberately returns nothing: admission has
/// already happened, and an observer that failed must not be able to unadmit
/// the catalog or fail the controller's convergence.
pub trait CatalogAdmissionObserver: Send + Sync {
    fn catalog_admitted(&self, catalog_name: &CatalogName);
}

/// Weak subscribers to admission of a new control generation.
pub struct CatalogRuntimeProjection {
    admission_observers: Mutex<Vec<std::sync::Weak<dyn CatalogAdmissionObserver>>>,
}

impl CatalogRuntimeProjection {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            admission_observers: Mutex::new(Vec::new()),
        })
    }

    /// Keep the role graph alive only while the subscriber owns the observer.
    /// Catalogs created after startup use the same notification as static ones.
    pub fn bind_admission_observer(
        &self,
        observer: &Arc<dyn CatalogAdmissionObserver>,
    ) -> Result<(), CatalogApplicationError> {
        self.admission_observers
            .lock()
            .map_err(|_| {
                CatalogApplicationError::new(
                    CatalogApplicationErrorKind::Internal,
                    "catalog runtime admission observer lock is poisoned",
                )
            })?
            .push(Arc::downgrade(observer));
        Ok(())
    }

    /// Call observers after releasing the subscription lock.
    fn notify_admitted(&self, catalog_name: &CatalogName) {
        let observers = match self.admission_observers.lock() {
            Ok(mut observers) => {
                observers.retain(|observer| observer.strong_count() > 0);
                observers.clone()
            }
            Err(_) => return,
        };

        for observer in observers.iter().filter_map(std::sync::Weak::upgrade) {
            observer.catalog_admitted(catalog_name);
        }
    }

    pub fn publisher(self: &Arc<Self>) -> Arc<dyn CatalogRuntimePublisherSink> {
        Arc::clone(self) as Arc<dyn CatalogRuntimePublisherSink>
    }
}

impl CatalogRuntimePublisherSink for CatalogRuntimeProjection {
    fn catalog_runtime_admitted(&self, catalog_name: &CatalogName) {
        self.notify_admitted(catalog_name);
    }
}

#[cfg(test)]
mod tests {
    use crate::{CatalogAdmission, CatalogRuntimeObservation};
    use novarocks_connector_types::ConnectorName;
    use uuid::Uuid;

    use super::*;

    fn observation() -> CatalogRuntimeObservation {
        CatalogRuntimeObservation {
            source_entry_id: Uuid::now_v7(),
            catalog_name: CatalogName::parse("warehouse").expect("instance"),
            connector_name: ConnectorName::parse("iceberg").expect("connector"),
            generation: 7,
        }
    }

    #[test]
    fn admission_preserves_not_found_and_unavailable_as_distinct_outcomes() {
        let catalog_name = CatalogName::parse("warehouse").expect("instance");
        let absent = CatalogAdmission::Absent
            .require_ready(&catalog_name)
            .expect_err("absent catalog");
        assert_eq!(absent.kind(), CatalogApplicationErrorKind::NotFound);
        assert_eq!(absent.to_string(), "unknown catalog `warehouse`");
        let unavailable = CatalogAdmission::Unavailable {
            reason: "projection is stale".to_string(),
        }
        .require_ready(&catalog_name)
        .expect_err("unavailable catalog");
        assert_eq!(unavailable.kind(), CatalogApplicationErrorKind::Unavailable);
        assert!(
            unavailable.to_string().contains("warehouse")
                && unavailable.to_string().contains("projection is stale"),
            "an unavailable catalog must name itself and keep the reason: {unavailable}"
        );
        assert_eq!(
            CatalogAdmission::Ready(observation())
                .require_ready(&catalog_name)
                .expect("ready catalog")
                .generation,
            7
        );
    }
}
