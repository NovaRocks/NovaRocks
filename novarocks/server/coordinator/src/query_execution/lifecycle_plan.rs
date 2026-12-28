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

#[cfg(test)]
mod tests {
    use novarocks_connector_api::connector::ConnectorControlPlanningPin;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogProperties, CatalogVersion, ConnectorName,
    };
    use novarocks_query::preparation::lifecycle_plan::{MaterializedCatalogs, QueryCatalogPin};
    use std::collections::HashMap;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    fn catalog_set() -> MaterializedCatalogs {
        Arc::from([CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::try_from_canonical("catalog.analytics").expect("catalog name"),
                CatalogVersion::from_bytes([0x23; 32]),
            ),
            ConnectorName::parse("iceberg").expect("static connector name"),
            1,
            vec![],
            vec![],
        )
        .expect("catalog properties")])
    }

    /// The control leases a query froze drain exactly once, when the attempt
    /// that holds them lets go.
    ///
    /// The attempt owns the lease directly, so the drain point is the lease's
    /// own drop rather than a separate termination call. That is what keeps a
    /// planning runtime alive for as long as, and no longer than, the attempt
    /// that froze artifacts from it.
    #[test]
    fn query_catalog_lease_drains_its_control_leases_exactly_once_when_dropped() {
        let releases = Arc::new(AtomicUsize::new(0));
        let release_counter = Arc::clone(&releases);
        let planning_pin = ConnectorControlPlanningPin::new(
            crate::connector::scan_model::planned_files_fixture_binding(
                "catalog.lease",
                HashMap::new(),
                None,
            )
            .into(),
            move || {
                release_counter.fetch_add(1, Ordering::SeqCst);
            },
        );
        let catalog_pin = QueryCatalogPin::new(catalog_set(), vec![planning_pin]);
        assert_eq!(catalog_pin.control_pin_count(), 1);
        assert_eq!(releases.load(Ordering::SeqCst), 0);

        drop(catalog_pin);
        assert_eq!(releases.load(Ordering::SeqCst), 1);
    }
}
