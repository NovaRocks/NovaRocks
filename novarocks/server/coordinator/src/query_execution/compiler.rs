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

#[cfg(test)]
use novarocks_execution_types::query_options::QueryOptions;

use crate::catalog_application::query_catalog::QueryCatalogService;
pub use novarocks_table_write::compiler::*;

use crate::catalog_application::query_catalog::{CatalogServiceSource, catalog_service_snapshot};
use crate::query_execution::kernels as domain;

macro_rules! impl_kernel_catalog_service_source {
    ($kernel:ty) => {
        impl CatalogServiceSource for $kernel {
            fn catalog_service(&self) -> &Arc<QueryCatalogService> {
                self.catalog_service()
            }
        }
    };
}

impl_kernel_catalog_service_source!(domain::QueryPreparationKernel);

impl_kernel_catalog_service_source!(domain::MaintenanceExecutionKernel);

/// Freeze the catalog source for one Coordinator-admitted query.  The returned
/// value is owned by the caller so the paired materializer can borrow the
/// same snapshot throughout parse, compile, and post-compile preparation.
pub fn query_catalog_service_snapshot(
    query_kernel: &domain::QueryPreparationKernel,
) -> QueryCatalogService {
    catalog_service_snapshot(query_kernel)
}

#[cfg(test)]
pub(crate) use novarocks_catalog::test_support::TestConnectorControlRegistry;
#[cfg(test)]
#[allow(
    dead_code,
    reason = "All-in-one integration fixture serializes tests that share a loopback backend."
)]
pub(crate) struct TestSerializationGuard {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
unsafe impl Send for TestSerializationGuard {}

#[cfg(test)]
unsafe impl Sync for TestSerializationGuard {}

#[cfg(test)]
#[allow(
    dead_code,
    reason = "All-in-one integration fixture acquires the guard that serializes shared loopback tests."
)]
pub(crate) fn acquire_standalone_test_guard() -> TestSerializationGuard {
    use std::sync::{Mutex, OnceLock};
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let guard = LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    TestSerializationGuard { _guard: guard }
}

#[cfg(test)]
fn query_options_for_explain_analyze(query_options: Option<QueryOptions>) -> QueryOptions {
    QueryOptions {
        enable_profile: true,
        ..query_options.unwrap_or_default()
    }
}

#[cfg(test)]
#[allow(
    dead_code,
    reason = "All-in-one integration fixture retains a loopback backend for coordinator-only tests."
)]
pub(crate) struct StandaloneLoopbackTestBackend {
    _test_guard: TestSerializationGuard,
}

#[cfg(test)]
#[allow(
    dead_code,
    reason = "All-in-one integration fixture installs the loopback backend used by coordinator-only tests."
)]
pub(crate) fn install_all_in_one_loopback_backend_for_test() -> StandaloneLoopbackTestBackend {
    let test_guard = acquire_standalone_test_guard();
    StandaloneLoopbackTestBackend {
        _test_guard: test_guard,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    #[cfg(test)]
    use novarocks_execution_types::query_options::QueryOptions;

    #[test]
    fn explain_analyze_query_options_only_enable_profile() {
        assert_eq!(
            super::query_options_for_explain_analyze(None),
            QueryOptions {
                enable_profile: true,
                ..Default::default()
            }
        );

        let options = QueryOptions {
            pipeline_dop: Some(3),
            query_max_run_time_ms: Some(90_000),
            ..Default::default()
        };
        let mut expected_raw = options.clone();
        expected_raw.enable_profile = true;
        let expected = expected_raw;

        assert_eq!(
            super::query_options_for_explain_analyze(Some(options)),
            expected
        );
    }
}
