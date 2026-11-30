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

use novarocks_mv_application::service::MvKeyedProductService;
use std::sync::Arc;

use super::domain::readiness::MvReadinessPort;
use crate::query_execution::mv_native_write::MvRefreshProviderActivation;

/// Frontend composition of the MV statement service and provider activation.
pub struct FrontendMvProductAdapter {
    readiness: Arc<MvReadinessPort>,
    provider_activation: Arc<dyn MvRefreshProviderActivation>,
    product_service: Arc<MvKeyedProductService>,
}

impl FrontendMvProductAdapter {
    pub(crate) fn with_refresh_dependencies(
        readiness: Arc<MvReadinessPort>,
        provider_activation: Arc<dyn MvRefreshProviderActivation>,
        product_service: Arc<MvKeyedProductService>,
    ) -> Self {
        Self {
            readiness,
            provider_activation,
            product_service,
        }
    }

    pub(crate) fn readiness_port(&self) -> Arc<MvReadinessPort> {
        Arc::clone(&self.readiness)
    }

    pub(crate) fn original_refresh_ports(
        &self,
    ) -> (
        Arc<MvKeyedProductService>,
        Arc<dyn MvRefreshProviderActivation>,
    ) {
        (
            self.product_service.clone(),
            self.provider_activation.clone(),
        )
    }

    pub(crate) fn product_service(&self) -> &MvKeyedProductService {
        self.product_service.as_ref()
    }
}
