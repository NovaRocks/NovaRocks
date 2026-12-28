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

use crate::service::MvKeyedProductService;
use std::sync::Arc;

/// Shared by the statement adapters of one coordinator. All query and
/// mutation observations remain request-local.
#[derive(Default)]
pub struct MvRewritePorts {
    pub index: crate::rewrite_index::RewriteIndex,
    #[cfg(novarocks_dev_controls)]
    pub controls: Option<Arc<crate::test_controls::MvTestControls>>,
}

use crate::execution::write::MvRefreshConnectorActivation;

/// Coordinator composition of the MV statement service and connector activation.
pub struct CoordinatorMvProductAdapter {
    rewrite: Arc<MvRewritePorts>,
    connector_activation: Arc<dyn MvRefreshConnectorActivation>,
    product_service: Arc<MvKeyedProductService>,
}

impl CoordinatorMvProductAdapter {
    pub fn with_refresh_dependencies(
        rewrite: Arc<MvRewritePorts>,
        connector_activation: Arc<dyn MvRefreshConnectorActivation>,
        product_service: Arc<MvKeyedProductService>,
    ) -> Self {
        Self {
            rewrite,
            connector_activation,
            product_service,
        }
    }

    pub fn rewrite_ports(&self) -> Arc<MvRewritePorts> {
        Arc::clone(&self.rewrite)
    }

    pub fn original_refresh_ports(
        &self,
    ) -> (
        Arc<MvKeyedProductService>,
        Arc<dyn MvRefreshConnectorActivation>,
    ) {
        (
            self.product_service.clone(),
            self.connector_activation.clone(),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn product_service(&self) -> &MvKeyedProductService {
        self.product_service.as_ref()
    }
}
