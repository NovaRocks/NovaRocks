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

//! Role-local inert connector observation slots and post-identity activation.
use novarocks_dev_controls::scope::SessionScope;
use novarocks_iceberg::test_observation::IcebergObservationSlot;
use std::sync::{Arc, Mutex};
#[derive(Clone, Default)]
pub struct ConnectorTestSlots {
    pub iceberg: IcebergObservationSlot,

    storage: Arc<Mutex<Vec<Arc<novarocks_fs::StorageAuthorityRegistry>>>>,
}
impl ConnectorTestSlots {
    pub fn register_storage(
        &self,
        registry: Arc<novarocks_fs::StorageAuthorityRegistry>,
    ) -> Result<(), String> {
        self.storage
            .lock()
            .map_err(|_| "connector storage registry lock poisoned")?
            .push(registry);
        Ok(())
    }
    pub fn bind_coordinator(
        &self,
        scope: &SessionScope,
    ) -> Result<novarocks_coordinator::test_session::CoordinatorConnectorTestBindings, String> {
        let result = self.try_bind_coordinator(scope);
        if result.is_err() {
            self.iceberg.close();
        }
        result
    }
    fn try_bind_coordinator(
        &self,
        scope: &SessionScope,
    ) -> Result<novarocks_coordinator::test_session::CoordinatorConnectorTestBindings, String> {
        self.iceberg
            .activate(scope.grants_for(IcebergObservationSlot::DOMAIN))
            .map_err(str::to_owned)?;

        if !scope.grants_for("hms-listing-observation").is_empty() {
            return Err("HMS listing observation is retired".into());
        }

        let input_writer = self.iceberg.clone();
        let writer = self.iceberg.clone();
        let close = self.iceberg.clone();
        Ok(
            novarocks_coordinator::test_session::CoordinatorConnectorTestBindings {
                pin_writer_input: Some(Arc::new(move |input| {
                    input_writer.pin_statement_input(input)
                })),
                nominate_writer: Some(Arc::new(move |input, nomination| {
                    writer.nominate_writer_statement(input, nomination)
                })),
                close: Some(Arc::new(move || {
                    close.close();

                    Ok(())
                })),
            },
        )
    }
    pub fn bind_backend(
        &self,
        scope: &SessionScope,
    ) -> Result<Option<novarocks_native_adapter::worker_test_session::ConnectorCloseHook>, String>
    {
        self.iceberg
            .activate(scope.grants_for(IcebergObservationSlot::DOMAIN))
            .map_err(str::to_owned)?;
        let storage = novarocks_fs::StorageAuthorityCloseControls::from_grants(
            scope.grants_for("storage-authority"),
        )
        .inspect_err(|_error| {
            self.iceberg.close();
        })?;
        let install = (|| -> Result<(), String> {
            let registries = self
                .storage
                .lock()
                .map_err(|_| "connector storage registry lock poisoned")?;
            for registry in registries.iter() {
                registry.attach_test_close_controls(storage.clone())?;
            }
            Ok(())
        })();
        if let Err(primary) = install {
            self.iceberg.close();
            return Err(match storage.close_and_join() {
                Ok(()) => primary,
                Err(cleanup) => format!("{primary}; storage control rollback: {cleanup}"),
            });
        }
        let close = self.iceberg.clone();
        Ok(Some(Arc::new(move || {
            close.close();
            storage.close_and_join()
        })))
    }
}
