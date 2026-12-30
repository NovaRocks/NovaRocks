// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Connector-owned canonical staging, without SDK transaction state.
mod engine;
mod initialization;
mod manifests;
mod metadata_history;
mod normalize;
mod requirements;
mod snapshot_id;
mod view;

#[cfg(test)]
pub(crate) use engine::freeze_existing_change;
pub(crate) use engine::freeze_observed_change;
pub use engine::{PreparedChange, Preparer, StagingBase, StagingEngine};
pub use initialization::staged_create_updates;
pub use manifests::{ManifestEntryWrite, write_manifest, write_manifest_list};
pub(crate) use manifests::{RollingDataManifest, write_sourced_manifest};
pub(crate) use manifests::{manifest_list_writer, write_manifest_with_sources};
pub use snapshot_id::new_snapshot_id;
pub use view::StagedView;

fn invalid(message: impl Into<String>) -> crate::iceberg::Error {
    crate::iceberg::Error::new(crate::iceberg::ErrorKind::DataInvalid, message)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::TestWriter;
