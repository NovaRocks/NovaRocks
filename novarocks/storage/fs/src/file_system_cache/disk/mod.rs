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


//! Node-local copies of immutable pages. An index hit never grants authority.
mod request;
pub use request::{DiskConfig, DiskDirectory, DiskFileKey, DiskScope, PageKey};
#[cfg(test)]
mod tests;
mod plan;
mod directories;
mod recovery;
mod read;
mod store;
mod entry;
pub use directories::DiskStore;
pub use store::DirectorySnapshot;
pub use read::{DiskBinding, DiskCatalogStats};
pub(crate) use read::{DiskCounters, PageRead, PageSegment};
