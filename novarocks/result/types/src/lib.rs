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

//! Pure root-result vocabulary and flat client-row validation.
//!
//! Contracts contain immutable semantic facts only. Arrow arrays, sockets,
//! allocator leases, MySQL packet sequences and async work remain runtime-owned.

mod client_rows;
pub use client_rows::{
    BorrowedPayloadSpan, CheckedClientBody, ClientBodyError, ClientBodyHolder, ClientRowProfile,
    ClientRowStreamCursor, ValidatedClientBody,
};

mod root;
pub use root::{
    FrozenRootOutput, InternalResultDomain, RootContractError, RootOutputContract, RootOutputKind,
    RootProfileId, RootProfileV1,
};

mod character_type;
pub use character_type::{CharacterKind, CharacterType};

mod render_schema;
pub use render_schema::{
    ClientPresentationFamily, ClientRenderSchema, NamedRenderField, OpaqueRenderType, RenderColumn,
    RenderField, RenderIntervalField, RenderPresentation, RenderTemporalType, RenderTimeUnit,
    RenderType, TrinoJsonFacts,
};

mod write_counts;
pub use write_counts::*;

mod summary;
pub use summary::*;
