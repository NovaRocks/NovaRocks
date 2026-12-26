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

//! Value operations shared by aggregate execution and incremental maintenance.
pub mod aggregate_basic;
pub mod aggregate_extrema;
pub mod aggregate_extrema_utf8;
pub mod aggregate_sum;
pub mod approx_distinct_kernel;
mod hll_math;
pub mod public_hll;
pub mod public_qdigest;
pub mod public_setdigest;
pub mod public_tdigest;
mod typed_hash;
pub use typed_hash::ChecksumHash;
