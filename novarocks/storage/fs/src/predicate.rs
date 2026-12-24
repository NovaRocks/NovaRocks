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

use novarocks_connector_types::Domain;

/// The values a caller wants from one Parquet leaf it has already bound.
///
/// The caller owns the binding: a leaf may be named only when every row reads
/// exactly the value the file stores, because the reader judges the domain
/// against the file's own statistics. Several predicates of one read hold
/// together, and each leaf appears at most once.
#[derive(Clone, Debug, PartialEq)]
pub struct ParquetLeafPredicate {
    leaf: usize,
    domain: Domain,
}

impl ParquetLeafPredicate {
    pub const fn new(leaf: usize, domain: Domain) -> Self {
        Self { leaf, domain }
    }

    /// The leaf's ordinal among the file's physical columns.
    pub const fn leaf(&self) -> usize {
        self.leaf
    }

    pub const fn domain(&self) -> &Domain {
        &self.domain
    }
}
