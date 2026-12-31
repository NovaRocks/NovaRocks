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

/// A membership comparison and its candidate scope. The optimizer must
/// preserve the chosen relation even when the scope simplifies away.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NaaAuthorFacts<E> {
    pub update_target: bool,
    /// A canonical JSON probe must retain its original evaluation domain.
    pub canonical_json: bool,
    pub member_relation: novarocks_scalar_types::KeyRelation,
    pub comparison: E,
    pub eligibility: Option<E>,
}

impl<E> NaaAuthorFacts<E> {
    pub(crate) fn try_map<T, F>(
        self,
        mut map: impl FnMut(E) -> Result<T, F>,
    ) -> Result<NaaAuthorFacts<T>, F> {
        Ok(NaaAuthorFacts {
            update_target: self.update_target,
            canonical_json: self.canonical_json,
            member_relation: self.member_relation,
            comparison: map(self.comparison)?,
            eligibility: self.eligibility.map(map).transpose()?,
        })
    }
}
