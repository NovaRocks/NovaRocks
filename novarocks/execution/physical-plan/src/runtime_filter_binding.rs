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

//! The single owner of plan-global runtime-filter binding identities.
//!
//! Runtime deployment keys every runtime-filter endpoint by its binding
//! identity: the facts an attempt deploys from, participant installation and
//! scan-source matching all name an endpoint by it. The numbering spans the
//! whole plan. Keep the original endpoint indices for FE deployment, and
//! copy only the assigned identity to each fragment endpoint.

use crate::{
    FragmentId, NodeId, PhysicalPlan, RuntimeFilterBindingRole, RuntimeFilterEqualityWitness,
    RuntimeFilterId,
};
use std::{collections::BTreeMap, fmt, num::NonZeroU32, ops::Range};

/// One plan-global runtime-filter binding identity, and the endpoint it names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeFilterBinding {
    pub binding_id: NonZeroU32,
    pub filter: RuntimeFilterId,
    pub fragment: FragmentId,
    pub node: NodeId,
    pub role: RuntimeFilterBindingRole,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterBindingError {
    /// A fragment attaches a runtime filter the plan does not define.
    AbsentRuntimeFilter {
        fragment: FragmentId,
        filter: RuntimeFilterId,
    },
    /// The plan has more endpoints than the `u32` identity space numbers.
    IdentitySpaceExhausted,
}

impl fmt::Display for RuntimeFilterBindingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AbsentRuntimeFilter { fragment, filter } => write!(
                formatter,
                "fragment {} references absent runtime filter {}",
                fragment.get(),
                filter.get()
            ),
            Self::IdentitySpaceExhausted => {
                formatter.write_str("runtime-filter binding identity space exhausted")
            }
        }
    }
}

impl std::error::Error for RuntimeFilterBindingError {}

pub(crate) fn next_binding(last: &mut u32) -> Result<NonZeroU32, RuntimeFilterBindingError> {
    let id = last
        .checked_add(1)
        .and_then(NonZeroU32::new)
        .ok_or(RuntimeFilterBindingError::IdentitySpaceExhausted)?;
    *last = id.get();
    Ok(id)
}

/// Number endpoints in fragment, attachment, role and original endpoint order.
pub fn runtime_filter_bindings(
    plan: &PhysicalPlan,
) -> Result<Vec<RuntimeFilterBinding>, RuntimeFilterBindingError> {
    RuntimeFilterBindingIndex::derive(plan, &mut || Ok(())).map(|index| index.bindings)
}

type Attachment = (FragmentId, RuntimeFilterId);

#[derive(Default)]
pub(crate) struct RuntimeFilterBindingIndex {
    pub bindings: Vec<RuntimeFilterBinding>,
    ranges: BTreeMap<Attachment, Range<usize>>,
    witnesses: BTreeMap<Attachment, Vec<RuntimeFilterEqualityWitness>>,
}

impl RuntimeFilterBindingIndex {
    pub fn local(
        &self,
        fragment: FragmentId,
        filter: RuntimeFilterId,
    ) -> (&[RuntimeFilterBinding], &[RuntimeFilterEqualityWitness]) {
        let key = (fragment, filter);
        let bindings = self
            .ranges
            .get(&key)
            .map(|range| &self.bindings[range.clone()])
            .unwrap_or_default();
        let witnesses = self
            .witnesses
            .get(&key)
            .map(Vec::as_slice)
            .unwrap_or_default();
        (bindings, witnesses)
    }

    pub fn derive<E: From<RuntimeFilterBindingError>>(
        plan: &PhysicalPlan,
        observe: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<Self, E> {
        let mut groups = BTreeMap::<Attachment, Vec<_>>::new();
        let mut index = Self::default();
        for filter in plan.runtime_filters().values() {
            observe()?;
            for witness in &filter.equality_witnesses {
                observe()?;
                index
                    .witnesses
                    .entry((witness.fragment, filter.id))
                    .or_default()
                    .push(*witness);
            }
            for (i, producer) in filter.producers.iter().enumerate() {
                observe()?;
                groups
                    .entry((producer.endpoint.fragment, filter.id))
                    .or_default()
                    .push((
                        producer.endpoint.node,
                        RuntimeFilterBindingRole::Producer(i),
                    ));
            }
            for (i, consumer) in filter.consumers.iter().enumerate() {
                observe()?;
                groups
                    .entry((consumer.endpoint.fragment, filter.id))
                    .or_default()
                    .push((
                        consumer.endpoint.node,
                        RuntimeFilterBindingRole::Consumer(i),
                    ));
            }
        }
        let mut last = 0;
        for fragment in plan.fragments().values() {
            observe()?;
            for &filter in fragment.runtime_filters() {
                observe()?;
                if !plan.runtime_filters().contains_key(&filter) {
                    return Err(RuntimeFilterBindingError::AbsentRuntimeFilter {
                        fragment: fragment.id(),
                        filter,
                    }
                    .into());
                }
                let key = (fragment.id(), filter);
                let start = index.bindings.len();
                for &(node, role) in groups.get(&key).into_iter().flatten() {
                    observe()?;
                    index.bindings.push(RuntimeFilterBinding {
                        binding_id: next_binding(&mut last)?,
                        filter,
                        fragment: fragment.id(),
                        node,
                        role,
                    });
                }
                index.ranges.insert(key, start..index.bindings.len());
            }
        }
        Ok(index)
    }
}
