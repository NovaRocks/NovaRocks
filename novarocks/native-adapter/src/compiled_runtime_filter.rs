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

//! The runtime-filter facts one compiled task is bound with.
//!
//! A compiled program names every runtime-filter site by its plan-global
//! binding identity and declares one `RuntimeFilter` binding requirement per
//! site. The package it was compiled from carries its own slice of that
//! numbering in its cuts: each binding names one filter and one endpoint of
//! it. This module projects that slice once per task, so that
//!
//! - the host asks the query context for a session hosting exactly the
//!   program's bindings for this fragment instance, and
//! - the scan binder matches each frozen scan dynamic filter, which is keyed
//!   by its runtime-filter id, to the one consumer binding of that scan.
//!
//! This milestone prunes nothing at the connector: a compiled scan's
//! consumers are applied to its rows by the compiled scan source, and the
//! connector keeps the truthful complete-all dynamic filter.

use std::collections::BTreeMap;

use novarocks_connector_contract::StaticScanDynamicFilter;
use novarocks_local_program::{BindingRequirement, BindingRequirements, FilterConsumerAtExpr};
use novarocks_physical_plan::{
    FragmentPackage, RuntimeFilter, RuntimeFilterBindingRole, RuntimeFilterEndpoint,
    RuntimeFilterId,
};
use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, CompilePhase, CompleteMetadataRequestFacts,
    PureCompileControl,
};

/// What one binding is at its endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompiledRuntimeFilterRole {
    Producer,
    /// `scan_source` says the consumer applies at a scan's source, which is
    /// exactly the consumer a frozen scan dynamic filter describes.
    Consumer {
        scan_source: bool,
    },
}

/// The filter and endpoint one plan-global binding identity names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompiledRuntimeFilterEndpoint {
    filter_id: u32,
    node: u32,
    role: CompiledRuntimeFilterRole,
}

impl CompiledRuntimeFilterEndpoint {
    pub const fn new(filter_id: u32, node: u32, role: CompiledRuntimeFilterRole) -> Self {
        Self {
            filter_id,
            node,
            role,
        }
    }

    pub const fn filter_id(&self) -> u32 {
        self.filter_id
    }

    /// The physical node of the endpoint, in the package's own fragment.
    pub const fn node(&self) -> u32 {
        self.node
    }

    pub const fn role(&self) -> CompiledRuntimeFilterRole {
        self.role
    }
}

/// Every runtime-filter binding one package numbers, by binding identity.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CompiledRuntimeFilterEndpoints {
    by_binding: Vec<(u32, CompiledRuntimeFilterEndpoint)>,
}

#[derive(Debug)]
pub(crate) enum EndpointProjectionFailure {
    Control(CompileControlError),
    Binding(CompiledRuntimeFilterBindingError),
}

impl From<CompileControlError> for EndpointProjectionFailure {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}

impl From<CompiledRuntimeFilterBindingError> for EndpointProjectionFailure {
    fn from(cause: CompiledRuntimeFilterBindingError) -> Self {
        Self::Binding(cause)
    }
}

/// Why the package's own numbered binding cannot resolve to its endpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompiledRuntimeFilterBindingError {
    UnnumberedScanBinding {
        binding: u32,
    },
    ProducerAtScan {
        binding: u32,
    },
    WrongScanNode {
        binding: u32,
        actual: u32,
        expected: u32,
    },
    DuplicateDynamicFilter {
        filter: u32,
    },
    MissingDynamicConsumer {
        filter: u32,
    },
    MultipleDynamicConsumers {
        filter: u32,
        count: usize,
    },
    MissingFrozenDynamicFilter {
        filter: u32,
    },
    NegativeRequirement {
        binding: i32,
    },
    /// Preserve the Native failure vocabulary. Checked LocalProgram bindings
    /// already reject duplicate keys before reaching the Native comparison.
    DuplicateRequirement {
        binding: u32,
    },
    UnknownRequirement {
        binding: u32,
    },
    MissingRequirement {
        binding: u32,
    },
    ForeignFragment {
        binding: u32,
        actual: u32,
        expected: u32,
    },
    UnknownFilter {
        binding: u32,
        filter: u32,
    },
    MissingProducer {
        binding: u32,
        filter: u32,
        index: usize,
    },
    MissingConsumer {
        binding: u32,
        filter: u32,
        index: usize,
    },
    DuplicateBinding {
        binding: u32,
    },
}
impl std::fmt::Display for CompiledRuntimeFilterBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnnumberedScanBinding { binding } => write!(
                f,
                "runtime-filter binding_id={binding} is not numbered by the scan's package"
            ),
            Self::ProducerAtScan { binding } => write!(
                f,
                "runtime-filter binding_id={binding} is a producer, not a consumer of the scan"
            ),
            Self::WrongScanNode {
                binding,
                actual,
                expected,
            } => write!(
                f,
                "runtime-filter binding_id={binding} consumes at node {actual}, not at this scan {expected}"
            ),
            Self::DuplicateDynamicFilter { filter } => write!(
                f,
                "frozen dynamic filter of runtime filter {filter} is stated twice"
            ),
            Self::MissingDynamicConsumer { filter } => write!(
                f,
                "frozen dynamic filter of runtime filter {filter} has no scan-source consumer binding at this scan"
            ),
            Self::MultipleDynamicConsumers { filter, count } => write!(
                f,
                "frozen dynamic filter of runtime filter {filter} corresponds to {count} scan-source consumer bindings, not exactly one"
            ),
            Self::MissingFrozenDynamicFilter { filter } => write!(
                f,
                "scan-source consumer of runtime filter {filter} has no frozen dynamic filter"
            ),
            Self::NegativeRequirement { binding } => write!(
                f,
                "compiled program requires negative runtime-filter binding_id={binding}"
            ),
            Self::DuplicateRequirement { binding } => write!(
                f,
                "compiled program requires runtime-filter binding_id={binding} twice"
            ),
            Self::UnknownRequirement { binding } => write!(
                f,
                "compiled program requires runtime-filter binding_id={binding}, which its package does not number"
            ),
            Self::MissingRequirement { binding } => write!(
                f,
                "package runtime-filter binding_id={binding} has no requirement in its compiled program"
            ),
            Self::ForeignFragment {
                binding,
                actual,
                expected,
            } => write!(
                f,
                "runtime-filter binding_id={binding} names an endpoint in fragment {actual}, not in its package's fragment {expected}"
            ),
            Self::UnknownFilter { binding, filter } => write!(
                f,
                "runtime-filter binding_id={binding} names filter {filter}, which the package's cuts do not carry"
            ),
            Self::MissingProducer {
                binding,
                filter,
                index,
            } => write!(
                f,
                "runtime-filter binding_id={binding} names absent producer {index} of filter {filter}"
            ),
            Self::MissingConsumer {
                binding,
                filter,
                index,
            } => write!(
                f,
                "runtime-filter binding_id={binding} names absent consumer {index} of filter {filter}"
            ),
            Self::DuplicateBinding { binding } => {
                write!(f, "runtime-filter binding_id={binding} is numbered twice")
            }
        }
    }
}
impl std::error::Error for CompiledRuntimeFilterBindingError {}
impl novarocks_execution_contract::failure::FailureProjection
    for CompiledRuntimeFilterBindingError
{
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::*;
        let code = match self {
            Self::UnnumberedScanBinding { .. } => 9310,
            Self::ProducerAtScan { .. } => 9311,
            Self::WrongScanNode { .. } => 9312,
            Self::DuplicateDynamicFilter { .. } => 9313,
            Self::MissingDynamicConsumer { .. } => 9314,
            Self::MultipleDynamicConsumers { .. } => 9315,
            Self::MissingFrozenDynamicFilter { .. } => 9316,
            Self::NegativeRequirement { .. } => 9305,
            Self::DuplicateRequirement { .. } => 9306,
            Self::UnknownRequirement { .. } => 9307,
            Self::MissingRequirement { .. } => 9308,
            Self::ForeignFragment { .. } => 9300,
            Self::UnknownFilter { .. } => 9301,
            Self::MissingProducer { .. } => 9302,
            Self::MissingConsumer { .. } => 9303,
            Self::DuplicateBinding { .. } => 9304,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::NATIVE, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

impl CompiledRuntimeFilterEndpoints {
    pub(crate) fn package_request(
        package: &FragmentPackage,
    ) -> Result<CompleteMetadataRequestFacts, CompileControlError> {
        let cuts = package.cuts();
        let filter_count = cuts.runtime_filters.len();
        let binding_count = cuts.runtime_filter_bindings.len();
        let scratch = std::alloc::Layout::array::<(RuntimeFilterId, &RuntimeFilter)>(filter_count)
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        let table =
            std::alloc::Layout::array::<(u32, CompiledRuntimeFilterEndpoint)>(binding_count)
                .map_err(|_| CompileControlError::ResourceExhausted)?;
        Ok(CompleteMetadataRequestFacts {
            allocation_requests_upper_bound: usize::from(filter_count != 0)
                + usize::from(binding_count != 0),
            allocation_request_bytes_upper_bound: scratch
                .size()
                .checked_add(table.size())
                .ok_or(CompileControlError::ResourceExhausted)?,
        })
    }

    /// Projects the task-executed bindings of the package's cuts.
    /// Every binding still resolves to one of the package's own endpoints
    /// in this fragment, including frontend-only scan activation gates.
    pub(crate) fn from_package_in(
        package: &FragmentPackage,
        control: &dyn PureCompileControl,
    ) -> Result<Self, EndpointProjectionFailure> {
        let fragment = package.fragment().id();
        let cuts = package.cuts();
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let mut filters = Vec::new();
        filters
            .try_reserve_exact(cuts.runtime_filters.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for filter in &cuts.runtime_filters {
            work.step()?;
            filters.push((filter.id, filter));
        }
        let mut sort_failure = Ok(());
        filters.sort_unstable_by(|(left, _), (right, _)| {
            if sort_failure.is_ok() {
                sort_failure = work.step();
            }
            left.cmp(right)
        });
        sort_failure?;
        work.flush()?;
        let local = |binding: u32, endpoint: &RuntimeFilterEndpoint| {
            if endpoint.fragment == fragment {
                Ok(endpoint.node.get())
            } else {
                Err(CompiledRuntimeFilterBindingError::ForeignFragment {
                    binding,
                    actual: endpoint.fragment.get(),
                    expected: fragment.get(),
                })
            }
        };
        let mut endpoints = Vec::new();
        endpoints
            .try_reserve_exact(cuts.runtime_filter_bindings.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for cut in cuts.runtime_filter_bindings.iter() {
            work.step()?;
            let filter = filters
                .binary_search_by_key(&cut.filter, |(id, _)| *id)
                .map(|index| filters[index].1)
                .map_err(|_| CompiledRuntimeFilterBindingError::UnknownFilter {
                    binding: cut.binding_id,
                    filter: cut.filter.get(),
                })?;
            let endpoint = match cut.role {
                RuntimeFilterBindingRole::Producer(index) => {
                    let producer = filter.producers.get(index).ok_or(
                        CompiledRuntimeFilterBindingError::MissingProducer {
                            binding: cut.binding_id,
                            filter: filter.id.get(),
                            index,
                        },
                    )?;
                    CompiledRuntimeFilterEndpoint::new(
                        filter.id.get(),
                        local(cut.binding_id, &producer.endpoint)?,
                        CompiledRuntimeFilterRole::Producer,
                    )
                }
                RuntimeFilterBindingRole::Consumer(index) => {
                    let consumer = filter.consumers.get(index).ok_or(
                        CompiledRuntimeFilterBindingError::MissingConsumer {
                            binding: cut.binding_id,
                            filter: filter.id.get(),
                            index,
                        },
                    )?;
                    let node = local(cut.binding_id, &consumer.endpoint)?;
                    // The package retains the original mandatory cut. The FE
                    // consumes its presence feedback before the provider opens.
                    if consumer.is_required_scope_scan() {
                        continue;
                    }
                    CompiledRuntimeFilterEndpoint::new(
                        filter.id.get(),
                        node,
                        CompiledRuntimeFilterRole::Consumer {
                            scan_source: consumer.constrains_provider_scan_value(),
                        },
                    )
                }
            };
            endpoints.push((cut.binding_id, endpoint));
        }
        work.finish()?;
        // The sealed package proved that its local cuts are in binding order.
        // The executable subset keeps that order when FE activation cuts leave gaps.
        Ok(Self {
            by_binding: endpoints,
        })
    }

    /// One endpoint per binding identity; duplicates are a local contract failure.
    pub fn try_from_endpoints(
        endpoints: impl IntoIterator<Item = (u32, CompiledRuntimeFilterEndpoint)>,
    ) -> Result<Self, CompiledRuntimeFilterBindingError> {
        let mut by_binding = BTreeMap::new();
        for (binding, endpoint) in endpoints {
            if by_binding.insert(binding, endpoint).is_some() {
                return Err(CompiledRuntimeFilterBindingError::DuplicateBinding { binding });
            }
        }
        Ok(Self {
            by_binding: by_binding.into_iter().collect(),
        })
    }

    pub fn get(&self, binding_id: u32) -> Option<&CompiledRuntimeFilterEndpoint> {
        self.by_binding
            .binary_search_by_key(&binding_id, |(id, _)| *id)
            .ok()
            .map(|position| &self.by_binding[position].1)
    }

    pub fn binding_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.by_binding.iter().map(|(id, _)| *id)
    }

    pub(crate) fn debug_binding_ids(&self) -> impl std::fmt::Debug + '_ {
        std::fmt::from_fn(|formatter| formatter.debug_set().entries(self.binding_ids()).finish())
    }

    pub fn is_empty(&self) -> bool {
        self.by_binding.is_empty()
    }
}

/// The runtime-filter bindings a compiled program's `requirements` name,
/// which must be exactly the executable bindings in its package's cut.
///
/// The program's `RuntimeFilter` requirements are its statement of the
/// bindings it executes; Execution separately proves each one has exactly one
/// site. A program that requires a binding its package never numbered, or
/// that drops one of those bindings, would bind a session that disagrees
/// with what the frontend deployed for this fragment, so both are refused.
pub fn validate_program_runtime_filter_bindings(
    requirements: &BindingRequirements,
    endpoints: &CompiledRuntimeFilterEndpoints,
) -> Result<(), CompiledRuntimeFilterBindingError> {
    // BindingRequirements has already rejected duplicate keys, including RF
    // keys. Preserve source order for negatives and binding order for unknowns.
    let bindings = || {
        requirements
            .entries()
            .iter()
            .filter_map(|entry| match entry {
                BindingRequirement::RuntimeFilter { binding_id } => Some(*binding_id),
                _ => None,
            })
    };
    let mut count = 0;
    let mut first_unknown = None;
    for id in bindings() {
        let binding = u32::try_from(id)
            .map_err(|_| CompiledRuntimeFilterBindingError::NegativeRequirement { binding: id })?;
        if endpoints.get(binding).is_none() {
            first_unknown = Some(first_unknown.map_or(binding, |prior: u32| prior.min(binding)));
        }
        count += 1;
    }
    if let Some(binding) = first_unknown {
        return Err(CompiledRuntimeFilterBindingError::UnknownRequirement { binding });
    }
    if count == endpoints.by_binding.len() {
        return Ok(());
    }

    // All requirements are unique members of the sorted endpoint table now.
    // Once a prefix is deficient, every longer prefix is also deficient.
    // Search only on failure to preserve the smallest missing binding without
    // building another index or taking a quadratic scan of the requirements.
    let mut low = 0;
    let mut high = endpoints.by_binding.len();
    while low < high {
        let mid = low + (high - low) / 2;
        let last = endpoints.by_binding[mid].0;
        let present = bindings().filter(|id| *id as u32 <= last).count();
        if present == mid + 1 {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Err(CompiledRuntimeFilterBindingError::MissingRequirement {
        binding: endpoints.by_binding[low].0,
    })
}

/// The exact scan-source consumers and frozen dynamic declarations at one scan.
pub(crate) struct ScanDynamicFilterValidation<'a> {
    dynamic_filters: &'a [StaticScanDynamicFilter],
    consumers: &'a [FilterConsumerAtExpr],
    endpoints: &'a CompiledRuntimeFilterEndpoints,
    occurrences: usize,
}

impl<'a> ScanDynamicFilterValidation<'a> {
    /// Check consumer headers before requesting workspace. Preserve the original
    /// source-order refusal and avoid funding a comparison with one side empty.
    pub(crate) fn check(
        scan_node: u32,
        dynamic_filters: &'a [StaticScanDynamicFilter],
        consumers: &'a [FilterConsumerAtExpr],
        endpoints: &'a CompiledRuntimeFilterEndpoints,
        control: &dyn PureCompileControl,
    ) -> Result<Option<Self>, EndpointProjectionFailure> {
        use CompiledRuntimeFilterBindingError as Refusal;
        if consumers.is_empty() && dynamic_filters.is_empty() {
            return Ok(None);
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let mut source_count = 0;
        let mut first_source = None;
        for site in consumers {
            work.step()?;
            let binding = site.consumer.binding_id();
            let endpoint = endpoints
                .get(binding)
                .ok_or(Refusal::UnnumberedScanBinding { binding })?;
            let CompiledRuntimeFilterRole::Consumer { scan_source } = endpoint.role() else {
                return Err(Refusal::ProducerAtScan { binding }.into());
            };
            if endpoint.node() != scan_node {
                return Err(Refusal::WrongScanNode {
                    binding,
                    actual: endpoint.node(),
                    expected: scan_node,
                }
                .into());
            }
            if scan_source {
                source_count += 1usize;
                let filter = endpoint.filter_id();
                first_source = Some(first_source.map_or(filter, |first: u32| first.min(filter)));
            }
        }
        let result = match (first_source, dynamic_filters.first()) {
            (None, None) => Ok(None),
            (None, Some(first)) => Err(Refusal::MissingDynamicConsumer {
                filter: first.filter_id(),
            }
            .into()),
            (Some(filter), None) => Err(Refusal::MissingFrozenDynamicFilter { filter }.into()),
            (Some(_), Some(_)) => {
                let occurrences = source_count
                    .checked_add(dynamic_filters.len())
                    .ok_or(CompileControlError::ResourceExhausted)?;
                Ok(Some(Self {
                    dynamic_filters,
                    consumers,
                    endpoints,
                    occurrences,
                }))
            }
        };
        work.finish_result(result, EndpointProjectionFailure::Control)
    }

    pub(crate) fn requests(&self) -> Result<CompleteMetadataRequestFacts, CompileControlError> {
        Ok(CompleteMetadataRequestFacts {
            allocation_requests_upper_bound: 1,
            allocation_request_bytes_upper_bound: std::alloc::Layout::array::<(u32, usize)>(
                self.occurrences,
            )
            .map_err(|_| CompileControlError::ResourceExhausted)?
            .size(),
        })
    }

    pub(crate) fn compare(
        self,
        control: &dyn PureCompileControl,
    ) -> Result<(), EndpointProjectionFailure> {
        use CompiledRuntimeFilterBindingError as Refusal;

        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(self.occurrences)
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        // Consumer occurrences use ordinal zero; frozen declarations use
        // their exact one-based source position.
        for site in self.consumers {
            work.step()?;
            let endpoint = self
                .endpoints
                .get(site.consumer.binding_id())
                .expect("checked scan consumer");
            if endpoint.role() == (CompiledRuntimeFilterRole::Consumer { scan_source: true }) {
                rows.push((endpoint.filter_id(), 0));
            }
        }
        for (ordinal, filter) in self.dynamic_filters.iter().enumerate() {
            work.step()?;
            rows.push((filter.filter_id(), ordinal + 1));
        }
        sort_scan_filter_occurrences(&mut rows, &mut work)?;

        let mut earliest = None::<(usize, Refusal)>;
        let mut missing = None;
        let mut remaining = rows.as_slice();
        while let Some(&(filter, _)) = remaining.first() {
            let mut consumer_count = 0;
            let mut first_declaration = None;
            let mut repeated = None;
            while let Some((&(next, ordinal), tail)) = remaining.split_first() {
                if next != filter {
                    break;
                }
                work.step()?;
                remaining = tail;
                if ordinal == 0 {
                    consumer_count += 1;
                } else if first_declaration.is_none() {
                    first_declaration = Some(ordinal);
                } else if repeated.is_none() {
                    repeated = Some(ordinal);
                }
            }
            let failure = match (consumer_count, first_declaration) {
                (_, None) => {
                    missing.get_or_insert(filter);
                    None
                }
                (0, Some(ordinal)) => Some((ordinal, Refusal::MissingDynamicConsumer { filter })),
                (1, Some(_)) => {
                    repeated.map(|ordinal| (ordinal, Refusal::DuplicateDynamicFilter { filter }))
                }
                (count, Some(ordinal)) => {
                    Some((ordinal, Refusal::MultipleDynamicConsumers { filter, count }))
                }
            };
            if let Some((ordinal, cause)) = failure
                && earliest.as_ref().is_none_or(|(prior, _)| ordinal < *prior)
            {
                earliest = Some((ordinal, cause));
            }
        }
        let result = match (earliest, missing) {
            (Some((_, cause)), _) => Err(cause.into()),
            (None, Some(filter)) => Err(Refusal::MissingFrozenDynamicFilter { filter }.into()),
            (None, None) => Ok(()),
        };
        work.finish_result(result, EndpointProjectionFailure::Control)
    }
}

// In-place heapsort. The original preparation refusal terminates the sort at
// its own checkpoint without waiting for an infallible comparator to finish.
fn sort_scan_filter_occurrences(
    rows: &mut [(u32, usize)],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    fn sift(
        rows: &mut [(u32, usize)],
        mut root: usize,
        end: usize,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), CompileControlError> {
        while root < end / 2 {
            let mut child = root * 2 + 1;
            work.step()?;
            if child + 1 < end && rows[child] < rows[child + 1] {
                child += 1;
            }
            work.step()?;
            if rows[root] >= rows[child] {
                break;
            }
            rows.swap(root, child);
            root = child;
        }
        Ok(())
    }
    let end = rows.len();
    for root in (0..end / 2).rev() {
        sift(rows, root, end, work)?;
    }
    for end in (1..end).rev() {
        work.step()?;
        rows.swap(0, end);
        sift(rows, 0, end, work)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::compiled_scan_binding::tests::{ScanMembershipKey, Unbounded, layout};

    use super::*;

    const SCAN: u32 = 10;

    fn validate_scan_dynamic_filters(
        scan_node: u32,
        dynamic_filters: &[StaticScanDynamicFilter],
        consumers: &[FilterConsumerAtExpr],
        endpoints: &CompiledRuntimeFilterEndpoints,
    ) -> Result<(), CompiledRuntimeFilterBindingError> {
        let result = ScanDynamicFilterValidation::check(
            scan_node,
            dynamic_filters,
            consumers,
            endpoints,
            &Unbounded,
        )
        .and_then(|validation| match validation {
            Some(body) => body.compare(&Unbounded),
            None => Ok(()),
        });
        result.map_err(|error| match error {
            EndpointProjectionFailure::Binding(cause) => cause,
            EndpointProjectionFailure::Control(cause) => panic!("fixture control: {cause}"),
        })
    }

    fn dynamic(filter_id: u32) -> StaticScanDynamicFilter {
        StaticScanDynamicFilter::new(filter_id, Arc::from("v0"))
    }

    fn endpoints(
        entries: &[(u32, u32, u32, CompiledRuntimeFilterRole)],
    ) -> CompiledRuntimeFilterEndpoints {
        CompiledRuntimeFilterEndpoints::try_from_endpoints(entries.iter().map(
            |(binding_id, filter_id, node, role)| {
                (
                    *binding_id,
                    CompiledRuntimeFilterEndpoint::new(*filter_id, *node, *role),
                )
            },
        ))
        .expect("distinct bindings")
    }

    const SCAN_SOURCE: CompiledRuntimeFilterRole =
        CompiledRuntimeFilterRole::Consumer { scan_source: true };
    const NODE_OUTPUT: CompiledRuntimeFilterRole =
        CompiledRuntimeFilterRole::Consumer { scan_source: false };

    #[test]
    fn scan_filter_workspace_uses_exact_layout_and_refuses_on_original_sort_checkpoint() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct StopDuringSort(AtomicUsize);
        impl PureCompileControl for StopDuringSort {
            fn checkpoint(
                &self,
                phase: CompilePhase,
                units: u32,
            ) -> Result<(), CompileControlError> {
                assert_eq!(phase, CompilePhase::LowerProgram);
                let call = self.0.fetch_add(1, Ordering::Relaxed);
                if call == 3 {
                    assert_eq!(units, novarocks_type_contract::MAX_UNOBSERVED_COMPILE_WORK);
                    return Err(CompileControlError::DeadlineExceeded);
                }
                Ok(())
            }
        }

        let key = ScanMembershipKey::new(&layout());
        let table = endpoints(&[(3, 7, SCAN, SCAN_SOURCE), (4, 9, SCAN, NODE_OUTPUT)]);
        let mut consumers = (0..512).map(|_| key.consumer(3)).collect::<Vec<_>>();
        consumers.push(key.consumer(4));
        let filters = [dynamic(7)];
        let body =
            ScanDynamicFilterValidation::check(SCAN, &filters, &consumers, &table, &Unbounded)
                .unwrap()
                .unwrap();
        let requests = body.requests().unwrap();
        assert_eq!(requests.allocation_requests_upper_bound, 1);
        assert_eq!(
            requests.allocation_request_bytes_upper_bound,
            std::alloc::Layout::array::<(u32, usize)>(513)
                .unwrap()
                .size()
        );
        let control = StopDuringSort(AtomicUsize::new(0));
        assert!(matches!(
            body.compare(&control),
            Err(EndpointProjectionFailure::Control(
                CompileControlError::DeadlineExceeded
            ))
        ));
        assert_eq!(control.0.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn each_dynamic_filter_matches_exactly_one_scan_source_consumer_binding() {
        let key = ScanMembershipKey::new(&layout());
        // Filter 7 is consumed at the scan source through binding 3; filter
        // 9 is consumed at the scan's output through binding 4 and carries no
        // dynamic filter.
        let table = endpoints(&[(3, 7, SCAN, SCAN_SOURCE), (4, 9, SCAN, NODE_OUTPUT)]);
        validate_scan_dynamic_filters(
            SCAN,
            &[dynamic(7)],
            &[key.consumer(3), key.consumer(4)],
            &table,
        )
        .expect("filter 7 is binding 3's");
        validate_scan_dynamic_filters(SCAN, &[], &[], &table).expect("an unfiltered scan");
    }

    #[test]
    fn a_dynamic_filter_without_its_consumer_binding_is_refused() {
        let key = ScanMembershipKey::new(&layout());
        let table = endpoints(&[(3, 7, SCAN, SCAN_SOURCE)]);
        let missing = validate_scan_dynamic_filters(SCAN, &[dynamic(7)], &[], &table)
            .expect_err("no site consumes filter 7");
        assert_eq!(
            missing,
            CompiledRuntimeFilterBindingError::MissingDynamicConsumer { filter: 7 }
        );
        let other = validate_scan_dynamic_filters(SCAN, &[dynamic(8)], &[key.consumer(3)], &table)
            .expect_err("filter 8 is nobody's");
        assert_eq!(
            other,
            CompiledRuntimeFilterBindingError::MissingDynamicConsumer { filter: 8 }
        );
    }

    #[test]
    fn a_scan_source_consumer_without_its_dynamic_filter_is_refused() {
        let key = ScanMembershipKey::new(&layout());
        let table = endpoints(&[(3, 7, SCAN, SCAN_SOURCE)]);
        let error = validate_scan_dynamic_filters(SCAN, &[], &[key.consumer(3)], &table)
            .expect_err("binding 3 applies at the source");
        assert_eq!(
            error,
            CompiledRuntimeFilterBindingError::MissingFrozenDynamicFilter { filter: 7 }
        );
    }

    #[test]
    fn two_consumer_bindings_of_one_dynamic_filter_are_refused() {
        let key = ScanMembershipKey::new(&layout());
        let table = endpoints(&[(3, 7, SCAN, SCAN_SOURCE), (5, 7, SCAN, SCAN_SOURCE)]);
        let error = validate_scan_dynamic_filters(
            SCAN,
            &[dynamic(7)],
            &[key.consumer(3), key.consumer(5)],
            &table,
        )
        .expect_err("one dynamic filter, two bindings");
        assert_eq!(
            error,
            CompiledRuntimeFilterBindingError::MultipleDynamicConsumers {
                filter: 7,
                count: 2
            }
        );
        let twice = validate_scan_dynamic_filters(
            SCAN,
            &[dynamic(7), dynamic(7)],
            &[key.consumer(3)],
            &endpoints(&[(3, 7, SCAN, SCAN_SOURCE)]),
        )
        .expect_err("a dynamic filter stated twice");
        assert_eq!(
            twice,
            CompiledRuntimeFilterBindingError::DuplicateDynamicFilter { filter: 7 }
        );
    }

    #[test]
    fn a_site_binding_that_is_not_a_consumer_of_this_scan_is_refused() {
        let key = ScanMembershipKey::new(&layout());
        let table = endpoints(&[
            (3, 7, SCAN + 1, SCAN_SOURCE),
            (4, 7, SCAN, CompiledRuntimeFilterRole::Producer),
        ]);
        let elsewhere = validate_scan_dynamic_filters(SCAN, &[], &[key.consumer(3)], &table)
            .expect_err("binding 3 consumes at another node");
        assert_eq!(
            elsewhere,
            CompiledRuntimeFilterBindingError::WrongScanNode {
                binding: 3,
                actual: SCAN + 1,
                expected: SCAN
            }
        );
        let producer = validate_scan_dynamic_filters(SCAN, &[], &[key.consumer(4)], &table)
            .expect_err("binding 4 is a producer");
        assert_eq!(
            producer,
            CompiledRuntimeFilterBindingError::ProducerAtScan { binding: 4 }
        );
        let unnumbered = validate_scan_dynamic_filters(SCAN, &[], &[key.consumer(6)], &table)
            .expect_err("binding 6 is unnumbered");
        assert_eq!(
            unnumbered,
            CompiledRuntimeFilterBindingError::UnnumberedScanBinding { binding: 6 }
        );
    }

    fn requirements(binding_ids: &[i32]) -> BindingRequirements {
        BindingRequirements::try_new(
            binding_ids
                .iter()
                .map(|binding_id| BindingRequirement::RuntimeFilter {
                    binding_id: *binding_id,
                })
                .collect(),
        )
        .expect("distinct requirements")
    }

    #[test]
    fn a_program_binds_exactly_the_bindings_its_package_numbers() {
        let table = endpoints(&[
            (3, 7, SCAN, SCAN_SOURCE),
            (4, 7, SCAN + 1, CompiledRuntimeFilterRole::Producer),
        ]);
        assert_eq!(
            validate_program_runtime_filter_bindings(&requirements(&[4, 3]), &table),
            Ok(())
        );
        // The ordinary case: no site, nothing numbered, nothing to bind.
        assert_eq!(
            validate_program_runtime_filter_bindings(
                &requirements(&[]),
                &CompiledRuntimeFilterEndpoints::default()
            ),
            Ok(())
        );

        let invented = validate_program_runtime_filter_bindings(&requirements(&[9, 3, 5]), &table)
            .expect_err("the lowest unknown binding precedes any missing binding");
        assert_eq!(
            invented,
            super::CompiledRuntimeFilterBindingError::UnknownRequirement { binding: 5 }
        );
        let dropped = validate_program_runtime_filter_bindings(&requirements(&[3]), &table)
            .expect_err("binding 4 has no site");
        assert_eq!(
            dropped,
            super::CompiledRuntimeFilterBindingError::MissingRequirement { binding: 4 }
        );
        let dropped = validate_program_runtime_filter_bindings(&requirements(&[]), &table)
            .expect_err("the first missing binding is selected if there is more than one");
        assert_eq!(
            dropped,
            super::CompiledRuntimeFilterBindingError::MissingRequirement { binding: 3 }
        );
        let negative =
            validate_program_runtime_filter_bindings(&requirements(&[8, -2, -1]), &table)
                .expect_err("the first negative in requirement order precedes unknown or missing");
        assert_eq!(
            negative,
            super::CompiledRuntimeFilterBindingError::NegativeRequirement { binding: -2 }
        );
        assert!(matches!(
            BindingRequirements::try_new(vec![
                BindingRequirement::RuntimeFilter { binding_id: 4 },
                BindingRequirement::RuntimeFilter { binding_id: 4 },
                BindingRequirement::RuntimeFilter { binding_id: -1 },
            ]),
            Err(novarocks_local_program::BindingRequirementsError::Duplicate)
        ));
    }

    #[test]
    fn a_binding_numbered_twice_is_refused() {
        let endpoint = CompiledRuntimeFilterEndpoint::new(7, SCAN, SCAN_SOURCE);
        let error =
            CompiledRuntimeFilterEndpoints::try_from_endpoints([(3, endpoint), (3, endpoint)])
                .expect_err("binding 3 twice");
        assert_eq!(
            error,
            super::CompiledRuntimeFilterBindingError::DuplicateBinding { binding: 3 }
        );
        use novarocks_execution_contract::failure::{FailureClass, FailureProjection};
        assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(error.failure_fact().reason().code(), 9304);
    }
}
