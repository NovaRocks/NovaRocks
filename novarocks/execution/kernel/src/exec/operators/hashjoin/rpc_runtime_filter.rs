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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::runtime::task::{ExecutionFailure, ExecutionResult};
fn producer_contract(detail: String) -> ExecutionFailure {
    execution::RuntimeFilterContractViolation::new(
        execution::RuntimeFilterContractViolationKind::ContractMismatch,
        detail,
    )
    .into()
}
fn producer_partition(detail: String) -> ExecutionFailure {
    execution::RuntimeFilterContractViolation::new(
        execution::RuntimeFilterContractViolationKind::InvalidPartitionCount,
        detail,
    )
    .into()
}
use crate::runtime_filter as execution;
use arrow::array::ArrayRef;
use arrow::datatypes::DataType;

use crate::runtime_filter::RuntimeFilterExecutionContract;

#[derive(Default)]
struct ProducerInstanceCoordinator {
    failed: AtomicBool,
}

#[derive(Clone, Copy)]
enum RpcMembershipInput {
    Key(usize),
    ContentDemand(usize),
    BuildPresence,
}

#[derive(Clone)]
struct RpcMembershipProducerBinding {
    input: RpcMembershipInput,
    contract: execution::RuntimeFilterProducerContract,
    session: execution::RuntimeFilterSessionRef,
    coordinator: Arc<ProducerInstanceCoordinator>,
}

impl RpcMembershipProducerBinding {
    #[cfg(test)]
    fn for_test(
        binding_id: u32,
        join_key_ordinal: usize,
        data_type: arrow::datatypes::DataType,
        session: execution::RuntimeFilterSessionRef,
    ) -> Self {
        let schema = execution::RuntimeFilterMembershipSchema::new(
            &data_type,
            execution::RuntimeFilterNullSemantics::NeverMatches,
        )
        .expect("test membership schema");
        Self {
            input: RpcMembershipInput::Key(join_key_ordinal),
            contract: execution::RuntimeFilterProducerContract::membership(
                execution::RuntimeFilterBindingId::new(binding_id),
                execution::RuntimeFilterChannelId::new(binding_id),
                RuntimeFilterExecutionContract::Membership(schema),
            )
            .expect("test membership producer contract"),
            session,
            coordinator: Arc::new(ProducerInstanceCoordinator::default()),
        }
    }

    /// The checks every hash-join membership producer passes, whatever
    /// supplies its build key: the key's null-safe equality flag fixes the
    /// membership NULL semantics, and `key_type`, the frozen type of the
    /// evaluated build key, must be the membership key type.
    fn checked(
        contract: &execution::RuntimeFilterProducerContract,
        join_key_ordinal: usize,
        eq_null_safe: &[bool],
        key_type: impl FnOnce() -> ExecutionResult<arrow::datatypes::DataType>,
        session: execution::RuntimeFilterSessionRef,
    ) -> ExecutionResult<Self> {
        let binding_id = contract.binding_id().get();
        let expected_null_semantics = match eq_null_safe.get(join_key_ordinal).copied() {
            Some(false) => execution::RuntimeFilterNullSemantics::NeverMatches,
            Some(true) => execution::RuntimeFilterNullSemantics::NullSafeEqual,
            None => {
                return Err(producer_contract(format!(
                    "runtime filter binding_id={binding_id} join key ordinal {join_key_ordinal} has no null-safe equality flag"
                )));
            }
        };
        Self::checked_membership(
            contract,
            RpcMembershipInput::Key(join_key_ordinal),
            expected_null_semantics,
            key_type()?,
            session,
        )
    }

    fn checked_membership(
        contract: &execution::RuntimeFilterProducerContract,
        input: RpcMembershipInput,
        expected_null_semantics: execution::RuntimeFilterNullSemantics,
        data_type: arrow::datatypes::DataType,
        session: execution::RuntimeFilterSessionRef,
    ) -> ExecutionResult<Self> {
        let binding_id = contract.binding_id().get();
        if contract.kind() != execution::RuntimeFilterProducerKind::Membership {
            return Err(producer_contract(format!(
                "runtime filter binding_id={binding_id} requires a membership producer contract"
            )));
        }
        let RuntimeFilterExecutionContract::Membership(membership_schema) = contract.contract()
        else {
            return Err(producer_contract(format!(
                "runtime filter binding_id={binding_id} requires a membership contract"
            )));
        };
        if membership_schema.key_data_type() != &data_type
            || membership_schema.null_semantics() != expected_null_semantics
        {
            let build_input = match input {
                RpcMembershipInput::Key(ordinal) | RpcMembershipInput::ContentDemand(ordinal) => {
                    format!("build key ordinal {ordinal}")
                }
                RpcMembershipInput::BuildPresence => "the required build presence".into(),
            };
            return Err(producer_contract(format!(
                "runtime filter binding_id={binding_id} membership schema does not match {build_input}"
            )));
        }
        Ok(Self {
            input,
            contract: contract.clone(),
            session,
            coordinator: Arc::new(ProducerInstanceCoordinator::default()),
        })
    }

    fn binding_id(&self) -> u32 {
        self.contract.binding_id().get()
    }
}

pub(crate) struct WorkerRuntimeFilterProducerFactory {
    bindings: Vec<RpcMembershipProducerBinding>,
    local_partition_count: u32,
}

impl WorkerRuntimeFilterProducerFactory {
    pub(crate) fn from_content_demand(
        producers: &[(usize, execution::RuntimeFilterProducerContract)],
        mut key_type: impl FnMut(usize) -> ExecutionResult<arrow::datatypes::DataType>,
        session: execution::RuntimeFilterSessionRef,
    ) -> ExecutionResult<Self> {
        let bindings = producers
            .iter()
            .map(|(ordinal, contract)| {
                RpcMembershipProducerBinding::checked_membership(
                    contract,
                    RpcMembershipInput::ContentDemand(*ordinal),
                    execution::RuntimeFilterNullSemantics::NullSafeEqual,
                    key_type(*ordinal)?,
                    Arc::clone(&session),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            bindings,
            local_partition_count: 1,
        })
    }

    /// The membership producers of one compiled hash join. Each producer is
    /// the build-key ordinal it observes and its runtime contract;
    /// `build_key_type` gives the static type of the compiled build-key root
    /// at an ordinal, which is the type of every key array it evaluates.
    pub(crate) fn from_compiled(
        producers: &[(usize, execution::RuntimeFilterProducerContract)],
        eq_null_safe: &[bool],
        mut build_key_type: impl FnMut(usize) -> ExecutionResult<arrow::datatypes::DataType>,
        session: execution::RuntimeFilterSessionRef,
        local_partition_count: i32,
    ) -> ExecutionResult<Self> {
        let local_partition_count = checked_local_partition_count(local_partition_count)?;
        let bindings = producers
            .iter()
            .map(|(join_key_ordinal, contract)| {
                RpcMembershipProducerBinding::checked(
                    contract,
                    *join_key_ordinal,
                    eq_null_safe,
                    || build_key_type(*join_key_ordinal),
                    Arc::clone(&session),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            bindings,
            local_partition_count,
        })
    }

    pub(crate) fn with_exact_true_build_input(
        mut self,
        producer: execution::RuntimeFilterProducerContract,
        session: execution::RuntimeFilterSessionRef,
    ) -> ExecutionResult<Self> {
        if self.bindings.iter().any(|binding| {
            binding.contract.binding_id() == producer.binding_id()
                || matches!(binding.input, RpcMembershipInput::BuildPresence)
        }) {
            return Err(producer_contract(
                "repeated join build presence binding".into(),
            ));
        }
        self.bindings
            .push(RpcMembershipProducerBinding::checked_membership(
                &producer,
                RpcMembershipInput::BuildPresence,
                execution::RuntimeFilterNullSemantics::NullSafeEqual,
                DataType::Boolean,
                session,
            )?);
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        session: execution::RuntimeFilterSessionRef,
        local_partition_count: u32,
    ) -> ExecutionResult<Self> {
        if local_partition_count == 0 {
            return Err(producer_partition(
                "runtime filter build DOP must be positive".to_string(),
            ));
        }
        Ok(Self {
            bindings: vec![RpcMembershipProducerBinding::for_test(
                17,
                0,
                arrow::datatypes::DataType::Int32,
                session,
            )],
            local_partition_count,
        })
    }

    pub(crate) const fn local_partition_count(&self) -> u32 {
        self.local_partition_count
    }

    pub(crate) fn create_for_driver(
        &self,
        actual_dop: i32,
        local_index: i32,
    ) -> ExecutionResult<WorkerRuntimeFilterProducerSet> {
        let actual_dop = u32::try_from(actual_dop).map_err(|_| {
            producer_partition(format!(
                "runtime filter actual DOP {actual_dop} cannot be represented"
            ))
        })?;
        if actual_dop != self.local_partition_count {
            return Err(producer_partition(format!(
                "runtime filter build DOP drifted between factory build and operator creation: expected={} actual={actual_dop}",
                self.local_partition_count
            )));
        }
        let local_index = u32::try_from(local_index).map_err(|_| {
            producer_partition(format!(
                "runtime filter local driver index {local_index} cannot be represented"
            ))
        })?;
        if local_index >= actual_dop {
            return Err(producer_partition(format!(
                "runtime filter local driver index {local_index} is outside DOP {actual_dop}"
            )));
        }
        Ok(WorkerRuntimeFilterProducerSet {
            streams: self
                .bindings
                .iter()
                .cloned()
                .map(|binding| RpcMembershipProducerStream::new(binding, local_index))
                .collect(),
            completed: false,
        })
    }
}

fn checked_local_partition_count(local_partition_count: i32) -> ExecutionResult<u32> {
    let local_partition_count = u32::try_from(local_partition_count).map_err(|_| {
        producer_partition(format!(
            "runtime filter build DOP {local_partition_count} cannot be represented as a partition count"
        ))
    })?;
    if local_partition_count == 0 {
        return Err(producer_partition(
            "runtime filter build DOP must be positive".to_string(),
        ));
    }
    Ok(local_partition_count)
}

pub(crate) struct WorkerRuntimeFilterProducerSet {
    streams: Vec<RpcMembershipProducerStream>,
    completed: bool,
}

impl WorkerRuntimeFilterProducerSet {
    pub(crate) fn accepts_input(&self) -> bool {
        !self.completed
            && self.streams.iter().any(|stream| {
                stream.phase != StreamPhase::Ended
                    && !stream.binding.coordinator.failed.load(Ordering::Acquire)
            })
    }

    pub(crate) fn bind(&mut self, local_partition_count: u32) -> ExecutionResult<()> {
        for stream in &mut self.streams {
            if let Err(error) = stream.bind(local_partition_count) {
                let _ =
                    self.fail_incomplete(execution::RuntimeFilterProducerFailure::ExecutionFailed);
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) fn submit(&mut self, key_arrays: &[ArrayRef]) -> ExecutionResult<()> {
        self.submit_build_input(key_arrays, 0)
    }

    pub(crate) fn requires_build_presence(&self) -> bool {
        self.streams
            .iter()
            .any(RpcMembershipProducerStream::requires_build_presence)
    }

    pub(crate) fn submit_build_input(
        &mut self,
        key_arrays: &[ArrayRef],
        rows: usize,
    ) -> ExecutionResult<()> {
        if self.completed {
            return Ok(());
        }
        for index in 0..self.streams.len() {
            match self.streams[index].submit(key_arrays, rows) {
                Ok(RpcMembershipSubmitOutcome::Applied) => {}
                Ok(RpcMembershipSubmitOutcome::Unavailable) => {
                    self.streams[index]
                        .fail(execution::RuntimeFilterProducerFailure::UpstreamUnavailable)?;
                }
                Err(error) => {
                    let _ = self
                        .fail_incomplete(execution::RuntimeFilterProducerFailure::ExecutionFailed);
                    self.completed = true;
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> ExecutionResult<()> {
        if self.completed {
            return Ok(());
        }
        for index in 0..self.streams.len() {
            if let Err(error) = self.streams[index].finish() {
                let _ =
                    self.fail_incomplete(execution::RuntimeFilterProducerFailure::ExecutionFailed);
                self.completed = true;
                return Err(error);
            }
        }
        self.completed = true;
        Ok(())
    }

    pub(crate) fn fail(
        &mut self,
        reason: execution::RuntimeFilterProducerFailure,
    ) -> ExecutionResult<()> {
        if self.completed {
            return Ok(());
        }
        let result = self.fail_incomplete(reason);
        self.completed = true;
        result
    }

    fn fail_incomplete(
        &mut self,
        reason: execution::RuntimeFilterProducerFailure,
    ) -> ExecutionResult<()> {
        let mut first_error = None;
        for stream in &mut self.streams {
            if let Err(error) = stream.fail(reason)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl Drop for WorkerRuntimeFilterProducerSet {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.fail_incomplete(execution::RuntimeFilterProducerFailure::ExecutionFailed);
        }
    }
}

/// What one partition still owes its channel and its build input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StreamPhase {
    /// The contribution is still open.
    Contributing,
    /// An ordinary join key owes no contribution, because it already handed
    /// over an unconstrained one or its channel closed before it could open.
    /// The build input must still satisfy the frozen key contract.
    ValidatingInput,
    Ended,
}

struct RpcMembershipProducerStream {
    binding: RpcMembershipProducerBinding,
    partition_id: execution::PartitionId,
    collector: Option<execution::membership::MembershipCollector>,
    next_sequence: u64,
    phase: StreamPhase,
    saw_build_rows: bool,
    producer: Option<execution::SharedRuntimeFilterProducer>,
}

enum RpcMembershipSubmitOutcome {
    Applied,
    Unavailable,
}

impl RpcMembershipProducerStream {
    fn new(binding: RpcMembershipProducerBinding, local_index: u32) -> Self {
        Self {
            binding,
            partition_id: execution::PartitionId::new(local_index),
            collector: None,
            next_sequence: 0,
            phase: StreamPhase::Contributing,
            saw_build_rows: false,
            producer: None,
        }
    }

    fn requires_build_presence(&self) -> bool {
        matches!(self.binding.input, RpcMembershipInput::BuildPresence)
    }

    fn bind(&mut self, local_partition_count: u32) -> ExecutionResult<()> {
        if self.producer.is_some() || self.phase != StreamPhase::Contributing {
            return Ok(());
        }
        let request = execution::RuntimeFilterProducerOpenRequest::new(
            self.binding.contract.clone(),
            local_partition_count,
        );
        match self.binding.session.open_producer(request) {
            Ok(execution::RuntimeFilterBindOutcome::Bound(producer)) => {
                if matches!(self.binding.input, RpcMembershipInput::Key(_)) {
                    let RuntimeFilterExecutionContract::Membership(schema) =
                        self.binding.contract.contract()
                    else {
                        return Err(producer_contract(
                            "join build key requires membership".into(),
                        ));
                    };
                    let limits = producer.membership_limits().ok_or_else(|| {
                        producer_contract(
                            "join build key has no membership collection policy".into(),
                        )
                    })?;
                    self.collector = Some(
                        execution::membership::MembershipCollector::new(schema.clone(), limits)
                            .map_err(ExecutionFailure::from_domain)?,
                    );
                }
                self.producer = Some(producer);
                self.hand_off_unconstrained()
            }
            Ok(execution::RuntimeFilterBindOutcome::Unavailable(reason))
                if self.requires_build_presence() =>
            {
                let kind = match reason {
                    execution::UnavailableReason::ResourceLimit => {
                        execution::RuntimeFilterContractViolationKind::ResourceLimit
                    }
                    _ => execution::RuntimeFilterContractViolationKind::ContractMismatch,
                };
                Err(execution::RuntimeFilterContractViolation::new(
                    kind,
                    format!("required join build presence producer is unavailable: {reason:?}"),
                )
                .into())
            }
            Ok(execution::RuntimeFilterBindOutcome::Unavailable(_)) => {
                self.mark_service_unavailable();
                Ok(())
            }
            Err(error)
                if !self.requires_build_presence()
                    && error.kind()
                        == execution::RuntimeFilterContractViolationKind::SessionClosed =>
            {
                if matches!(self.binding.input, RpcMembershipInput::Key(_)) {
                    // A sibling Driver may have closed the channel with an
                    // unconstrained contribution before this one opened. That
                    // ends no Driver's input checks.
                    self.phase = StreamPhase::ValidatingInput;
                } else {
                    self.mark_service_unavailable();
                }
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// An unconstrained contribution absorbs every other one in its union, so
    /// neither later input nor a sibling partition can change the result.
    /// Exact keys, bounds and an empty prefix still wait for the normal EOF.
    fn hand_off_unconstrained(&mut self) -> ExecutionResult<()> {
        let Some(collector) = self.collector.take_if(|collector| collector.is_all()) else {
            return Ok(());
        };
        let producer = self.producer.as_ref().ok_or_else(|| {
            producer_contract(format!(
                "runtime filter binding_id={} producer was not bound before hand-off",
                self.binding.binding_id()
            ))
        })?;
        match producer.finish_membership(self.partition_id, collector) {
            Ok(_) => {
                self.phase = StreamPhase::ValidatingInput;
                Ok(())
            }
            Err(error)
                if error.kind() == execution::RuntimeFilterContractViolationKind::SessionClosed =>
            {
                self.mark_service_unavailable();
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    fn submit(
        &mut self,
        key_arrays: &[ArrayRef],
        rows: usize,
    ) -> ExecutionResult<RpcMembershipSubmitOutcome> {
        if self.phase == StreamPhase::Ended
            || self.binding.coordinator.failed.load(Ordering::Acquire)
        {
            return Ok(RpcMembershipSubmitOutcome::Applied);
        }
        let (RpcMembershipInput::Key(ordinal) | RpcMembershipInput::ContentDemand(ordinal)) =
            self.binding.input
        else {
            self.saw_build_rows |= rows != 0;
            return Ok(RpcMembershipSubmitOutcome::Applied);
        };
        let array = key_arrays.get(ordinal).ok_or_else(|| producer_contract(format!(
            "runtime filter binding_id={} build key ordinal {ordinal} is missing from evaluated arrays",
            self.binding.binding_id()
        )))?;
        if self.phase == StreamPhase::ValidatingInput {
            let RuntimeFilterExecutionContract::Membership(schema) =
                self.binding.contract.contract()
            else {
                return Err(producer_contract(
                    "join build key requires membership".into(),
                ));
            };
            execution::membership::validate_membership_input(schema, array)
                .map_err(ExecutionFailure::from_domain)?;
            return Ok(RpcMembershipSubmitOutcome::Applied);
        }
        if let Some(collector) = &mut self.collector {
            collector
                .append(array)
                .map_err(ExecutionFailure::from_domain)?;
            self.hand_off_unconstrained()?;
            return Ok(RpcMembershipSubmitOutcome::Applied);
        }
        let producer = self.producer.as_ref().ok_or_else(|| {
            producer_contract(format!(
                "runtime filter binding_id={} producer was not bound before build input",
                self.binding.binding_id()
            ))
        })?;
        let contributions = match execution::contribution::encode_membership_contributions(
            &self.binding.contract,
            array,
            producer.max_contribution_bytes(),
        )
        .map_err(ExecutionFailure::from_domain)?
        {
            execution::contribution::MembershipContributionEncodingOutcome::Contributions(
                values,
            ) => values,
            execution::contribution::MembershipContributionEncodingOutcome::Unavailable(_) => {
                return Ok(RpcMembershipSubmitOutcome::Unavailable);
            }
        };
        for contribution in contributions {
            match producer.submit(
                self.partition_id,
                execution::ProducerSequence::new(self.next_sequence),
                contribution,
            ) {
                Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop) => {
                    self.binding
                        .coordinator
                        .failed
                        .store(true, Ordering::Release);
                    self.phase = StreamPhase::Ended;
                    return Ok(RpcMembershipSubmitOutcome::Applied);
                }
                Ok(_) => {}
                Err(error)
                    if error.kind()
                        == execution::RuntimeFilterContractViolationKind::SessionClosed =>
                {
                    self.mark_service_unavailable();
                    return Ok(RpcMembershipSubmitOutcome::Applied);
                }
                Err(error) => {
                    return Err(error.into());
                }
            }
            self.next_sequence = self.next_sequence.checked_add(1).ok_or_else(|| {
                execution::producer_sequence_extent(self.binding.binding_id(), self.next_sequence)
            })?;
        }
        Ok(RpcMembershipSubmitOutcome::Applied)
    }

    fn publish_build_presence(
        &self,
        producer: &dyn execution::RuntimeFilterProducer,
    ) -> ExecutionResult<()> {
        use execution::contribution::{
            ContributionCodecExpectation, RuntimeFilterContribution, encode_contribution,
        };
        use novarocks_execution_types::{
            filter_domain::ContributionCodecError, filter_domain::MembershipValues,
            filter_domain::ValueDomainDelta,
        };
        let RuntimeFilterExecutionContract::Membership(schema) = self.binding.contract.contract()
        else {
            return Err(producer_contract(
                "join build presence lacks a membership schema".into(),
            ));
        };
        let decoded = RuntimeFilterContribution::membership(ValueDomainDelta::new(
            MembershipValues::boolean([true]),
            false,
        ));
        let (digest, payload) = encode_contribution(
            &decoded,
            ContributionCodecExpectation::membership(schema.data_type(), schema.digest()),
            producer.max_contribution_bytes(),
        )
        .map_err(|error| {
            let kind = match error {
                ContributionCodecError::EncodedSizeExceeded
                | ContributionCodecError::ResourceLimit => {
                    execution::RuntimeFilterContractViolationKind::ResourceLimit
                }
                _ => execution::RuntimeFilterContractViolationKind::ContractMismatch,
            };
            execution::RuntimeFilterContractViolation::new(kind, error.to_string())
        })?
        .into_parts();
        let outcome = producer.submit(
            self.partition_id,
            execution::ProducerSequence::new(0),
            execution::RuntimeFilterContribution::new(
                execution::RuntimeFilterContributionKind::Membership,
                digest,
                payload,
            ),
        )?;
        match outcome {
            execution::RuntimeFilterSubmitOutcome::Applied
            | execution::RuntimeFilterSubmitOutcome::Published
            | execution::RuntimeFilterSubmitOutcome::SequenceAdvancedEqual
            | execution::RuntimeFilterSubmitOutcome::StreamAcceptedNoGlobalChange => Ok(()),
            _ => Err(producer_contract(format!(
                "required join build presence contribution was refused: {outcome:?}"
            ))),
        }
    }

    fn finish(&mut self) -> ExecutionResult<()> {
        let required = self.requires_build_presence();
        if self.phase == StreamPhase::Ended
            || self.binding.coordinator.failed.load(Ordering::Acquire)
        {
            self.phase = StreamPhase::Ended;
            if required {
                return Err(producer_contract(
                    "required join build presence ended before normal EOF".into(),
                ));
            }
            return Ok(());
        }
        if self.phase == StreamPhase::ValidatingInput {
            self.phase = StreamPhase::Ended;
            return Ok(());
        }
        let producer = self.producer.as_ref().ok_or_else(|| {
            producer_contract(format!(
                "runtime filter binding_id={} producer was not bound before finish",
                self.binding.binding_id()
            ))
        })?;
        if required && self.saw_build_rows {
            self.publish_build_presence(producer.as_ref())?;
            self.next_sequence = 1;
        }
        let result = match self.collector.take() {
            Some(collector) => producer.finish_membership(self.partition_id, collector),
            None => producer.close_partition(
                self.partition_id,
                execution::ProducerSequence::new(self.next_sequence),
            ),
        };
        match result {
            Ok(outcome)
                if required
                    && !matches!(
                        outcome,
                        execution::RuntimeFilterSubmitOutcome::AwaitingProducers
                            | execution::RuntimeFilterSubmitOutcome::PendingFinalSnapshot
                            | execution::RuntimeFilterSubmitOutcome::Completed
                    ) =>
            {
                return Err(producer_contract(format!(
                    "required join build presence completion was refused: {outcome:?}"
                )));
            }
            Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop)
                if matches!(self.binding.input, RpcMembershipInput::Key(_)) => {}
            Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop) => {
                self.binding
                    .coordinator
                    .failed
                    .store(true, Ordering::Release);
            }
            Ok(_) => {}
            Err(error)
                if !required
                    && error.kind()
                        == execution::RuntimeFilterContractViolationKind::SessionClosed =>
            {
                self.mark_service_unavailable();
                return Ok(());
            }
            Err(error) => {
                return Err(error.into());
            }
        }
        self.phase = StreamPhase::Ended;
        Ok(())
    }

    fn mark_service_unavailable(&mut self) {
        self.binding
            .coordinator
            .failed
            .store(true, Ordering::Release);
        self.phase = StreamPhase::Ended;
    }

    fn fail(&mut self, reason: execution::RuntimeFilterProducerFailure) -> ExecutionResult<()> {
        let previous = std::mem::replace(&mut self.phase, StreamPhase::Ended);
        if previous != StreamPhase::Contributing {
            return Ok(());
        }
        if self
            .binding
            .coordinator
            .failed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let Some(producer) = self.producer.as_ref() else {
            return Ok(());
        };
        if let Err(error) = producer.fail(reason)
            && error.kind() != execution::RuntimeFilterContractViolationKind::SessionClosed
        {
            return Err(error.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
