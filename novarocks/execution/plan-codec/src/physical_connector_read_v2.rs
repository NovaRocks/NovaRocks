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

//! Full neutral read-reference namespace through two sealed original sources.
//! Purpose, connector-private interpretation and Fragment closure remain at their
//! actual checked owners. The caller invoice covers ALL coexisting sources;
//! namespace floors below are only alias-safe necessary lower bounds.

use crate::{
    allocation_exit_v2::reserve_exit,
    binding_index_v2::BindingIndex,
    physical_binding_v2::BindingCodecError,
    physical_connector_binding_v2::{
        ConnectorBindingCodecError, DecodedConnectorBindings, EncodedConnectorBindings,
    },
    physical_connector_payload_v2::{
        ConnectorPayloadCodecError, DecodedConnectorPayloads, EncodedConnectorPayloads,
        arc_u8_slice_bytes, arc_u8_slice_bytes_for_mode,
    },
};
use novarocks_connector_types::{
    ConnectorError, ConnectorReadInputVersion, ConnectorReadRelationKind,
    ConnectorReadRelationPayload,
};
use novarocks_physical_plan::ConnectorReadReference;
use novarocks_proto::physical_package_v2 as wire;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{alloc::Layout, fmt, mem::size_of, sync::Arc};

/// Failure while measuring the encoded endpoints of a proposed read predicate.
#[derive(Debug)]
pub enum DomainProjectionError {
    Original(novarocks_failure_types::SharedFailureCause),
    SourceModel(&'static str),
}

impl From<CompileControlError> for DomainProjectionError {
    fn from(error: CompileControlError) -> Self {
        match error {
            CompileControlError::Source(source) => Self::Original(source),
            other => Self::Original(novarocks_failure_types::SharedFailureCause::new(other)),
        }
    }
}

/// The encoder reports cumulative prefixes. Charge the final count once,
/// using the same compile checkpoints as the surrounding negotiation.
pub fn domain_scalar_bytes(
    domain: &novarocks_connector_types::Domain,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, DomainProjectionError> {
    use novarocks_rpc_codec::connector_read::{
        DomainCodecError, domain_encode_resource_facts_admitted,
    };
    domain_encode_resource_facts_admitted(domain, &mut |_| Ok(()), work)
        .map(|facts| facts.scalar_bytes)
        .map_err(|error| match error {
            DomainCodecError::Control(error) => error.into(),
            DomainCodecError::Protocol(error) => DomainProjectionError::Original(
                novarocks_failure_types::SharedFailureCause::new(error),
            ),
            DomainCodecError::SourceModel(reason) => DomainProjectionError::SourceModel(reason),
        })
}

#[derive(Clone, Copy, Debug)]
pub struct ConnectorReadProjectionLimits {
    pub max_definitions: usize,
    pub max_allocation_requests: usize,
    pub max_allocation_request_bytes: usize,
    pub max_coexisting_source_and_request_bytes: usize,
    pub max_work: usize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorReadProjectionFacts {
    pub definition_count: usize,
    /// Cumulative version bytes retained in resource and work accounting.
    pub input_version_bytes: usize,
    pub allocation_requests_upper_bound: usize,
    pub allocation_request_bytes_upper_bound: usize,
    pub coexisting_source_and_request_bytes_upper_bound: usize,
    pub cumulative_work_upper_bound: usize,
}
#[derive(Debug)]
pub enum PlanConnectorReadCodecError {
    Control(CompileControlError),
    Binding(ConnectorBindingCodecError),
    Payload(ConnectorPayloadCodecError),
    Index(BindingCodecError),
    Contract(ConnectorError),
    InvalidShape(&'static str),
}
impl From<CompileControlError> for PlanConnectorReadCodecError {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}
impl From<ConnectorBindingCodecError> for PlanConnectorReadCodecError {
    fn from(e: ConnectorBindingCodecError) -> Self {
        match e {
            ConnectorBindingCodecError::Control(c) => Self::Control(c),
            e => Self::Binding(e),
        }
    }
}
impl From<ConnectorPayloadCodecError> for PlanConnectorReadCodecError {
    fn from(e: ConnectorPayloadCodecError) -> Self {
        match e {
            ConnectorPayloadCodecError::Control(c) => Self::Control(c),
            e => Self::Payload(e),
        }
    }
}
impl From<BindingCodecError> for PlanConnectorReadCodecError {
    fn from(e: BindingCodecError) -> Self {
        match e {
            BindingCodecError::Control(c) => Self::Control(c),
            e => Self::Index(e),
        }
    }
}
impl fmt::Display for PlanConnectorReadCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(e) => e.fmt(f),
            Self::Binding(e) => e.fmt(f),
            Self::Payload(e) => e.fmt(f),
            Self::Index(e) => e.fmt(f),
            Self::Contract(e) => e.fmt(f),
            Self::InvalidShape(s) => f.write_str(s),
        }
    }
}
impl std::error::Error for PlanConnectorReadCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(source) => Some(source),
            Self::Binding(source) => Some(source),
            Self::Payload(source) => Some(source),
            Self::Index(source) => Some(source),
            Self::Contract(source) => Some(source),
            _ => None,
        }
    }
}
type Error = PlanConnectorReadCodecError;
fn invalid(s: &'static str) -> Error {
    Error::InvalidShape(s)
}
fn add(a: usize, b: usize) -> Result<usize, Error> {
    a.checked_add(b)
        .ok_or_else(|| invalid("connector read resource sum overflow"))
}
#[cfg(test)]
fn mul(a: usize, b: usize) -> Result<usize, Error> {
    a.checked_mul(b)
        .ok_or_else(|| invalid("connector read resource product overflow"))
}
fn bytes<T>(n: usize) -> Result<usize, Error> {
    Layout::array::<T>(n)
        .map(|v| v.size())
        .map_err(|_| invalid("connector read allocation layout is unrepresentable"))
}
type Admit<'a> = dyn FnMut(&ConnectorReadProjectionFacts) -> Result<(), CompileControlError> + 'a;
fn numerical<T>(value: Option<T>, observed: bool, message: &'static str) -> Result<T, Error> {
    value.ok_or_else(|| {
        if observed {
            Error::Control(CompileControlError::ResourceExhausted)
        } else {
            invalid(message)
        }
    })
}
fn numerical_bytes<T>(n: usize, observed: bool) -> Result<usize, Error> {
    numerical(
        Layout::array::<T>(n).ok().map(|layout| layout.size()),
        observed,
        "connector read allocation layout is unrepresentable",
    )
}
fn check_control(
    original: &dyn PureCompileControl,
    work: &CompileCheckpoints<'_>,
) -> Result<(), Error> {
    if std::ptr::addr_eq(original, work.control()) {
        Ok(())
    } else {
        Err(invalid("connector read control loan differs"))
    }
}
fn cap(n: usize, max: usize, work: &mut CompileCheckpoints<'_>) -> Result<(), Error> {
    let allowed = n <= max;
    work.step()?;
    if allowed {
        Ok(())
    } else {
        Err(invalid("connector read projection envelope exceeded"))
    }
}
fn floor(source: usize, known: usize, work: &mut CompileCheckpoints<'_>) -> Result<(), Error> {
    let allowed = source >= known;
    work.step()?;
    if allowed {
        Ok(())
    } else {
        Err(invalid(
            "connector read source invoice omits original backing",
        ))
    }
}
fn finish<T>(result: Result<T, Error>, work: CompileCheckpoints<'_>) -> Result<T, Error> {
    if matches!(&result, Err(Error::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}
fn reserve<T>(n: usize, work: &mut CompileCheckpoints<'_>) -> Result<Vec<T>, Error> {
    bytes::<T>(n)?;
    work.flush()?;
    let mut out = Vec::new();
    let outcome = out.try_reserve_exact(n);
    reserve_exit::<Error>(outcome, work)?;
    Ok(out)
}
fn copy(input: &[u8], work: &mut CompileCheckpoints<'_>) -> Result<Vec<u8>, Error> {
    let mut out = reserve(input.len(), work)?;
    for chunk in input.chunks(1024) {
        out.extend_from_slice(chunk);
        work.step()?;
    }
    Ok(out)
}
fn same_control(
    left: &dyn PureCompileControl,
    right: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    let same = std::ptr::addr_eq(left, right);
    work.step()?;
    if same {
        Ok(())
    } else {
        Err(invalid(
            "connector read namespaces have different original controls",
        ))
    }
}
pub(crate) const fn encode_relation_kind(
    kind: ConnectorReadRelationKind,
) -> wire::ConnectorRelationKind {
    match kind {
        ConnectorReadRelationKind::Table => wire::ConnectorRelationKind::Table,
        ConnectorReadRelationKind::TableFunction => wire::ConnectorRelationKind::TableFunction,
        ConnectorReadRelationKind::ChangeWindow => wire::ConnectorRelationKind::ChangeWindow,
        ConnectorReadRelationKind::SystemTable => wire::ConnectorRelationKind::SystemTable,
        ConnectorReadRelationKind::MergeTable => wire::ConnectorRelationKind::MergeTable,
    }
}
pub(crate) fn decode_relation_kind(kind: i32) -> Result<ConnectorReadRelationKind, Error> {
    Ok(
        match wire::ConnectorRelationKind::try_from(kind)
            .map_err(|_| invalid("unknown connector relation kind"))?
        {
            wire::ConnectorRelationKind::Table => ConnectorReadRelationKind::Table,
            wire::ConnectorRelationKind::TableFunction => ConnectorReadRelationKind::TableFunction,
            wire::ConnectorRelationKind::ChangeWindow => ConnectorReadRelationKind::ChangeWindow,
            wire::ConnectorRelationKind::SystemTable => ConnectorReadRelationKind::SystemTable,
            wire::ConnectorRelationKind::MergeTable => ConnectorReadRelationKind::MergeTable,
            wire::ConnectorRelationKind::Unspecified => {
                return Err(invalid("unspecified connector relation kind"));
            }
        },
    )
}
fn required(value: Option<u32>, work: &mut CompileCheckpoints<'_>) -> Result<u32, Error> {
    work.step()?;
    value.ok_or_else(|| invalid("connector read reference ID is absent"))
}
#[derive(Default)]
struct Requests {
    observed: bool,
    count: usize,
    bytes: usize,
}
impl Requests {
    fn record(&mut self, n: usize) -> Result<(), Error> {
        if n != 0 {
            self.count = numerical(
                self.count.checked_add(1),
                self.observed,
                "connector read resource sum overflow",
            )?;
            self.bytes = numerical(
                self.bytes.checked_add(n),
                self.observed,
                "connector read resource sum overflow",
            )?;
        }
        Ok(())
    }
}
fn bound(
    n: usize,
    bindings: usize,
    payloads: usize,
    input: usize,
    requests: &Requests,
) -> Result<usize, Error> {
    let add = |a: usize, b: usize| {
        numerical(
            a.checked_add(b),
            requests.observed,
            "connector read resource sum overflow",
        )
    };
    let mul = |a: usize, b: usize| {
        numerical(
            a.checked_mul(b),
            requests.observed,
            "connector read resource product overflow",
        )
    };
    let height = (usize::BITS - n.leading_zeros()) as usize;
    // Index sort is <=4 operations/heap level. Encoding visits every source
    // once in preflight and again while emitting to preserve pointer identity;
    // decoding does two binary lookups per payload and binding. The linear
    // source-count bound covers both, plus each prior floor walk ONCE.
    // Arc/Bytes/constructor work is included numerically and bracketed, not
    // claimed to cooperate inside their opaque library calls.
    let namespaces = add(bindings, mul(payloads, 2)?)?;
    add(
        512,
        add(
            mul(
                n,
                add(128, add(mul(height + 1, 16)?, mul(namespaces, 4)?)?)?,
            )?,
            add(
                mul(add(bindings, payloads)?, 16)?,
                add(
                    mul(input, 4)?,
                    add(mul(requests.bytes, 4)?, requests.count)?,
                )?,
            )?,
        )?,
    )
}
fn numerical_facts(
    n: usize,
    input: usize,
    requests: &Requests,
    source: usize,
    namespace_counts: (usize, usize),
) -> Result<ConnectorReadProjectionFacts, Error> {
    let (bindings, payloads) = namespace_counts;
    let bound = bound(n, bindings, payloads, input, requests)?;
    let facts = ConnectorReadProjectionFacts {
        definition_count: n,
        input_version_bytes: input,
        allocation_requests_upper_bound: requests.count,
        allocation_request_bytes_upper_bound: requests.bytes,
        coexisting_source_and_request_bytes_upper_bound: numerical(
            source.checked_add(requests.bytes),
            requests.observed,
            "connector read resource sum overflow",
        )?,
        cumulative_work_upper_bound: bound,
    };
    Ok(facts)
}
fn prefix(
    n: usize,
    input: usize,
    requests: &Requests,
    envelope: (usize, (usize, usize), Option<ConnectorReadProjectionLimits>),
    admit: &mut Option<&mut Admit<'_>>,
) -> Result<ConnectorReadProjectionFacts, Error> {
    let result = numerical_facts(n, input, requests, envelope.0, envelope.1)?;
    if let Some(callback) = admit.as_mut() {
        let limits = envelope.2;
        if let Some(limits) = limits
            && (result.definition_count > limits.max_definitions
                || result.allocation_requests_upper_bound > limits.max_allocation_requests
                || result.allocation_request_bytes_upper_bound
                    > limits.max_allocation_request_bytes
                || result.coexisting_source_and_request_bytes_upper_bound
                    > limits.max_coexisting_source_and_request_bytes
                || result.cumulative_work_upper_bound > limits.max_work)
        {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        callback(&result)?;
    }
    Ok(result)
}
fn facts(
    n: usize,
    input: usize,
    requests: Requests,
    envelope: (usize, (usize, usize), Option<ConnectorReadProjectionLimits>),
    admit: &mut Option<&mut Admit<'_>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ConnectorReadProjectionFacts, Error> {
    let result = prefix(n, input, &requests, envelope, admit)?;
    if let Some(limits) = envelope.2 {
        cap(
            result.allocation_requests_upper_bound,
            limits.max_allocation_requests,
            work,
        )?;
        cap(
            result.allocation_request_bytes_upper_bound,
            limits.max_allocation_request_bytes,
            work,
        )?;
        cap(
            result.coexisting_source_and_request_bytes_upper_bound,
            limits.max_coexisting_source_and_request_bytes,
            work,
        )?;
        cap(result.cumulative_work_upper_bound, limits.max_work, work)?;
    }
    Ok(result)
}
fn prior_work(
    n: usize,
    bindings: usize,
    payloads: usize,
    limits: Option<ConnectorReadProjectionLimits>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    // Admit floor/source-ID/lookup scans before any potentially long walk. The
    // complete request/copy bound is gated separately before first reserve.
    let work_bound = bound(n, bindings, payloads, 0, &Requests::default())?;
    match limits {
        Some(limits) => cap(work_bound, limits.max_work, work),
        None => Ok(()),
    }
}

pub struct EncodedConnectorReads<'source, 'control> {
    inputs: &'source [(u32, &'source ConnectorReadReference)],
    bindings: &'source EncodedConnectorBindings<'source, 'control>,
    payloads: &'source EncodedConnectorPayloads<'source, 'control>,
    wire: Vec<wire::ConnectorReadReferenceDefinition>,
    indices: BindingIndex,
    facts: ConnectorReadProjectionFacts,
    original_source_bytes: usize,
}
impl<'source, 'control> EncodedConnectorReads<'source, 'control> {
    pub fn as_wire(&self) -> &[wire::ConnectorReadReferenceDefinition] {
        &self.wire
    }
    pub fn into_wire(self) -> Vec<wire::ConnectorReadReferenceDefinition> {
        self.wire
    }
    pub fn facts(&self) -> &ConnectorReadProjectionFacts {
        &self.facts
    }
    pub fn source_count(&self) -> usize {
        self.inputs.len()
    }
    pub fn bindings(&self) -> &EncodedConnectorBindings<'source, 'control> {
        self.bindings
    }
    pub fn payloads(&self) -> &EncodedConnectorPayloads<'source, 'control> {
        self.payloads
    }
    pub(crate) fn original_control(&self) -> &'control dyn PureCompileControl {
        self.bindings.original_control()
    }
    pub fn read(&self, id: u32) -> Result<Option<&'source ConnectorReadReference>, Error> {
        let mut work = CompileCheckpoints::try_new(self.original_control(), CompilePhase::Encode)?;
        let result = self.read_observed(id, &mut work);
        finish(result, work)
    }
    pub(crate) fn read_observed(
        &self,
        id: u32,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<&'source ConnectorReadReference>, Error> {
        Ok(self
            .indices
            .find(id, |at| self.inputs[at].0, work)?
            .map(|at| self.inputs[at].1))
    }
    pub fn source_id(&self, source: &ConnectorReadReference) -> Result<u32, Error> {
        let mut work = CompileCheckpoints::try_new(self.original_control(), CompilePhase::Encode)?;
        let result = self.source_id_observed(source, &mut work);
        finish(result, work)
    }
    pub(crate) fn source_id_observed(
        &self,
        source: &ConnectorReadReference,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u32, Error> {
        let mut found = None;
        for (id, read) in self.inputs {
            let same = std::ptr::eq(*read, source);
            work.step()?;
            if same {
                if found.is_some() {
                    return Err(invalid("connector read source association is ambiguous"));
                }
                found = Some(*id);
            }
        }
        found.ok_or_else(|| invalid("connector read source owner is not in this namespace"))
    }
    pub fn retained_invoice_floor(&self) -> Result<usize, Error> {
        let mut work = CompileCheckpoints::try_new(self.original_control(), CompilePhase::Encode)?;
        let result = self.retained_floor_observed(&mut work);
        finish(result, work)
    }
    pub(crate) fn retained_floor_observed(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, Error> {
        let mut n = add(self.original_source_bytes, size_of::<Self>())?;
        n = add(n, self.indices.backing_bytes()?)?;
        n = add(
            n,
            bytes::<wire::ConnectorReadReferenceDefinition>(self.wire.capacity())?,
        )?;
        work.step()?;
        for def in &self.wire {
            n = add(n, def.input_version.capacity())?;
            work.step()?;
        }
        Ok(n)
    }
    /// Borrow the same original namespace and caller scope; no entry/footer.
    pub fn read_in(
        &self,
        id: u32,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<&'source ConnectorReadReference>, Error> {
        check_control(self.original_control(), work)?;
        self.read_observed(id, work)
    }
    pub fn retained_invoice_floor_in(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, Error> {
        check_control(self.original_control(), work)?;
        self.retained_floor_observed(work)
    }
    pub fn source_id_in(
        &self,
        source: &ConnectorReadReference,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u32, Error> {
        check_control(self.original_control(), work)?;
        self.source_id_observed(source, work)
    }
}
pub struct DecodedConnectorReads<'wire, 'control> {
    wire: &'wire [wire::ConnectorReadReferenceDefinition],
    bindings: &'wire DecodedConnectorBindings<'wire, 'control>,
    payloads: &'wire DecodedConnectorPayloads<'wire, 'control>,
    reads: Vec<ConnectorReadReference>,
    indices: BindingIndex,
    facts: ConnectorReadProjectionFacts,
    original_source_bytes: usize,
}
impl<'wire, 'control> DecodedConnectorReads<'wire, 'control> {
    pub fn as_wire(&self) -> &'wire [wire::ConnectorReadReferenceDefinition] {
        self.wire
    }
    pub fn facts(&self) -> &ConnectorReadProjectionFacts {
        &self.facts
    }
    pub fn source_count(&self) -> usize {
        self.wire.len()
    }
    pub fn bindings(&self) -> &DecodedConnectorBindings<'wire, 'control> {
        self.bindings
    }
    pub fn payloads(&self) -> &DecodedConnectorPayloads<'wire, 'control> {
        self.payloads
    }
    pub(crate) fn original_control(&self) -> &'control dyn PureCompileControl {
        self.bindings.original_control()
    }
    pub fn read(&self, id: u32) -> Result<Option<&ConnectorReadReference>, Error> {
        let mut work = CompileCheckpoints::try_new(self.original_control(), CompilePhase::Decode)?;
        let result = self.read_observed(id, &mut work);
        finish(result, work)
    }
    pub(crate) fn read_observed(
        &self,
        id: u32,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<&ConnectorReadReference>, Error> {
        Ok(self
            .indices
            .find(id, |at| self.wire[at].id, work)?
            .map(|at| &self.reads[at]))
    }
    pub fn retained_invoice_floor(&self) -> Result<usize, Error> {
        let mut work = CompileCheckpoints::try_new(self.original_control(), CompilePhase::Decode)?;
        let result = self.retained_floor_observed(&mut work);
        finish(result, work)
    }
    pub(crate) fn retained_floor_observed(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, Error> {
        let mut n = add(self.original_source_bytes, size_of::<Self>())?;
        n = add(n, self.indices.backing_bytes()?)?;
        n = add(n, bytes::<ConnectorReadReference>(self.reads.capacity())?)?;
        work.step()?;
        for read in &self.reads {
            n = add(n, arc_u8_slice_bytes(read.input_version.as_bytes().len())?)?;
            work.step()?;
        }
        // Binding/payload backing aliases the prior namespaces already included
        // in the caller invoice.
        Ok(n)
    }
    /// Borrow the same original namespace and caller scope; no entry/footer.
    pub fn read_in(
        &self,
        id: u32,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<&ConnectorReadReference>, Error> {
        check_control(self.original_control(), work)?;
        self.read_observed(id, work)
    }
    pub fn retained_invoice_floor_in(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, Error> {
        check_control(self.original_control(), work)?;
        self.retained_floor_observed(work)
    }
}

pub fn encode_connector_reads<'source, 'control>(
    inputs: &'source [(u32, &'source ConnectorReadReference)],
    bindings: &'source EncodedConnectorBindings<'source, 'control>,
    payloads: &'source EncodedConnectorPayloads<'source, 'control>,
    source_retained_bytes: usize,
    limits: impl Into<Option<ConnectorReadProjectionLimits>>,
) -> Result<EncodedConnectorReads<'source, 'control>, Error> {
    let limits = limits.into();
    let control = bindings.original_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
    let result = encode_core(
        inputs,
        bindings,
        payloads,
        (source_retained_bytes, limits),
        None,
        &mut work,
    );
    finish(result, work)
}
fn encode_core<'source, 'control>(
    inputs: &'source [(u32, &'source ConnectorReadReference)],
    bindings: &'source EncodedConnectorBindings<'source, 'control>,
    payloads: &'source EncodedConnectorPayloads<'source, 'control>,
    envelope: (usize, Option<ConnectorReadProjectionLimits>),
    mut admit: Option<&mut Admit<'_>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<EncodedConnectorReads<'source, 'control>, Error> {
    let (source, limits) = envelope;
    let observed = admit.is_some();
    let add = |a: usize, b: usize| {
        numerical(
            a.checked_add(b),
            observed,
            "connector read resource sum overflow",
        )
    };
    let envelope = (
        source,
        (bindings.source_count(), payloads.source_count()),
        limits,
    );
    let mut req = Requests {
        observed,
        ..Requests::default()
    };
    if observed {
        req.record(numerical_bytes::<usize>(inputs.len(), true)?)?;
        req.record(numerical_bytes::<wire::ConnectorReadReferenceDefinition>(
            inputs.len(),
            true,
        )?)?;
        prefix(inputs.len(), 0, &req, envelope, &mut admit)?;
    }

    same_control(
        bindings.original_control(),
        payloads.original_control(),
        work,
    )?;
    if let Some(limits) = limits {
        cap(inputs.len(), limits.max_definitions, work)?;
    }
    prior_work(
        inputs.len(),
        bindings.source_count(),
        payloads.source_count(),
        limits,
        work,
    )?;
    let known = bindings
        .retained_floor_observed(work)?
        .max(payloads.retained_floor_observed(work)?);
    floor(
        if limits.is_none() {
            source.max(known)
        } else {
            source
        },
        known,
        work,
    )?;
    let roots = bytes::<(u32, &ConnectorReadReference)>(inputs.len())?;
    floor(
        if limits.is_none() {
            source.max(roots)
        } else {
            source
        },
        roots,
        work,
    )?;

    if !observed {
        req.record(bytes::<usize>(inputs.len())?)?;
        req.record(bytes::<wire::ConnectorReadReferenceDefinition>(
            inputs.len(),
        )?)?;
    }
    let mut input = 0;
    let mut individual = 0;
    for (_, read) in inputs {
        let n = read.input_version.as_bytes().len();
        input = add(input, n)?;
        individual = individual.max(add(
            size_of::<ConnectorReadReference>(),
            arc_u8_slice_bytes_for_mode(n, observed)?,
        )?);
        req.record(numerical_bytes::<u8>(n, observed)?)?;
        if observed {
            prefix(inputs.len(), input, &req, envelope, &mut admit)?;
        }
        work.step()?;
        bindings.source_id_observed(&read.binding, work)?;
        payloads.source_id_observed(read.relation.table(), work)?;
        payloads.source_id_observed(read.relation.view(), work)?;
    }
    floor(
        if limits.is_none() {
            source.max(add(roots, individual)?)
        } else {
            source
        },
        add(roots, individual)?,
        work,
    )?;
    let facts = facts(inputs.len(), input, req, envelope, &mut admit, work)?;
    let indices = BindingIndex::prepare(inputs.len(), |at| inputs[at].0, work)?;
    let mut output = reserve(inputs.len(), work)?;
    for (id, read) in inputs {
        output.push(wire::ConnectorReadReferenceDefinition {
            id: *id,
            connector_binding_id: Some(bindings.source_id_observed(&read.binding, work)?),
            input_version: copy(read.input_version.as_bytes(), work)?,
            kind: encode_relation_kind(read.relation.kind()) as i32,
            table_payload_id: Some(payloads.source_id_observed(read.relation.table(), work)?),
            view_payload_id: Some(payloads.source_id_observed(read.relation.view(), work)?),
        });
        work.step()?;
    }
    Ok(EncodedConnectorReads {
        inputs,
        bindings,
        payloads,
        wire: output,
        indices,
        facts,
        original_source_bytes: source,
    })
}
fn decode_refs<'a>(
    def: &wire::ConnectorReadReferenceDefinition,
    bindings: &'a DecodedConnectorBindings<'_, '_>,
    payloads: &'a DecodedConnectorPayloads<'_, '_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<
    (
        &'a novarocks_connector_types::ConnectorReadBinding,
        &'a novarocks_connector_types::ConnectorEncodedPayload,
        &'a novarocks_connector_types::ConnectorEncodedPayload,
    ),
    Error,
> {
    let id = required(def.connector_binding_id, work)?;
    let binding = bindings
        .binding_observed(id, work)?
        .ok_or_else(|| invalid("connector read binding ID is unknown"))?;
    let id = required(def.table_payload_id, work)?;
    let table = payloads
        .payload_in(id, work)?
        .ok_or_else(|| invalid("connector read table payload ID is unknown"))?;
    let id = required(def.view_payload_id, work)?;
    let view = payloads
        .payload_in(id, work)?
        .ok_or_else(|| invalid("connector read view payload ID is unknown"))?;
    Ok((binding, table, view))
}
pub fn decode_connector_reads<'wire, 'control>(
    definitions: &'wire [wire::ConnectorReadReferenceDefinition],
    bindings: &'wire DecodedConnectorBindings<'wire, 'control>,
    payloads: &'wire DecodedConnectorPayloads<'wire, 'control>,
    source_retained_bytes: usize,
    limits: impl Into<Option<ConnectorReadProjectionLimits>>,
) -> Result<DecodedConnectorReads<'wire, 'control>, Error> {
    let limits = limits.into();
    let mut work = CompileCheckpoints::try_new(bindings.original_control(), CompilePhase::Decode)?;
    let result = decode_core(
        definitions,
        bindings,
        payloads,
        (source_retained_bytes, limits),
        None,
        &mut work,
    );
    finish(result, work)
}
fn decode_core<'wire, 'control>(
    definitions: &'wire [wire::ConnectorReadReferenceDefinition],
    bindings: &'wire DecodedConnectorBindings<'wire, 'control>,
    payloads: &'wire DecodedConnectorPayloads<'wire, 'control>,
    envelope: (usize, Option<ConnectorReadProjectionLimits>),
    mut admit: Option<&mut Admit<'_>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<DecodedConnectorReads<'wire, 'control>, Error> {
    let (source, limits) = envelope;
    let observed = admit.is_some();
    let add = |a: usize, b: usize| {
        numerical(
            a.checked_add(b),
            observed,
            "connector read resource sum overflow",
        )
    };
    let envelope = (
        source,
        (bindings.source_count(), payloads.source_count()),
        limits,
    );
    let mut req = Requests {
        observed,
        ..Requests::default()
    };
    if observed {
        req.record(numerical_bytes::<usize>(definitions.len(), true)?)?;
        req.record(numerical_bytes::<ConnectorReadReference>(
            definitions.len(),
            true,
        )?)?;
        if !definitions.is_empty() {
            req.record(numerical_bytes::<u8>(
                ConnectorReadInputVersion::invalid_length_diagnostic().len(),
                true,
            )?)?;
        }
        prefix(definitions.len(), 0, &req, envelope, &mut admit)?;
    }

    same_control(
        bindings.original_control(),
        payloads.original_control(),
        work,
    )?;
    if let Some(limits) = limits {
        cap(definitions.len(), limits.max_definitions, work)?;
    }
    prior_work(
        definitions.len(),
        bindings.source_count(),
        payloads.source_count(),
        limits,
        work,
    )?;
    let known = bindings
        .retained_floor_observed(work)?
        .max(payloads.retained_floor_observed(work)?);
    floor(source, known, work)?;
    let mut known = bytes::<wire::ConnectorReadReferenceDefinition>(definitions.len())?;
    floor(source, known, work)?;

    if !observed {
        req.record(bytes::<usize>(definitions.len())?)?;
        req.record(bytes::<ConnectorReadReference>(definitions.len())?)?;
    }
    let mut input = 0;
    for def in definitions {
        if observed {
            input = add(input, def.input_version.len())?;
            known = add(known, def.input_version.capacity())?;
            req.record(arc_u8_slice_bytes_for_mode(
                def.input_version.len(),
                observed,
            )?)?;
            prefix(definitions.len(), input, &req, envelope, &mut admit)?;
        }
        let kind = decode_relation_kind(def.kind);
        work.step()?;
        kind?;
        decode_refs(def, bindings, payloads, work)?;
        if !observed {
            input = add(input, def.input_version.len())?;
            known = add(known, def.input_version.capacity())?;
            req.record(arc_u8_slice_bytes_for_mode(
                def.input_version.len(),
                observed,
            )?)?;
        }
        // Keep the completed reference and definition observations separate.
        work.step()?; // Table
        work.step()?; // View
        work.step()?; // Read definition
    }
    // Sole InputVersion::try_new converts to Arc THEN validates. Its one
    // possible error is ConnectorError::new with this exact owned String;
    // cleanup_context is None and no other fields allocate (read_facts.rs).
    // Reserve ONE possible terminal diagnostic, not one per successful input.
    if !observed && !definitions.is_empty() {
        req.record(bytes::<u8>(
            ConnectorReadInputVersion::invalid_length_diagnostic().len(),
        )?)?;
    }
    floor(source, known, work)?;
    let facts = facts(definitions.len(), input, req, envelope, &mut admit, work)?;
    let indices = BindingIndex::prepare(definitions.len(), |at| definitions[at].id, work)?;
    let mut output = reserve(definitions.len(), work)?;
    for def in definitions {
        let kind = decode_relation_kind(def.kind)?;
        let (binding, table, view) = decode_refs(def, bindings, payloads, work)?;
        work.flush()?;
        let version =
            ConnectorReadInputVersion::try_new(Arc::<[u8]>::from(def.input_version.as_slice()));
        work.flush()?;
        let version = version.map_err(Error::Contract)?;
        work.flush()?;
        let read = ConnectorReadReference {
            binding: binding.clone(),
            input_version: version,
            relation: ConnectorReadRelationPayload::new(kind, table.clone(), view.clone()),
        };
        work.flush()?;
        output.push(read);
        work.step()?;
    }
    Ok(DecodedConnectorReads {
        wire: definitions,
        bindings,
        payloads,
        reads: output,
        indices,
        facts,
        original_source_bytes: source,
    })
}

/// Same original reference mapper on one borrowed scope, with synchronous
/// cumulative admission. The exact read/payload/type owners remain borrowed.
pub fn encode_connector_reads_in<'source, 'control>(
    inputs: &'source [(u32, &'source ConnectorReadReference)],
    bindings: &'source EncodedConnectorBindings<'source, 'control>,
    payloads: &'source EncodedConnectorPayloads<'source, 'control>,
    source: usize,
    limits: impl Into<Option<ConnectorReadProjectionLimits>>,
    admit: &mut impl FnMut(&ConnectorReadProjectionFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'control>,
) -> Result<EncodedConnectorReads<'source, 'control>, Error> {
    let limits = limits.into();
    check_control(bindings.original_control(), work)?;
    encode_core(
        inputs,
        bindings,
        payloads,
        (source, limits),
        Some(admit),
        work,
    )
}
pub fn decode_connector_reads_in<'wire, 'control>(
    definitions: &'wire [wire::ConnectorReadReferenceDefinition],
    bindings: &'wire DecodedConnectorBindings<'wire, 'control>,
    payloads: &'wire DecodedConnectorPayloads<'wire, 'control>,
    source: usize,
    limits: impl Into<Option<ConnectorReadProjectionLimits>>,
    admit: &mut impl FnMut(&ConnectorReadProjectionFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'control>,
) -> Result<DecodedConnectorReads<'wire, 'control>, Error> {
    let limits = limits.into();
    check_control(bindings.original_control(), work)?;
    decode_core(
        definitions,
        bindings,
        payloads,
        (source, limits),
        Some(admit),
        work,
    )
}

#[cfg(test)]
mod tests;
