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

//! Pure publication freshness. Observation does not grant scheduling legality.

use crate::persistence::codec::{
    BindingDocument, BindingOccurrence, PublicationInput, SourceEndpointVisibility,
    keyed::DataVersionFormat,
};
use crate::persistence::exact_revision::{
    persist_exact_connector_revision, restore_exact_query_revision,
};
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorError, ConnectorExactSemanticRevision,
};
use std::time::Duration;

pub const MV_GRACE_PERIOD_PROPERTY: &str = "trino.materialized-view.grace-period";
pub const MV_WHEN_STALE_PROPERTY: &str = "trino.materialized-view.when-stale-behavior";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvWhenStale {
    Inline,
    Fail,
}

impl MvWhenStale {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Inline => "INLINE",
            Self::Fail => "FAIL",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MvRefreshPolicy {
    pub grace: Option<Duration>,
    pub when_stale: MvWhenStale,
}

impl MvRefreshPolicy {
    /// Omitted grace is unlimited for named reads only.
    pub fn from_view_properties(
        grace: Option<&str>,
        when_stale: Option<&str>,
    ) -> Result<Self, crate::persistence::documents::MvDocumentError> {
        use crate::persistence::documents::MvDocumentError;
        let grace = match grace {
            Some(value) => Some(parse_mv_grace_period(value).ok_or_else(|| {
                MvDocumentError::Contract(format!("invalid {MV_GRACE_PERIOD_PROPERTY}: {value:?}"))
            })?),
            None => None,
        };
        let when_stale = match when_stale {
            None | Some("INLINE") => MvWhenStale::Inline,
            Some("FAIL") => MvWhenStale::Fail,
            Some(value) => {
                return Err(MvDocumentError::Contract(format!(
                    "invalid {MV_WHEN_STALE_PROPERTY}: {value:?}"
                )));
            }
        };
        Ok(Self { grace, when_stale })
    }

    pub fn permits_stale(self, refreshed_at_ms: u64, query_started_at: Duration) -> bool {
        self.grace.is_none_or(|grace| {
            !grace.is_zero()
                && query_started_at.saturating_sub(Duration::from_millis(refreshed_at_ms)) <= grace
        })
    }
}

/// Parse an ISO-8601 day-time duration at its supplied precision.
pub fn parse_mv_grace_period(value: &str) -> Option<Duration> {
    let mut rest = value.strip_prefix('+').unwrap_or(value).strip_prefix('P')?;
    let mut seconds = 0_u64;
    let mut nanos = 0_u32;
    let mut has_unit = false;
    if let Some((days, after)) = rest.split_once('D') {
        seconds = duration_integer(days)?.checked_mul(86_400)?;
        rest = after;
        has_unit = true;
    }
    if let Some(time) = rest.strip_prefix('T') {
        if time.is_empty() {
            return None;
        }
        rest = time;
        for (unit, unit_seconds) in [('H', 3_600), ('M', 60)] {
            if let Some((amount, after)) = rest.split_once(unit) {
                seconds =
                    seconds.checked_add(duration_integer(amount)?.checked_mul(unit_seconds)?)?;
                rest = after;
                has_unit = true;
            }
        }
        if let Some(amount) = rest.strip_suffix('S') {
            let (whole, fraction) = amount
                .split_once(['.', ','])
                .map_or((amount, None), |(whole, part)| (whole, Some(part)));
            seconds = seconds.checked_add(duration_integer(whole)?)?;
            if let Some(fraction) = fraction {
                let digits = u32::try_from(fraction.len()).ok()?;
                nanos = u32::try_from(duration_integer(fraction)?)
                    .ok()?
                    .checked_mul(10_u32.checked_pow(9_u32.checked_sub(digits)?)?)?;
            }
            rest = "";
            has_unit = true;
        }
    }
    (has_unit && rest.is_empty()).then(|| Duration::new(seconds, nanos))
}

fn duration_integer(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvStaleReason {
    SourcesOlder,
    DefinitionVersion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvIneligibleReason {
    Unpublished,
    BindingChanged,
    DefinitionRejected,
    OutputChanged,
    HistoryBroken,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvReadFreshness {
    Exact,
    Unknown {
        refreshed_at_ms: u64,
    },
    Stale {
        reason: MvStaleReason,
        refreshed_at_ms: u64,
    },
    Ineligible(MvIneligibleReason),
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvNamedRead {
    Storage,
    Inline,
    Fail,
}

/// Evidence is accumulated independently of grace and read authorization.
/// A missing clock does not erase a known change. Fallback times are only
/// assigned when projecting the current publication, never passed to a parent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DependencyChanges {
    pub changed: bool,
    pub unknown: bool,
    earliest_ms: Option<i64>,
    incomplete: bool,
    never_fresh: bool,
}

impl DependencyChanges {
    pub fn record(&mut self, time: Option<i64>) {
        self.changed = true;
        if let Some(ms) = time {
            self.earliest_ms = Some(self.earliest_ms.map_or(ms, |prior| prior.min(ms)));
        } else {
            self.incomplete = true;
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.unknown |= other.unknown;
        self.never_fresh |= other.never_fresh;
        self.incomplete |= other.incomplete;
        if other.changed {
            self.record(other.earliest_ms);
        }
    }

    pub fn at_publication(mut self, start_ms: u64) -> Self {
        self.never_fresh |= self
            .earliest_ms
            .is_some_and(|time| i128::from(time) < i128::from(start_ms));
        self
    }

    pub fn last_fresh_ms(self, start_ms: u64) -> Option<u64> {
        if self.never_fresh || !(self.changed || self.unknown) {
            None
        } else if self.unknown || self.incomplete {
            Some(start_ms)
        } else {
            self.earliest_ms.and_then(|ms| u64::try_from(ms).ok())
        }
    }

    pub fn exact(self) -> bool {
        !self.changed && !self.unknown
    }

    pub fn policy(self) -> crate::refresh_strategy::PolicyComparison {
        crate::refresh_strategy::PolicyComparison {
            changed: self.changed,
            unknown: self.unknown,
        }
    }
}

// Design: ADR-0428 (docs/adr/ADR-0428-choose-materialized-view-refreshes-from-current-inputs.md)
pub fn route_named_read(
    freshness: MvReadFreshness,
    policy: MvRefreshPolicy,
    query_started_at: Duration,
) -> MvNamedRead {
    match freshness {
        MvReadFreshness::Exact => MvNamedRead::Storage,
        MvReadFreshness::Stale {
            refreshed_at_ms, ..
        }
        | MvReadFreshness::Unknown { refreshed_at_ms }
            if policy.permits_stale(refreshed_at_ms, query_started_at) =>
        {
            MvNamedRead::Storage
        }
        _ => match policy.when_stale {
            MvWhenStale::Inline => MvNamedRead::Inline,
            MvWhenStale::Fail => MvNamedRead::Fail,
        },
    }
}

pub fn rewrite_eligible(
    freshness: MvReadFreshness,
    policy: MvRefreshPolicy,
    query_started_at: Duration,
) -> bool {
    match freshness {
        MvReadFreshness::Exact => true,
        MvReadFreshness::Stale {
            reason: MvStaleReason::SourcesOlder,
            refreshed_at_ms,
        } => policy.grace.is_some() && policy.permits_stale(refreshed_at_ms, query_started_at),
        _ => false,
    }
}

/// Per-occurrence row visibility, kept out of the expression digests. A
/// provider may prove that new mapping entries cannot affect published rows.
/// Normalization for comparison must never mutate the B that will be written.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MvSourceMappings {
    Unproven,
    Observed(Vec<(u32, Option<bytes::Bytes>)>),
}

impl MvSourceMappings {
    pub fn from_binding(binding: &BindingDocument) -> Self {
        Self::Observed(
            binding
                .occurrences
                .iter()
                .map(|source| (source.occurrence_id, source.complete_name_mapping.clone()))
                .collect(),
        )
    }

    pub fn difference(
        &self,
        published: crate::persistence::codec::BindingDigests,
        replacement: &Self,
        current: crate::persistence::codec::BindingDigests,
    ) -> Option<MvIneligibleReason> {
        if published.outputs != current.outputs {
            Some(MvIneligibleReason::OutputChanged)
        } else if published != current || self != replacement || matches!(self, Self::Unproven) {
            Some(MvIneligibleReason::BindingChanged)
        } else {
            None
        }
    }
}

// Design: ADR-0410 (docs/adr/ADR-0410-evaluate-materialized-view-freshness-and-aggregate-recovery-against-source-bindings.md)
/// Check declarations before requesting any mapping or lineage evidence.
pub fn mv_declaration_difference(
    published: &BindingDocument,
    current: &BindingDocument,
) -> Option<MvIneligibleReason> {
    let old = published.digests();
    let new = current.digests();
    if old.outputs != new.outputs {
        return Some(MvIneligibleReason::OutputChanged);
    }
    let same_view = matches!((&published.view, &current.view), (Some(a), Some(b)) if a.view_uuid == b.view_uuid);
    let same_sources = published.occurrences.len() == current.occurrences.len()
        && published
            .occurrences
            .iter()
            .zip(&current.occurrences)
            .all(|(a, b)| {
                a.occurrence_id == b.occurrence_id
                    && a.object_id == b.object_id
                    && a.selection == b.selection
                    && a.data_version == b.data_version
                    && a.endpoint_visibility.is_some()
                    && b.endpoint_visibility.is_some()
            });
    (!same_view || !same_sources || old != new).then_some(MvIneligibleReason::BindingChanged)
}

/// Check that the source revision belongs to this binding. Its snapshot is
/// carried by the publication or the live connector observation.
pub fn binding_covers_source_revision(
    occurrence: &BindingOccurrence,
    revision: &ConnectorExactSemanticRevision,
) -> Result<bool, ConnectorError> {
    let (object, _) = persist_exact_connector_revision(revision)?;
    Ok(object == occurrence.object_id
        && occurrence.endpoint_visibility == Some(SourceEndpointVisibility::Unproven)
        && DataVersionFormat::from_issued_fact(revision.data_version())
            .is_ok_and(|format| format == occurrence.data_version)
        && matches!(
            revision.canonical_read_point(),
            Some(ConnectorCanonicalReadPoint::Snapshot(_))
        ))
}

/// Compare the exact consumed read declarations, resolved SQL field uses,
/// output contract, ordinary views, and actual nested MV publications. The
/// original publication authenticates `published`, and a statement's own
/// catalog observations authenticate `current`.
pub fn mv_read_binding_matches(published: &BindingDocument, current: &BindingDocument) -> bool {
    mv_declaration_difference(published, current).is_none()
        && MvSourceMappings::from_binding(published) == MvSourceMappings::from_binding(current)
}

/// Check one exact P input and the current observation against their B declarations.
/// The caller may use the returned From revision for a Connector change window.
pub fn mv_read_source_from_revision(
    published: &BindingOccurrence,
    input: &PublicationInput,
    current: &BindingOccurrence,
    to: &ConnectorExactSemanticRevision,
) -> Result<Option<ConnectorExactSemanticRevision>, ConnectorError> {
    if published.occurrence_id != input.relation_occurrence_id
        || current.occurrence_id != published.occurrence_id
        || !binding_covers_source_revision(current, to)?
    {
        return Ok(None);
    }
    let from = restore_exact_query_revision(&input.object_id, &input.native_data_version)?;
    if from.object_identity() != to.object_identity()
        || !binding_covers_source_revision(published, &from)?
    {
        return Ok(None);
    }
    Ok(Some(from))
}

#[cfg(test)]
mod tests;
