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

//! Passive dynamic-filter request, reply and error projection.

use super::*;

/// The caller supplies the original operation identity; projection mints none.
pub fn encode_dynamic_filter_request(
    operation: TaskOperationId,
    identity: TaskIdentity,
    acknowledged: Option<DomainVersion>,
) -> novarocks_proto::novarocks::FetchTaskDynamicFiltersRequest {
    encode_fetch_dynamic_filters(FetchTaskDynamicFilters::new(
        operation,
        identity,
        acknowledged,
    ))
}

pub fn decode_dynamic_filter_response(
    address: &str,
    identity: TaskIdentity,
    response: novarocks_proto::novarocks::FetchTaskDynamicFiltersResponse,
) -> Result<DynamicFilterRead, DynamicFilterReadError> {
    let answered = response
        .identity
        .as_ref()
        .map(|answered| {
            novarocks_rpc_codec::identity::decode_task_identity(
                answered,
                FieldPath::root("fetch_task_dynamic_filters").field("identity"),
            )
        })
        .transpose()
        .map_err(|error| DynamicFilterReadError::Refused(format!("{address}: {error}")))?
        .ok_or_else(|| {
            DynamicFilterReadError::Refused(format!(
                "{address}: dynamic filter read answered without a task identity"
            ))
        })?;
    // A read that agrees with itself proves nothing. This is the identity
    // this coordinator asked about, so an answer naming another task is
    // refused rather than admitted as that task's feedback.
    if answered != identity {
        return Err(DynamicFilterReadError::Refused(format!(
            "{address}: dynamic filter read for {identity} answered for {answered}"
        )));
    }
    let version = DomainVersion::new(response.version).ok();
    if version.is_none() && !response.domains.is_empty() {
        return Err(DynamicFilterReadError::Refused(format!(
            "{address}: dynamic filter read carries domains under version zero"
        )));
    }
    novarocks_rpc_codec::domain::check_dynamic_filter_list(&response.domains)
        .map_err(|err| DynamicFilterReadError::Refused(format!("{address}: {err}")))?;
    let mut feedback = Vec::with_capacity(response.domains.len());
    for domain in &response.domains {
        if domain.version == 0 || domain.version > response.version {
            return Err(DynamicFilterReadError::Refused(format!(
                "{address}: dynamic filter entry version {} outside 1..={}",
                domain.version, response.version
            )));
        }
        let envelope = domain.envelope.as_ref().ok_or_else(|| {
            DynamicFilterReadError::Refused(format!(
                "{address}: dynamic filter domain carries no envelope"
            ))
        })?;
        feedback.push(
            TaskRuntimeFilterFeedback::parse(envelope)
                .map_err(|error| DynamicFilterReadError::Refused(format!("{address}: {error}")))?,
        );
    }
    Ok(DynamicFilterRead { version, feedback })
}

/// Classifies one dynamic filter read failure by type.
///
/// Only a transient loss can be read again. A fatal read error does not
/// assert whether the Worker processed the original request.
pub(super) fn classify_dynamic_filter_status(
    address: &str,
    status: &tonic::Status,
) -> DynamicFilterReadError {
    let marker = novarocks_rpc_transport::ingress::IngressRejection::from_status(status);
    let detail = format!(
        "{address}: fetch_task_dynamic_filters rpc failed: {} ({:?}, ingress={marker:?})",
        status.message(),
        status.code()
    );
    match status.code() {
        tonic::Code::Unavailable
        | tonic::Code::DeadlineExceeded
        | tonic::Code::Cancelled
        | tonic::Code::Unknown => DynamicFilterReadError::Unavailable(detail),
        _ => DynamicFilterReadError::Refused(detail),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_rpc_transport::ingress::IngressRejection;
    #[test]
    fn only_transient_filter_read_loss_can_retry() {
        for status in [
            IngressRejection::BodyLimit.status("same detail"),
            tonic::Status::resource_exhausted("same detail"),
            tonic::Status::out_of_range("same detail"),
            tonic::Status::invalid_argument("same detail"),
        ] {
            assert!(
                matches!(classify_dynamic_filter_status("peer",&status), DynamicFilterReadError::Refused(detail) if detail.contains("same detail"))
            );
        }
        assert!(matches!(
            classify_dynamic_filter_status("peer", &tonic::Status::unavailable("same detail")),
            DynamicFilterReadError::Unavailable(_)
        ));
    }
}
