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

//! The original SQL statistics read, outside its borrowed I/O and CPU waiters.
use super::*;
use crate::read_snapshot::scoped_capture::{CaptureScope, ReadFailure};
use novarocks_connector_api::connector::{
    ConnectorOriginalResultScope, ConnectorTableMetadata, ConnectorTableRequest,
    OriginalResultCheckClass, StatisticsSummaryReadOriginal, StatisticsSummaryReadResult,
};

#[path = "scoped_read/summary.rs"]
mod summary;

pub(super) struct ReadBody {
    connector: Option<IcebergMetadata>,
    request: Option<ConnectorTableRequest>,
    facts: Option<crate::metadata::IcebergPreparedTableFacts>,
    metadata: Option<ConnectorTableMetadata>,
    files: Option<Vec<crate::read_model::IcebergReadFile>>,
    summary_result: Option<Result<StatisticsSummaryReadResult, ConnectorError>>,
    pub(super) phase: u8,
    snapshot: Option<Arc<IcebergMetadataCpuOriginal>>,
    payload: Option<IcebergTablePayload>,
    snapshot_id: Option<i64>,
    retiring: bool,
    closed: bool,
    // Last: every first-party/SDK input is disposed before this paid owner.
    original: ConnectorOriginalResultScope,
}
const READ_QUOTA_DETAIL: &str = "statistics read original payload check failed";
#[derive(Debug)]
struct ReadQuotaFailure {
    original: novarocks_connector_api::connector::OriginalResultCheckError,
}
impl std::fmt::Display for ReadQuotaFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(READ_QUOTA_DETAIL)
    }
}
impl std::error::Error for ReadQuotaFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.original)
    }
}
impl novarocks_failure_types::FailureProjection for ReadQuotaFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        self.original.failure_fact()
    }
}
pub(super) fn checked_read(error: ReadFailure) -> ConnectorError {
    use novarocks_connector_api::connector::ConnectorScopedBeginCause;
    match error.into_cause() {
        ConnectorScopedBeginCause::Connector(error) => error,
        ConnectorScopedBeginCause::OriginalResult(error) => {
            let kind = match error.class() {
                OriginalResultCheckClass::Control => ConnectorErrorKind::Interrupted,
                OriginalResultCheckClass::Admission | OriginalResultCheckClass::Coverage => {
                    ConnectorErrorKind::ResourceExhausted
                }
                OriginalResultCheckClass::Identity => ConnectorErrorKind::InvalidRequest,
            };
            ConnectorError::from_domain_static(
                kind,
                ReadQuotaFailure { original: error },
                READ_QUOTA_DETAIL,
            )
        }
    }
}
impl ReadBody {
    fn result_ready(&self) -> bool {
        self.summary_result.is_some()
    }
    fn fail(&mut self, error: ConnectorError) {
        self.summary_result = Some(Err(error));
    }
    pub(super) fn run(&mut self) {
        // CPU work retains the same original operation and stable receiver.
        let original_scope = self.original.clone();
        let capture = match CaptureScope::new(&original_scope) {
            Ok(value) => value,
            Err(error) => {
                self.fail(checked_read(error));
                return;
            }
        };
        let result = match self.phase {
            1 => self.prepare_request(&capture),
            3 => self.project(&capture),
            _ => Err(invalid("statistics read CPU phase was sent twice")),
        };
        if let Err(error) = result {
            tracing::debug!(phase = self.phase, "statistics read CPU phase refused");
            self.fail(error);
        }
    }
    fn prepare_request(&mut self, scope: &CaptureScope<'_>) -> Result<(), ConnectorError> {
        scope.active().map_err(checked_read)?;
        let facts = self.facts.as_ref().expect("original prepared read facts");
        self.metadata = Some(
            self.connector
                .as_ref()
                .unwrap()
                .statistics_read_metadata(facts)?,
        );
        let metadata = self.metadata.as_ref().expect("original metadata receiver");
        self.payload = Some(
            self.connector
                .as_ref()
                .unwrap()
                .table_payload(&metadata.table)?,
        );
        self.snapshot_id =
            base_table_info(self.payload.as_ref().unwrap(), "statistics read")?.current_snapshot_id;
        Ok(())
    }
    fn project(&mut self, scope: &CaptureScope<'_>) -> Result<(), ConnectorError> {
        scope.active().map_err(checked_read)?;
        let facts = self
            .facts
            .as_ref()
            .expect("original summary physical table");
        let physical = IcebergMetadata::statistics_read_physical(facts);
        self.summary_result = Some((|| {
            let summary = self
                .files
                .as_ref()
                .map(|files| {
                    summary::project(
                        physical.metadata(),
                        self.metadata.as_ref().expect("original summary metadata"),
                        files,
                        scope,
                    )
                })
                .transpose()?;
            let binding = self
                .connector
                .as_ref()
                .expect("original summary connector")
                .table_object_binding_from_metadata(
                    self.metadata.take().expect("original summary metadata"),
                )?;
            Ok(StatisticsSummaryReadResult { summary, binding })
        })());
        Ok(())
    }
}

impl IcebergMetadataCpuOriginal {
    pub(crate) fn summary_read_source(
        connector: IcebergMetadata,
        request: ConnectorTableRequest,
        original: ConnectorOriginalResultScope,
    ) -> Arc<Self> {
        Self::new(
            connector.descriptor().clone(),
            connector.incarnation(),
            CpuBody::Read(Box::new(ReadBody {
                connector: Some(connector),
                request: Some(request),
                original,
                facts: None,
                metadata: None,
                files: None,
                summary_result: None,
                phase: 1,
                snapshot: None,
                payload: None,
                snapshot_id: None,
                retiring: false,
                closed: false,
            })),
        )
    }
    async fn prepare_summary(
        self: Arc<Self>,
        metadata: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<Option<arrow::datatypes::Fields>, ConnectorError> {
        let result = self.prepare_metadata(&metadata).await;
        let mut loan = BodyLoan::take(&self);
        let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
            unreachable!()
        };
        if let Err(error) = result
            && !body.result_ready()
        {
            body.fail(error);
        }
        if body.result_ready() {
            return Ok(None);
        }
        let table = body
            .metadata
            .as_ref()
            .ok_or_else(|| invalid("Missing prepared statistics table"))?;
        Ok(Some(table.schema().fields().clone()))
    }

    async fn prepare_metadata(
        self: &Arc<Self>,
        metadata: &Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<(), ConnectorError> {
        {
            let mut loan = BodyLoan::take(self);
            let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
                unreachable!()
            };
            let capture = CaptureScope::new(&body.original).map_err(checked_read)?;
            capture.active().map_err(checked_read)?;
            let preparation = body
                .connector
                .as_ref()
                .unwrap()
                .prepare_statistics_summary_table(body.request.as_ref().unwrap().clone())
                .await?;
            body.facts = Some(
                preparation.into_facts::<crate::metadata::IcebergPreparedTableFacts>(
                    &body.connector.as_ref().unwrap().descriptor().catalog_name,
                )?,
            );
        }
        let mut input =
            Some(novarocks_connector_api::connector::ConnectorMetadataCpuInput(self.clone()));
        metadata.submit_metadata_in(&mut input)?;
        std::future::poll_fn(|cx| metadata.poll_finished(cx)).await
    }

    async fn read_original(
        self: Arc<Self>,
        statistics_enabled: bool,
        cpu: Arc<dyn StatisticsCpuPort>,
        metadata: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<(), ConnectorError> {
        let result = if statistics_enabled {
            self.drive_read(&cpu, &metadata).await
        } else {
            {
                let mut loan = BodyLoan::take(&self);
                let original = loan.body.as_mut().unwrap();
                let CpuBody::Read(body) = &mut original.body else {
                    unreachable!()
                };
                body.phase = 3;
                original.started = false;
            }
            run_read(&cpu, &self).await
        };
        // Ordinary result is received into the original body before this F
        // can exit or be dropped. The CPU port independently preserves health.
        if let Err(error) = result {
            let mut loan = BodyLoan::take(&self);
            let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
                unreachable!()
            };
            if !body.result_ready() {
                body.fail(error);
            }
        }
        Ok(())
    }
    async fn drive_read(
        self: &Arc<Self>,
        cpu: &Arc<dyn StatisticsCpuPort>,
        metadata: &Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<(), ConnectorError> {
        let empty_summary = {
            let mut loan = BodyLoan::take(self);
            let original = loan.body.as_mut().unwrap();
            let CpuBody::Read(body) = &mut original.body else {
                unreachable!()
            };
            if body.metadata.is_none() {
                return Err(invalid("Statistics read requires a prepared table"));
            }
            if body.snapshot_id.is_none() {
                body.files = Some(Vec::new());
                body.phase = 3;
                original.started = false;
                true
            } else {
                false
            }
        };
        if empty_summary {
            return run_read(cpu, self).await;
        }
        {
            let mut loan = BodyLoan::take(self);
            let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
                unreachable!()
            };
            let snapshot = body.snapshot_id.ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "Iceberg table has no current snapshot for statistics",
                )
            })?;
            let table = IcebergMetadata::statistics_read_physical(body.facts.as_ref().unwrap());
            body.snapshot = Some(IcebergMetadataCpuOriginal::read_snapshot_source(
                body.connector.as_ref().unwrap().clone(),
                table.clone(),
                snapshot,
                body.request.as_ref().unwrap().context.clone(),
                body.original.clone(),
                super::scoped_snapshot::SnapshotReadKind::Statistics,
            ));
        }
        let snapshot = {
            let mut loan = BodyLoan::take(self);
            let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
                unreachable!()
            };
            body.snapshot.as_ref().unwrap().clone()
        };
        super::scoped_snapshot::drive_read_snapshot(&snapshot, metadata).await?;
        {
            let mut loan = BodyLoan::take(self);
            let original = loan.body.as_mut().unwrap();
            let CpuBody::Read(body) = &mut original.body else {
                unreachable!()
            };
            let mut received = None;
            snapshot.take_read_snapshot_in(&mut received)?;
            let received = received.expect("original snapshot receiver")?;
            body.files = Some(received.files);
            body.phase = 3;
            original.started = false;
        }
        run_read(cpu, self).await
    }
    pub(crate) fn read_future_bytes() -> usize {
        fn bytes<A, B, C, D, F>(_: fn(A, B, C, D) -> F) -> usize {
            std::mem::size_of::<F>()
        }
        super::future2_bytes(Self::prepare_summary).max(bytes(Self::read_original))
    }
}
async fn run_read(
    cpu: &Arc<dyn StatisticsCpuPort>,
    original: &Arc<IcebergMetadataCpuOriginal>,
) -> Result<(), ConnectorError> {
    let mut input = Some(StatisticsCpuInput::Read(original.clone()));
    cpu.submit_in(&mut input)?;
    futures::future::poll_fn(|cx| cpu.poll_finished(cx)).await
}
impl StatisticsSummaryReadOriginal for IcebergMetadataCpuOriginal {
    fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.incarnation
    }
    fn prepare(
        self: Arc<Self>,
        metadata: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> StatisticsSessionFuture<'static, Option<arrow::datatypes::Fields>> {
        Box::pin(Self::prepare_summary(self, metadata))
    }
    fn read(
        self: Arc<Self>,
        statistics_enabled: bool,
        cpu: Arc<dyn StatisticsCpuPort>,
        metadata: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> StatisticsSessionFuture<'static, ()> {
        Box::pin(Self::read_original(self, statistics_enabled, cpu, metadata))
    }
    fn close_original(&self) -> Result<(), ConnectorError> {
        let mut loan = BodyLoan::take(self);
        let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
            return Err(invalid("foreign read close source"));
        };
        if body.closed {
            return Ok(());
        }
        if body.retiring {
            return Err(invalid("statistics read source disposal is unproven"));
        }
        body.retiring = true;
        let inputs = (
            body.snapshot.take(),
            body.files.take(),
            body.metadata.take(),
            body.payload.take(),
            body.facts.take(),
            body.request.take(),
            body.connector.take(),
        );
        drop(inputs); // foreign Drop is outside the mutex, original paid scope stays in body
        body.closed = true;
        Ok(())
    }
    fn take_result_in(
        &self,
        target: &mut Option<Result<StatisticsSummaryReadResult, ConnectorError>>,
    ) -> Result<(), ConnectorError> {
        if target.is_some() {
            return Err(invalid("statistics summary receiver is occupied"));
        }
        let mut loan = BodyLoan::take(self);
        let CpuBody::Read(body) = &mut loan.body.as_mut().unwrap().body else {
            return Err(invalid("foreign statistics summary body"));
        };
        if body.summary_result.is_none() {
            return Err(invalid("statistics summary result is not ready"));
        }
        *target = body.summary_result.take();
        Ok(())
    }
}

pub(super) fn error_backing_bytes() -> Result<usize, ConnectorError> {
    ConnectorError::static_domain_backing_bytes::<ReadQuotaFailure>(READ_QUOTA_DETAIL)
        .map_err(|_| internal("statistics error carrier layout overflow"))
}

#[cfg(test)]
mod failure_geometry_tests {
    use super::*;
    use novarocks_connector_api::connector::OriginalResultCheckError;
    use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
    use std::{
        error::Error,
        sync::atomic::{AtomicUsize, Ordering},
    };

    #[derive(Debug)]
    struct OriginalRefusal(Arc<AtomicUsize>);
    impl std::fmt::Display for OriginalRefusal {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            panic!("original scope refusal must not be formatted")
        }
    }
    impl Error for OriginalRefusal {}
    impl novarocks_failure_types::FailureProjection for OriginalRefusal {
        fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
            novarocks_failure_types::FailureProjection::failure_fact(
                &ConnectorErrorKind::ResourceExhausted,
            )
        }
    }

    impl Drop for OriginalRefusal {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[test]
    fn original_quota_refusal_moves_once_and_retains_its_typed_source() {
        let drops = Arc::new(AtomicUsize::new(0));
        let input = OriginalResultCheckError::new(
            OriginalResultCheckClass::Control,
            OriginalRefusal(drops.clone()),
        );
        let error = checked_read(ReadFailure::Original(input.into()));
        assert_eq!(error.kind(), ConnectorErrorKind::Interrupted);
        assert_eq!(
            error.failure_fact(),
            ConnectorErrorKind::ResourceExhausted.failure_fact()
        );
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        assert_eq!(error.failure_fact().reason().code(), 7);
        assert_eq!(error.message(), READ_QUOTA_DETAIL);
        let shared = error
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        let quota = shared.downcast_ref::<ReadQuotaFailure>().unwrap();
        assert_eq!(quota.original.class(), OriginalResultCheckClass::Control);
        assert!(
            quota
                .original
                .source()
                .unwrap()
                .downcast_ref::<OriginalRefusal>()
                .is_some()
        );
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(
            error_backing_bytes().unwrap(),
            ConnectorError::static_domain_backing_bytes::<ReadQuotaFailure>(READ_QUOTA_DETAIL)
                .unwrap()
        );
        drop(error);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn connector_error_is_moved_without_another_cause_or_diagnostic_carrier() {
        let input = super::super::scoped_snapshot::raw_read_failure(crate::iceberg::Error::new(
            crate::iceberg::ErrorKind::TableNotFound,
            "private original table",
        ));
        let fact = input.failure_fact();
        let original = input
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let output = checked_read(ReadFailure::Original(input.into()));
        assert_eq!(output.failure_fact(), fact);
        assert_eq!(
            output
                .source()
                .unwrap()
                .downcast_ref::<SharedFailureCause>(),
            Some(&original)
        );
        assert_eq!(output.message(), original.detail());
    }
}

#[cfg(test)]
#[path = "scoped_read/tests.rs"]
mod tests;
