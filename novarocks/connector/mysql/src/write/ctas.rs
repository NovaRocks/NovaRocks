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

//! CTAS publishes by importing into a visible target or renaming a private table.
use super::*;
use ConnectorMetadataCleanupResponsibility as Cleanup;
use ConnectorMutationFailure as Problem;
use ConnectorStagedCreateAbortOutcome as Aborted;
use ConnectorStagedCreatePrepareOutcome as Prepared;
use ConnectorStagedCreatePublicationAdjudicationOutcome as Observed;
use ConnectorStagedCreatePublishOutcome as Published;
use ConnectorStagedCreateReceipt as Receipt;
use ConnectorStagedCreateReceiptPhase as Phase;
use ExternalMutationFinalization::{Complete, Failed};
use novarocks_connector_types::{ConnectorColumnDefinition, ConnectorDataType};
use stage::{Imported, create, evidence};
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
};

fn create_statements(
    stage: &Stage,
    mut columns: Vec<ConnectorColumnDefinition>,
    properties: &[(Arc<str>, DdlPropertyValue)],
    comment: Option<&str>,
) -> Result<(String, Option<String>)> {
    let ddl = |name: &str, columns: &[ConnectorColumnDefinition]| {
        crate::ddl::create_table_sql(&stage.schema, name, columns, properties, comment)
    };
    let first = ddl(stage.created_name(), &columns)?;
    if stage.rename {
        return Ok((first, None));
    }
    columns.push(ConnectorColumnDefinition {
        name: stage.id.clone().into(),
        comment: None,
        data_type: ConnectorDataType::BigInt,
        nullable: true,
        default: None,
    });
    Ok((first, Some(ddl(&stage.temp, &columns)?)))
}

fn target_exists() -> Problem {
    Problem::new(
        ConnectorMutationFailureKind::AlreadyExists,
        "MySQL CTAS target already exists",
    )
}

impl Control {
    async fn prepare_target(&self, r: ConnectorStagedCreatePrepareRequest) -> Result<Prepared> {
        let ConnectorStagedCreateMode::OrdinaryTyped { storage } = r.mode else {
            return Err(unsupported());
        };
        let lookup = self.catalog.operation(&r.context).await?;
        let schema = lookup.resolve(None, &r.table.namespace).await?;
        let target = lookup.destination(Some(&schema), &r.table.table).await?;
        let names = r
            .columns
            .iter()
            .map(|c| c.name.to_string())
            .collect::<Vec<_>>();
        let mut stage = Stage::new(schema, target, names.clone(), &names);
        stage.rename = self
            .catalog
            .config
            .non_transactional_insert(lookup.session.as_ref())?;
        let (first, staging) =
            create_statements(&stage, r.columns, storage.properties(), storage.comment())?;
        let handle =
            ConnectorStagedTableHandle::try_new(r.owner.clone(), r.operation_id, stage.encode()?)?;
        let receipt = Receipt::try_new(
            r.owner,
            r.operation_id,
            Phase::Prepared,
            ExternalMutationEffect::Applied,
            stage.created_name().to_owned().into(),
        )?;
        let receipt = if stage.rename {
            receipt
        } else {
            receipt.with_visible_target()
        };
        if let Err(e) = create(&self.catalog, &r.context, &first).await {
            return Ok(match e {
                crate::Failure::Rejected { code: 1050, .. } if !stage.rename => {
                    Prepared::Conflict {
                        failure: target_exists(),
                    }
                }
                other if stage::unknown(&other) => Prepared::CommitUnknown {
                    failure: Problem::from_connector(remote(other)),
                    evidence: evidence(
                        self,
                        r.operation_id,
                        "staged-create-prepare",
                        stage.created_name(),
                    )?,
                },
                other => Prepared::KnownUncommitted {
                    failure: Problem::from_connector(remote(other)),
                },
            });
        }
        self.active
            .lock()
            .expect("MySQL CTAS")
            .insert(r.operation_id);
        if let Some(staging) = staging
            && let Err(e) = create(&self.catalog, &r.context, &staging).await
        {
            let outcome = Stage::drop_one(
                &self.catalog,
                &r.context,
                &table(&stage.schema, &stage.target),
            )
            .await;
            self.active
                .lock()
                .expect("MySQL CTAS")
                .remove(&r.operation_id);
            let failure = Problem::new(
                ConnectorMutationFailureKind::Unavailable,
                format!(
                    "MySQL staging {} failed: {e}. Destination compensation: {outcome:?}",
                    stage.temp
                ),
            );
            return Ok(Prepared::AppliedButUnusable {
                receipt: if outcome.is_ok() && !stage::unknown(&e) {
                    receipt.with_completed_compensation()
                } else {
                    receipt
                },
                finalization: Failed(failure),
            });
        }
        Ok(Prepared::Prepared {
            handle,
            receipt,
            finalization: Complete,
        })
    }
    async fn publish_target(
        &self,
        r: ConnectorStagedCreatePublishRequest,
        sent: &AtomicBool,
    ) -> Result<Published> {
        let stage = Stage::decode(r.handle.connector_payload())?;
        let ids = r
            .write
            .receipt()
            .process_local_payload(&self.catalog.key)?
            .ok_or_else(invalid)?
            .value::<BTreeSet<i64>>(self.catalog.key.catalog_name())?;
        let receipt = Receipt::try_new(
            self.catalog.key.clone(),
            r.operation_id,
            Phase::Published,
            ExternalMutationEffect::Applied,
            stage.target.clone().into(),
        )?;
        let outcome = if stage.rename {
            self.rename_target(&stage, &r, receipt, sent).await?
        } else {
            match stage
                .publish(self, &r.context, r.operation_id, ids, Some(sent))
                .await?
            {
                Imported::Applied(n, finalization) => Published::Applied {
                    receipt: receipt.with_affected_rows(n),
                    finalization,
                },
                Imported::Refused(failure, cleanup) => {
                    Published::KnownUncommitted { failure, cleanup }
                }
                Imported::Unknown(failure, evidence) => {
                    Published::CommitUnknown { failure, evidence }
                }
            }
        };
        self.active
            .lock()
            .expect("MySQL CTAS")
            .remove(&r.handle.operation_id());
        Ok(outcome)
    }

    async fn rename_target(
        &self,
        stage: &Stage,
        r: &ConnectorStagedCreatePublishRequest,
        receipt: Receipt,
        sent: &AtomicBool,
    ) -> Result<Published> {
        let outcome = stage::send(
            &self.catalog,
            &stage.rename_sql(),
            vec![],
            &r.context,
            Some(sent),
            stage::Command::Stage,
        )
        .await;
        self.catalog.invalidate(&r.context);
        Ok(match outcome {
            // The sealed write supplies the row count. RENAME reports DDL counts.
            Ok(_) => Published::Applied {
                receipt,
                finalization: Complete,
            },
            Err(e) if stage::unknown(&e) => Published::CommitUnknown {
                failure: Problem::from_connector(remote(e)),
                evidence: evidence(self, r.operation_id, "staged-create-publish", &stage.target)?,
            },
            Err(e) => {
                // A competing creator owns the target, even when it appeared after prepare.
                let cleanup = stage.cleanup(&self.catalog, &r.context, None, false).await;
                match e {
                    crate::Failure::Rejected { code: 1050, .. } => Published::Conflict {
                        failure: target_exists(),
                        cleanup,
                    },
                    other => Published::KnownUncommitted {
                        failure: Problem::from_connector(remote(other)),
                        cleanup,
                    },
                }
            }
        })
    }
}
struct Publication {
    sent: Arc<AtomicBool>,
    recorder: ConnectorStagedCreatePublicationRecorder,
    body: Mutex<Option<BoxFuture<'static, Result<Published>>>>,
}
impl ConnectorStagedCreatePublicationSource for Publication {
    fn catalog_send_started(&self) -> bool {
        self.sent.load(Ordering::Acquire)
    }
    fn poll_progress(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut slot = self.body.lock().expect("MySQL publication");
        let Some(future) = slot.as_mut() else {
            return Poll::Ready(());
        };
        self.recorder.enter_foreign();
        match future.as_mut().poll(cx) {
            Poll::Pending => {
                self.recorder.leave_pending();
                Poll::Pending
            }
            Poll::Ready(result) => {
                *slot = None;
                let result = result.and_then(|outcome| {
                    if let Published::Applied {
                        receipt,
                        finalization,
                    } = &outcome
                    {
                        self.recorder.record_applied_receipt(receipt)?;
                        self.recorder.record_needed_committed(
                            receipt.effect(),
                            receipt,
                            finalization,
                        )?;
                    }
                    Ok(outcome)
                });
                self.recorder.record_raw(result);
                self.recorder.record_connector_exit();
                Poll::Ready(())
            }
        }
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_progress(cx)
    }
}
impl ConnectorStagedCreate for Control {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.catalog.key.incarnation
    }
    fn ctas_property_declarations(&self) -> Result<Vec<DdlPropertyDeclaration>> {
        self.ddl.table_property_declarations()
    }
    fn check_ctas_property_name(&self, key: &str) -> Result<()> {
        self.ddl.check_table_property_name(key)
    }
    fn validate_ctas_properties(
        &self,
        _: &[(Arc<str>, DdlPropertyValue)],
        _: Option<&str>,
        control: &dyn ConnectorOperationControl,
    ) -> Result<()> {
        control.check_active()
    }
    fn validate_ctas_definition(
        &self,
        t: &ConnectorTableIdentity,
        columns: &[ConnectorColumnDefinition],
        s: &ConnectorStagedCtasProperties,
        control: &dyn ConnectorOperationControl,
    ) -> Result<()> {
        control.check_active()?;
        crate::ddl::create_table_sql(&t.namespace, &t.table, columns, s.properties(), s.comment())
            .map(drop)
    }
    fn prepare_async(
        &self,
        r: ConnectorStagedCreatePrepareRequest,
    ) -> BoxFuture<'_, Result<Prepared>> {
        Box::pin(self.prepare_target(r))
    }
    fn prepare(&self, _: ConnectorStagedCreatePrepareRequest) -> Result<Prepared> {
        Err(unsupported())
    }
    fn plan_write(
        &self,
        r: ConnectorStagedWritePlanningRequest,
    ) -> Result<ConnectorStagedWritePlanningBinding> {
        let table = ConnectorTableHandle::try_new(
            self.catalog.key.catalog_name.clone(),
            r.handle.connector_payload().clone(),
        )?;
        ConnectorStagedWritePlanningBinding::try_new(
            &r.handle,
            table,
            r.handle.connector_payload().clone(),
            r.context,
        )
    }
    fn bind_write(
        &self,
        h: ConnectorStagedTableHandle,
        w: ConnectorStagedWriteProof,
    ) -> Result<()> {
        if Stage::decode(h.connector_payload())?.temp.as_bytes() != w.receipt().payload().as_ref() {
            return Err(invalid());
        }
        Ok(())
    }
    fn begin_publish_original(
        &self,
        r: ConnectorStagedCreatePublishRequest,
        recorder: ConnectorStagedCreatePublicationRecorder,
    ) -> Result<Arc<dyn ConnectorStagedCreatePublicationSource>> {
        let ctl = self.clone();
        let sent = Arc::new(AtomicBool::new(false));
        let track = sent.clone();
        let body: BoxFuture<'static, Result<Published>> =
            Box::pin(async move { ctl.publish_target(r, &track).await });
        Ok(Arc::new(Publication {
            sent,
            recorder,
            body: Mutex::new(Some(body)),
        }))
    }
    fn publish(&self, _: ConnectorStagedCreatePublishRequest) -> Result<Published> {
        Err(unsupported())
    }
    fn abort(&self, _: ConnectorStagedCreateAbortRequest) -> Result<Aborted> {
        Err(unsupported())
    }
    fn abort_async(&self, r: ConnectorStagedCreateAbortRequest) -> BoxFuture<'_, Result<Aborted>> {
        Box::pin(async move {
            let stage = Stage::decode(r.handle.connector_payload())?;
            let active = self
                .active
                .lock()
                .expect("MySQL CTAS")
                .remove(&r.handle.operation_id());
            let finalization = if active {
                stage
                    .cleanup(&self.catalog, &r.context, None, !stage.rename)
                    .await
            } else {
                Complete
            };
            Ok(Aborted::Aborted {
                receipt: Receipt::try_new(
                    self.catalog.key.clone(),
                    r.operation_id,
                    Phase::Aborted,
                    if active {
                        ExternalMutationEffect::Applied
                    } else {
                        ExternalMutationEffect::NoOp
                    },
                    stage.created_name().to_owned().into(),
                )?,
                finalization,
            })
        })
    }
    fn cleanup_responsibility(&self, h: &ConnectorStagedTableHandle) -> Result<Cleanup> {
        Ok(
            if self
                .active
                .lock()
                .expect("MySQL CTAS")
                .contains(&h.operation_id())
            {
                Cleanup::Retained
            } else {
                Cleanup::Disposed
            },
        )
    }
    fn acknowledge_cleanup_disposed(&self, h: &ConnectorStagedTableHandle) -> Result<()> {
        if self.cleanup_responsibility(h)? == Cleanup::Disposed {
            Ok(())
        } else {
            Err(invalid())
        }
    }
    fn settle_cleanup_async(
        &self,
        h: ConnectorStagedTableHandle,
        _: ConnectorRequestContext,
    ) -> BoxFuture<'_, Result<Cleanup>> {
        Box::pin(async move { self.cleanup_responsibility(&h) })
    }
    fn adjudicate_publication(
        &self,
        r: ConnectorStagedCreatePublicationAdjudicationRequest,
    ) -> Result<Observed> {
        Ok(Observed::CommitUnknown {
            failure: Problem::new(
                ConnectorMutationFailureKind::Unavailable,
                "MySQL CTAS publication outcome is unknown",
            ),
            evidence: r.evidence,
        })
    }
    fn adjudicate_publication_async(
        &self,
        r: ConnectorStagedCreatePublicationAdjudicationRequest,
    ) -> BoxFuture<'_, Result<Observed>> {
        Box::pin(async move { self.adjudicate_publication(r) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rename_creates_only_the_final_schema_under_a_private_name() {
        let mut stage = Stage::new("db".into(), "report".into(), vec!["x".into()], &[]);
        let columns = vec![ConnectorColumnDefinition {
            name: "x".into(),
            comment: None,
            data_type: ConnectorDataType::BigInt,
            nullable: false,
            default: None,
        }];
        let (public, staging) =
            create_statements(&stage, columns.clone(), &[], Some("report")).unwrap();
        assert!(staging.unwrap().contains(&stage.id));
        stage.rename = true;
        let (private, staging) = create_statements(&stage, columns, &[], Some("report")).unwrap();
        assert!(staging.is_none());
        assert_eq!(private, public.replace("`report`", &quote(&stage.temp)));
        assert!(!private.contains(&stage.id));
    }
}
