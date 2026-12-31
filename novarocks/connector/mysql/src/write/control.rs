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

use super::*;
use crate::write::stage::Imported;
use ConnectorMetadataCleanupResponsibility as Cleanup;
use ExternalMutationFinalization::Complete;
use sha2::{Digest, Sha256};
use stack::{
    ConnectorWriteBeginRequest as Begin, ConnectorWriteCommitSession as Commit,
    ConnectorWriteControl as WriteSession, ConnectorWriteFinishRequestRef as Finish,
    ConnectorWriteNeededReadyReceiving as Receiving,
    ConnectorWritePublicationCompletion as Completion, ConnectorWriteQueryIdentity as Query,
    ConnectorWriteSessionAbortRequest as Abort, ConnectorWriteSessionPlan as Plan,
    ConnectorWriteSessionReconcileRequest as Reconcile,
};
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicBool, Ordering},
};
type Outcome = ExternalMutationOutcome<ConnectorWriteReceipt>;
fn layout(input: &ConnectorWriteInputRequest, ordinary: bool) -> Result<ConnectorWriteInputShape> {
    let ConnectorWriteInputRequest::Data { fields } = input else {
        return Err(unsupported());
    };
    let fields = fields
        .iter()
        .map(|field| {
            let token = ConnectorWriteFieldToken::from_bytes(
                Sha256::digest(field.field().name().as_bytes()).into(),
            );
            // An explicit NULL is a parameter even for an AUTO_INCREMENT
            // column. MySQL applies the storage constraint at execution.
            let mut value = field.execution_type().ok_or_else(invalid)?.clone();
            let mut parameter = field.field().clone();
            if ordinary && !parameter.is_nullable() {
                parameter = parameter.with_nullable(true);
                value = value.with_nullable(true).map_err(|_| invalid())?;
            }
            let mut bound = ConnectorWriteFieldBinding::try_new_typed(token, parameter, value)?;
            if let Some(storage) = field.storage_type() {
                bound = bound.with_storage_type(storage.clone())?;
            }
            Ok(bound)
        })
        .collect::<Result<_>>()?;
    Ok(ConnectorWriteInputShape::Data { fields })
}
impl ConnectorWriteControl for Control {
    fn keyed_dml(&self) -> Option<&dyn keyed_dml::ConnectorKeyedDml> {
        Some(self)
    }
    fn writes_explicit_columns(&self) -> bool {
        true
    }
    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.catalog.key
    }
    fn prepare_write(
        &self,
        r: ConnectorWritePreparationRequest,
    ) -> Result<ConnectorWritePreparationOutcome> {
        if r.intent != ConnectorWriteIntent::Append
            || r.target_ref != ConnectorWriteTargetRef::main()
            || r.purpose != ConnectorWriteAdmissionPurpose::OrdinaryDml
        {
            return Ok(ConnectorWritePreparationOutcome::Denied(unsupported()));
        }
        let input = layout(&r.input, true)?;
        let base = ConnectorWriteBaseVersion::try_new(r.table.payload().clone())?;
        Ok(ConnectorWritePreparationOutcome::Prepared(
            ConnectorWritePreparation::try_new(
                self.catalog.key.clone(),
                r.table,
                r.target_ref,
                r.intent,
                base,
                input,
                bytes::Bytes::from_static(b"mysql-append"),
            )?,
        ))
    }
}
impl Control {
    async fn plan(&self, r: Begin) -> Result<Plan> {
        let mutation = matches!(
            r.flavor,
            stack::ConnectorWriteSessionFlavor::RowMutation { .. }
        );
        let expected = if mutation {
            ConnectorWriteIntent::RowDelta
        } else {
            ConnectorWriteIntent::Append
        };
        if r.intent != expected
            || r.target_ref != ConnectorWriteTargetRef::main()
            || r.purpose != ConnectorWriteAdmissionPurpose::OrdinaryDml
        {
            return Err(unsupported());
        }
        let input = layout(
            &r.input,
            matches!(r.flavor, stack::ConnectorWriteSessionFlavor::Ordinary),
        )?;
        let lookup = self.catalog.operation(&r.context).await?;
        let logical = input
            .fields_iter()
            .map(|f| f.field().name().clone())
            .collect::<Vec<_>>();
        let direct = self
            .catalog
            .config
            .non_transactional_insert(lookup.session.as_ref())?;
        let mut keyed = None;
        let mut identity = None;
        let (stage, columns, ctas) = match r.flavor {
            stack::ConnectorWriteSessionFlavor::RowMutation { admission } => {
                admission.validate_owner(&self.catalog.key)?;
                let signed = admission.value::<ConnectorRowMutationPreparation>(
                    self.catalog.key.catalog_name.as_str(),
                )?;
                let target: keyed::SignedTarget =
                    serde_json::from_slice(signed.payload()).map_err(|_| invalid())?;
                let names = target
                    .data
                    .iter()
                    .map(|c| c.name.clone())
                    .collect::<Vec<_>>();
                let stage = Stage::new(target.remote.0, target.remote.1, names.clone(), &names);
                let columns = target
                    .data
                    .into_iter()
                    .map(|c| Input::Existing(Box::new(c)))
                    .collect();
                identity = Some(signed.preparation_identity().clone());
                keyed = Some(target.keyed);
                (stage, columns, false)
            }
            stack::ConnectorWriteSessionFlavor::Ordinary => {
                let base = r.base.ok_or_else(invalid)?;
                let remote: (String, String) =
                    serde_json::from_slice(base.payload()).map_err(|_| invalid())?;
                let definition = lookup.definition(&remote).await?;
                let all = definition
                    .iter()
                    .map(|c| c.name.clone())
                    .collect::<Vec<_>>();
                let mut columns = Vec::new();
                let mut names = Vec::new();
                for field in input.fields_iter() {
                    let facts = definition
                        .iter()
                        .find(|f| f.output_name(false) == *field.field().name())
                        .ok_or_else(invalid)?;
                    let bound = facts
                        .bind(
                            lookup.options,
                            &self.catalog.config.forced,
                            self.catalog.config.zero_to_null,
                        )
                        .map_err(|_| invalid())?
                        .ok_or_else(unsupported)?;
                    if &bound.mapping.output
                        != field
                            .execution_type()
                            .ok_or_else(invalid)?
                            .value_type()
                            .kind()
                    {
                        return Err(invalid());
                    }
                    names.push(facts.name.clone());
                    columns.push(Input::Existing(Box::new(facts.clone())));
                }
                (Stage::new(remote.0, remote.1, names, &all), columns, false)
            }
            stack::ConnectorWriteSessionFlavor::StagedCreate(handle) => {
                let stage = Stage::decode(handle.payload())?;
                if stage.columns != logical {
                    return Err(invalid());
                }
                let columns = input
                    .fields_iter()
                    .map(|f| {
                        Input::new(f.execution_type().ok_or_else(invalid)?.value_type().kind())
                    })
                    .collect::<Result<_>>()?;
                (stage, columns, true)
            }
            _ => return Err(unsupported()),
        };
        let batch_size = match lookup
            .session
            .as_ref()
            .and_then(|s| s.property("write_batch_size"))
        {
            Some(novarocks_connector_types::ConnectorValue::Integer(v @ 1..=10_000_000)) => *v,
            None => self.catalog.config.batch_size,
            _ => return Err(invalid()),
        } as usize;
        let parallelism = match lookup
            .session
            .as_ref()
            .and_then(|s| s.property("write_parallelism"))
        {
            Some(novarocks_connector_types::ConnectorValue::Integer(n)) => *n,
            None => self.catalog.config.parallelism,
            _ => return Err(invalid()),
        };
        let cap = u32::try_from(parallelism)
            .ok()
            .and_then(std::num::NonZeroU32::new)
            .ok_or_else(invalid)?;
        let mode = if ctas {
            if stage.rename {
                Destination::Rename
            } else {
                Destination::Staged
            }
        } else if keyed.as_ref().is_some_and(|k| !k.inserts()) {
            Destination::NoInsert
        } else if direct {
            Destination::Direct
        } else {
            Destination::Staged
        };
        let early = mode == Destination::Direct || keyed.as_ref().is_some_and(Keyed::modifies);
        let transactional = !early || stage.transactional(&self.catalog, &r.context).await?;
        let route = keyed.as_ref().map(|k| k.route(&input, cap)).transpose()?;
        let options = lookup.options;
        let recipe = Recipe {
            mode,
            transactional,
            keyed,
            target: stage.target.clone(),
            schema: stage.schema.clone(),
            stage: stage.temp.clone(),
            id: stage.id.clone(),
            names: stage.columns.clone(),
            columns,
            batch_size,
            decimals: options.decimals.into(),
            scale: options.scale,
            rounding: options.rounding.into(),
            unsupported: options.unsupported.into(),
        };
        let target = stack::ConnectorWriteTargetPlan::new(
            WriteTargetOrdinal::try_new(0).map_err(|_| invalid())?,
            self.adapter.wrap_writer_handle(recipe),
            input,
        )
        .with_max_parallelism(cap);
        let target = if let Some(route) = route {
            target.with_route(route)
        } else {
            target
        };
        let target = if early {
            target.with_early_effects()
        } else {
            target
        };
        let commit = self.adapter.wrap_commit_session(Session {
            mode,
            keyed: identity,
            stage,
            ctas,
            receipts: Mutex::default(),
            staged: AtomicBool::new(false),
        });
        Plan::try_new(commit, vec![target])
    }
    async fn finish(&self, r: Finish<'_>) -> Result<Outcome> {
        let session = self.adapter.commit_session(r.commit)?;
        let ids = session
            .receipts
            .lock()
            .expect("MySQL receipts")
            .take_confirmed(&self.adapter)?;
        let committed =
            |effect, receipt, cleanup: ExternalMutationFinalization| Outcome::KnownCommitted {
                effect,
                receipt,
                finalization: cleanup.clone(),
                cleanup,
            };
        if session.ctas {
            let receipt = ConnectorWriteReceipt::try_new(session.stage.temp.clone().into())?
                .with_process_local_payload(
                    &self.catalog.key,
                    ConnectorProcessLocalPayload::new(self.catalog.key.clone(), Arc::new(ids)),
                )?;
            return Ok(committed(ExternalMutationEffect::NoOp, receipt, Complete));
        }
        if session.mode != Destination::Staged {
            let receipt = ConnectorWriteReceipt::try_new(b"completed".to_vec().into())?;
            return Ok(committed(
                ExternalMutationEffect::Applied,
                receipt,
                Complete,
            ));
        }
        if !session.staged.swap(false, Ordering::AcqRel) {
            return Err(invalid());
        }
        let id = ConnectorMutationOperationId::from_bytes(*uuid::Uuid::now_v7().as_bytes());
        Ok(
            match session
                .stage
                .publish(self, r.context, id, &ids, None)
                .await?
            {
                Imported::Applied(n, cleanup) => committed(
                    ExternalMutationEffect::Applied,
                    ConnectorWriteReceipt::try_new(n.to_be_bytes().to_vec().into())?
                        .with_affected_rows(n),
                    cleanup,
                ),
                Imported::Refused(failure, cleanup) => {
                    Outcome::KnownUncommitted { failure, cleanup }
                }
                Imported::Unknown(failure, evidence) => {
                    Outcome::CommitUnknown { failure, evidence }
                }
            },
        )
    }
}
impl WriteSession for Control {
    fn cleanup_requires_fragments(&self) -> bool {
        false
    }
    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.catalog.key
    }
    fn io_profile(&self) -> Result<ConnectorMetadataMaintenanceIoProfile> {
        ConnectorMetadataMaintenanceIoProfile::from_geometry(
            crate::read_io_geometry()?,
            vec![novarocks_resource_api::SharedDependency::LocalHost],
        )
    }
    fn cleanup_responsibility(&self, c: &Commit) -> Result<Cleanup> {
        Ok(
            if self
                .adapter
                .commit_session(c)?
                .staged
                .load(Ordering::Acquire)
            {
                Cleanup::Retained
            } else {
                Cleanup::Disposed
            },
        )
    }
    fn begin_write_async(&self, r: Begin) -> BoxFuture<'_, Result<Plan>> {
        Box::pin(self.plan(r))
    }
    fn begin_write(&self, _: Begin) -> Result<Plan> {
        Err(unsupported())
    }
    fn prepare_writers<'a>(
        &'a self,
        c: &'a Commit,
        ctx: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let session = self.adapter.commit_session(c)?;
            if !session.ctas && session.mode == Destination::Staged {
                session.stage.copy(&self.catalog, ctx).await?;
                session.staged.store(true, Ordering::Release)
            }
            Ok(())
        })
    }
    fn begin_write_query(
        &self,
        c: &Commit,
        q: &Query,
        _: &[WriteTargetOrdinal],
        _: Option<Arc<dyn stack::ConnectorWriteProductionProof>>,
        fact: Option<&read_stack::runtime::ConnectorRewrittenTargetFact>,
    ) -> Result<()> {
        if let Some(identity) = &self.adapter.commit_session(c)?.keyed {
            let fact = fact.ok_or_else(invalid)?;
            fact.validate_owner(&self.catalog.key)?;
            if fact
                .value::<ConnectorRowMutationPreparationIdentity>(
                    self.catalog.key.catalog_name.as_str(),
                )?
                .as_ref()
                != identity
            {
                return Err(invalid());
            }
        }
        let mut r = self
            .adapter
            .commit_session(c)?
            .receipts
            .lock()
            .expect("MySQL receipts");
        if r.query.is_some() {
            return Err(invalid());
        }
        r.query = Some(*q);
        Ok(())
    }
    fn arrive_write_fragments(
        &self,
        c: &Commit,
        q: &Query,
        fragments: Vec<(WriteTargetOrdinal, stack::ConnectorCommitFragment)>,
        _: &ConnectorPayloadRetentionGuard,
    ) -> Result<()> {
        let mut r = self
            .adapter
            .commit_session(c)?
            .receipts
            .lock()
            .expect("MySQL receipts");
        if r.query != Some(*q) || r.confirmed {
            return Err(invalid());
        }
        for (target, f) in fragments {
            if target.get() != 0 {
                return Err(invalid());
            }
            r.fragments.push(f);
        }
        Ok(())
    }
    fn confirm_write_received(&self, c: &Commit, q: &Query) -> Result<()> {
        let mut r = self
            .adapter
            .commit_session(c)?
            .receipts
            .lock()
            .expect("MySQL receipts");
        if r.query != Some(*q) {
            return Err(invalid());
        }
        r.confirmed = true;
        Ok(())
    }
    fn finish_write(&self, _: stack::ConnectorWriteFinishRequest<'_>) -> Result<Outcome> {
        Err(unsupported())
    }
    fn finish_write_async<'a>(&'a self, r: Finish<'a>) -> BoxFuture<'a, Result<Outcome>> {
        Box::pin(self.finish(r))
    }
    fn finish_write_with_needed_ready_async<'a>(
        &'a self,
        r: Finish<'a>,
        receiving: &'a Receiving,
    ) -> BoxFuture<'a, Result<Completion>> {
        Box::pin(async move {
            let completion = Completion::from_outcome(self.finish(r).await?);
            if let Completion::KnownCommitted { needed, .. } = &completion {
                receiving.publish(needed.clone())?
            }
            Ok(completion)
        })
    }
    fn abort_write_async<'a>(
        &'a self,
        r: Abort<'a>,
    ) -> BoxFuture<'a, Result<ConnectorWriteAbortOutcome>> {
        Box::pin(async move {
            let session = self.adapter.commit_session(r.commit)?;
            let cleanup = if session.staged.swap(false, Ordering::AcqRel) {
                session
                    .stage
                    .cleanup(&self.catalog, &r.context, None, false)
                    .await
            } else {
                Complete
            };
            Ok(ConnectorWriteAbortOutcome::KnownUncommitted { cleanup })
        })
    }
    fn abort_write(&self, _: Abort<'_>) -> Result<ConnectorWriteAbortOutcome> {
        Err(unsupported())
    }
    fn reconcile_write(&self, r: Reconcile<'_>) -> Result<Outcome> {
        Ok(Outcome::CommitUnknown {
            failure: ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Unavailable,
                "MySQL import outcome is unknown",
            ),
            evidence: r.evidence,
        })
    }
    fn reconcile_write_async<'a>(&'a self, r: Reconcile<'a>) -> BoxFuture<'a, Result<Outcome>> {
        Box::pin(async move { self.reconcile_write(r) })
    }
    fn reconcile_write_with_needed_ready_async<'a>(
        &'a self,
        r: Reconcile<'a>,
        _: &'a Receiving,
    ) -> BoxFuture<'a, Result<Completion>> {
        Box::pin(async move { Ok(Completion::from_outcome(self.reconcile_write(r)?)) })
    }
}

impl Receipts {
    fn take_confirmed(&mut self, adapter: &Adapter) -> Result<BTreeSet<i64>> {
        if !std::mem::take(&mut self.confirmed) {
            return Err(invalid());
        }
        self.fragments
            .iter()
            .map(|f| adapter.commit_fragment(f).copied())
            .collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_types::{CatalogName, CatalogVersion};
    struct Budget;
    impl ConnectorPayloadByteBudget for Budget {
        fn reserve_bytes(&self, n: usize) -> Result<ConnectorPayloadRetentionGuard> {
            assert_eq!(n, 8);
            Ok(ConnectorPayloadRetentionGuard::new(n))
        }
    }
    #[test]
    fn write_codecs_belong_to_each_installed_catalog() {
        for name in ["shop", "routines"] {
            let codec = codec::Codec(adapter(&CatalogHandle::new(
                CatalogName::parse(name).unwrap(),
                CatalogVersion::from_bytes([1; 32]),
            )));
            assert_eq!(ConnectorWriteHandleWireEncoder::owner(&codec), name);
            assert_eq!(ConnectorWriteHandleWireDecoder::owner(&codec), name);
            assert_eq!(ConnectorWriteFragmentWireEncoder::owner(&codec), name);
            assert_eq!(ConnectorWriteFragmentWireDecoder::owner(&codec), name);
            assert_eq!(codec.0.binding().connector_name().as_str(), "mysql");
        }
    }
    #[test]
    fn only_confirmed_sink_ids_reach_import() {
        let adapter = adapter(&CatalogHandle::new(
            CatalogName::parse("shop").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        ));
        let codec = codec::Codec(adapter.clone());
        let budget = ConnectorPayloadRetentionGuard::from_byte_budget(Arc::new(Budget));
        let mut receipts = Receipts::default();
        for id in [11, 22, 11] {
            let wire = codec
                .encode_commit_fragment_payload(&adapter.wrap_commit_fragment(id))
                .unwrap();
            receipts.fragments.push(
                codec
                    .decode_commit_fragment_payload(&wire, &budget)
                    .unwrap(),
            );
        }
        assert!(receipts.take_confirmed(&adapter).is_err());
        receipts.confirmed = true;
        let ids = receipts.take_confirmed(&adapter).unwrap();
        assert_eq!(ids, BTreeSet::from([11, 22]));
        let rows = [(11, 1000), (22, 1000), (33, 500)];
        assert_eq!(
            rows.iter()
                .filter(|(id, _)| ids.contains(id))
                .map(|(_, n)| n)
                .sum::<i32>(),
            2000
        );
        assert!(receipts.take_confirmed(&adapter).is_err());
    }
    #[test]
    fn explicit_null_reaches_the_existing_mysql_column() {
        let input = ConnectorWriteInputRequest::Data {
            fields: vec![
                novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
                    arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
                    novarocks_scalar_types::FunctionValueType::new(
                        arrow_schema::DataType::Int64,
                        false,
                    ),
                )
                .unwrap(),
            ],
        };
        for ordinary in [false, true] {
            let shape = layout(&input, ordinary).unwrap();
            let field = shape.fields_iter().next().unwrap();
            assert_eq!(field.field().is_nullable(), ordinary);
            assert_eq!(field.execution_type().unwrap().nullable(), ordinary);
        }
    }
}
