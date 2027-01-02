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

//! Statement-local relation references. Only the normal read creator may
//! freeze a selected handle and deposit its execution access.
use super::*;
use novarocks_connector_types::SelectionStatistics;
use novarocks_connector_types::relation::*;
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::compiler::{
    CompileNeedId, ConnectorRelationFact, ConnectorRelationNeed, RelationRequest,
};

pub(super) type Relations = tokio::sync::Mutex<BTreeMap<CompileNeedId, Arc<Planned>>>;

pub struct Planned {
    pub(super) partition_selection: bool,
    binding: SqlTableBindingId,
    pin: ConnectorControlPlanningPin,
    session: ConnectorSession,
    pub(super) handle: ConnectorReadTableHandle,
    columns: Vec<ConnectorReadColumnHandle>,
    types: Vec<FunctionValueType>,
    estimate: RelationEstimate,
    guarantee: RelationGuarantee,
}

impl Planned {
    fn compatible(&self, pin: &ConnectorControlPlanningPin, session: &ConnectorSession) -> bool {
        Arc::ptr_eq(self.pin.binding(), pin.binding())
            && self.session.query_id() == session.query_id()
            && self.session.user() == session.user()
            && self.session.time_zone_id() == session.time_zone_id()
            && self.session.properties() == session.properties()
    }
    fn input(&self) -> RelationInput<'_, ConnectorReadTableHandle, ConnectorReadColumnHandle> {
        RelationInput {
            table: &self.handle,
            columns: self.columns.iter().collect(),
            types: &self.types,
            estimate: &self.estimate,
        }
    }
    pub(super) fn assignments(
        &self,
        need: &ConnectorReadNeed,
    ) -> Result<Vec<ConnectorReadAssignment>, ConnectorReadError> {
        need.columns()
            .iter()
            .map(|column| {
                let index = column
                    .relation_column_index()
                    .ok_or("missing derived column position")? as usize;
                if self.types.get(index) != Some(column.engine_type()) {
                    return Err("derived relation field type or position changed".into());
                }
                Ok(ConnectorReadAssignment::try_new(
                    format!("{READ_VARIABLE_PREFIX}{}", column.ordinal()),
                    self.columns[index].clone(),
                    column.connector_type(),
                )?)
            })
            .collect()
    }
}

impl CoordinatorConnectorReadFacts {
    pub(super) async fn selected(
        &self,
        id: CompileNeedId,
        prepared: &PreparedConnectorRead,
        session: &ConnectorSession,
    ) -> Result<ReadObservation, ConnectorReadError> {
        let relation = self
            .relations
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or("unknown selected connector relation")?;
        if relation.binding != prepared.need.binding()
            || !relation.compatible(&prepared.opening.planning_pin, session)
        {
            return Err("selected relation does not belong to this read".into());
        }
        Ok(ReadObservation::Selected(relation))
    }

    async fn base(
        &self,
        read: &ConnectorReadNeed,
        estimate: &RelationEstimate,
        want_discrete: bool,
    ) -> Result<(Planned, Option<DiscretePredicates>, SelectionStatistics), ConnectorReadError>
    {
        let mut prepared = begin_one_read(
            read.clone(),
            self.control.as_ref(),
            self.bindings.as_ref(),
            &self.context,
            self.read_purpose,
        )?;
        let session = bound_read_session(
            &self.session,
            &self.session_properties,
            &prepared.opening.planning_pin,
        )?;
        until_stopped(&self.context, prepare_observation(&mut prepared, &session)).await?;
        let opened = open_prepared(&mut prepared, &session)?;
        let opening = prepared.opening;
        let bindings = opening
            .request_control
            .metadata()
            .get_column_bindings(&session, &opened.0)?;
        let assignments = assignments_for(read.columns(), &bindings, &opening.name)?;
        let columns: Vec<_> = assignments.iter().map(|v| v.column().clone()).collect();
        let discrete = if want_discrete {
            opening.request_control.metadata().discrete_predicates(
                &opened.0,
                &columns.iter().collect::<Vec<_>>(),
                &self.context,
            )?
        } else {
            None
        };
        let statistics = if read.requests_selection_statistics() {
            let metadata = opening.request_control.metadata();
            let requested = columns.iter().collect::<Vec<_>>();
            until_stopped(
                &self.context,
                metadata.selection_statistics(&session, &opened.0, &requested, &self.context),
            )
            .await?
        } else {
            SelectionStatistics::NotRequested
        };
        Ok((
            Planned {
                partition_selection: read.partition_filter().is_some(),
                binding: read.binding(),
                pin: opening.planning_pin,
                session,
                handle: opened.0,
                columns,
                types: read
                    .columns()
                    .iter()
                    .map(|v| v.engine_type().clone())
                    .collect(),
                estimate: estimate.clone(),
                guarantee: RelationGuarantee::Exact,
            },
            discrete,
            statistics,
        ))
    }

    fn apply(
        &self,
        inputs: &[&Planned],
        proposal: &RelationProposal,
    ) -> Result<Option<Planned>, ConnectorReadError> {
        let first = inputs.first().ok_or("missing relation input")?;
        if inputs
            .iter()
            .any(|r| !r.guarantee.complete() || !r.compatible(&first.pin, &first.session))
        {
            return Ok(None);
        }
        let read = self.control.read_for_planning_pin(&first.pin)?;
        let control = request_control_for(&read, &self.context)?;
        let args = inputs.iter().map(|r| r.input()).collect::<Vec<_>>();
        let Some(result) = control
            .metadata()
            .apply_relation(&first.session, &args, proposal)?
        else {
            return Ok(None);
        };
        if result.types != proposal.outputs
            || result.columns.len() != result.types.len()
            || !result.guarantee.validates(&proposal.operation)
        {
            return Err("invalid connector relation result shape or guarantee".into());
        }
        let estimate = match (&proposal.operation, result.estimate.origin) {
            (RelationOperation::Project(items), EstimateOrigin::Unknown) => {
                let sizes = items
                    .iter()
                    .map(|i| match i.expression {
                        RelationScalar::Input { side: 0, position } => {
                            first.estimate.column_bytes.get(position).copied().flatten()
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                RelationEstimate {
                    columns: items
                        .iter()
                        .map(|e| match e.expression {
                            RelationScalar::Input { side: 0, position } => first
                                .estimate
                                .columns
                                .get(position)
                                .copied()
                                .unwrap_or_default(),
                            _ => Default::default(),
                        })
                        .collect(),
                    origin: EstimateOrigin::Derived,
                    rows: first.estimate.rows,
                    bytes: sizes.iter().try_fold(0u64, |sum, v| sum.checked_add((*v)?)),
                    column_bytes: sizes,
                }
            }
            _ => result.estimate,
        };
        Ok(Some(Planned {
            partition_selection: false,
            binding: first.binding,
            pin: first.pin.clone(),
            session: first.session.clone(),
            handle: result.table,
            columns: result.columns,
            types: result.types,
            estimate,
            guarantee: result.guarantee,
        }))
    }

    pub(super) async fn plan_relations(
        &self,
        needs: &[ConnectorRelationNeed],
    ) -> Result<Vec<ConnectorRelationFact>, ConnectorReadError> {
        let mut answers = Vec::with_capacity(needs.len());
        let mut relations = self.relations.lock().await;
        for need in needs {
            self.context.check_active()?;
            if self.closing.load(Ordering::Acquire) {
                return Err("connector relation planning closed".into());
            }
            let mut discrete_predicates = None;
            let mut statistics = SelectionStatistics::NotRequested;
            let result = match &need.request {
                RelationRequest::Base {
                    read,
                    estimate,
                    discrete_predicates: want,
                } => {
                    let (planned, discrete, stats) = self.base(read, estimate, *want).await?;
                    statistics = stats;
                    discrete_predicates = discrete;
                    Some(planned)
                }
                RelationRequest::Apply { inputs, proposal } => {
                    let available = inputs
                        .iter()
                        .map(|id| relations.get(id).map(Arc::as_ref))
                        .collect::<Option<Vec<_>>>();
                    match available {
                        Some(available) => self.apply(&available, proposal)?,
                        None => None,
                    }
                }
            };
            if let Some(relation) = result {
                answers.push(ConnectorRelationFact {
                    statistics,
                    id: need.id,
                    discrete_predicates,
                    guarantee: Some(relation.guarantee.clone()),
                    estimate: relation.estimate.clone(),
                });
                relations.insert(need.id, Arc::new(relation));
            } else {
                answers.push(ConnectorRelationFact::declined(need));
            }
        }
        self.context.check_active()?;
        Ok(answers)
    }
}
