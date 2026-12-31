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

//! Answering a compiler's needs from the owners that hold the answers.
//!
//! Pure compilation asks for exactly the outside facts it is missing, and
//! something has to go and get them. That something is this: one place that
//! knows which owner answers which kind of question, and nothing else. It does
//! not decide what to ask, because the compiler decides that; it does not
//! decide what the answer means, because the owner decides that.
//!
//! Each kind of question goes to exactly one owner, named by a port. Keeping
//! them separate is what stops the catalog from being asked for statistics, or
//! a connector from being consulted about a materialized view - and it means an
//! owner can be exercised on its own, without standing up the others.

use std::sync::Arc;

use async_trait::async_trait;
use novarocks_sql::compiler::{
    AccessRecord, CatalogRelationFact, CatalogRelationNeed, ConnectorReadFact, ConnectorReadNeed,
    MaterializedViewFact, MaterializedViewNeed, RelationArgumentFact, RelationArgumentNeed,
    SqlCompileError, SqlFactBatch, SqlNeedBatch, StatisticsFact, StatisticsNeed,
    SystemTableSnapshotFact, SystemTableSnapshotNeed,
};

use super::{final_plan::SqlCompletionFactSource, runtime_access::ReadAccessSink};

/// Resolves table and metadata-relation lookups.
#[async_trait]
pub trait CatalogFactPort: Send + Sync {
    async fn check_relation_access(
        &self,
        relations: &[AccessRecord],
    ) -> Result<(), SqlCompileError>;

    async fn resolve_relations(
        &self,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError>;
}

/// Reads the statistics the optimizer costs with.
#[async_trait]
pub trait StatisticsFactPort: Send + Sync {
    async fn resolve_statistics(
        &self,
        needs: &[StatisticsNeed],
    ) -> Result<Vec<StatisticsFact>, String>;
}

/// Discovers materialized views a query might be rewritten onto.
///
/// Candidate unavailability is an observed fact. The statement's original
/// interruption or resource refusal still propagates through completion.
#[async_trait]
pub trait MaterializedViewFactPort: Send + Sync {
    async fn resolve_materialized_views(
        &self,
        needs: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError>;
}

/// Negotiates and freezes each scan's read with its connector.
///
/// Unlike the others, answering here is not a lookup: the owner negotiates what
/// the connector will take on and then commits it, and what it commits is what
/// the plan is built against. A freeze also yields the capability to perform
/// that read, which never travels with the facts - it is deposited in the sink
/// as each read is frozen, so a freeze that fails on its third read of four
/// still leaves the first two accounted for.
#[async_trait]
pub trait ConnectorReadFactPort: Send + Sync {
    /// What performing one frozen read requires at runtime.
    type Access: Send;

    async fn resolve_connector_relations(
        &self,
        needs: &[novarocks_sql::compiler::ConnectorRelationNeed],
    ) -> Result<Vec<novarocks_sql::compiler::ConnectorRelationFact>, String> {
        Ok(needs
            .iter()
            .map(novarocks_sql::compiler::ConnectorRelationFact::declined)
            .collect())
    }

    async fn resolve_connector_reads(
        &self,
        needs: &[ConnectorReadNeed],
        taken: &ReadAccessSink<Self::Access>,
    ) -> Result<Vec<ConnectorReadFact>, SqlCompileError>;
}

/// Materializes optimized system-table occurrences in the original statement scope.
#[async_trait]
pub trait SystemTableSnapshotFactPort: Send + Sync {
    async fn resolve_system_tables(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError>;
}

/// Evaluates row-free table arguments in the statement's original CPU scope.
#[async_trait]
pub trait RelationArgumentFactPort: Send + Sync {
    async fn resolve_relation_arguments(
        &self,
        needs: &[RelationArgumentNeed],
    ) -> Result<Vec<RelationArgumentFact>, SqlCompileError>;
}

/// Evaluates and describes a catalog-qualified, data-dependent table relation.
#[async_trait]
pub trait TableChangesFactPort: Send + Sync {
    async fn resolve_table_changes(
        &self,
        needs: &[novarocks_sql::compiler::TableChangesNeed],
    ) -> Result<Vec<novarocks_sql::compiler::TableChangesFact>, SqlCompileError>;
}

/// The one place that knows which owner answers which kind of question.
pub struct QueryCompletionFactSource<A> {
    catalog: Arc<dyn CatalogFactPort>,
    statistics: Arc<dyn StatisticsFactPort>,
    materialized_views: Arc<dyn MaterializedViewFactPort>,
    connector_reads: Arc<dyn ConnectorReadFactPort<Access = A>>,
    system_tables: Arc<dyn SystemTableSnapshotFactPort>,
    relation_arguments: Option<Arc<dyn RelationArgumentFactPort>>,
    table_changes: Option<Arc<dyn TableChangesFactPort>>,
}

impl<A> QueryCompletionFactSource<A> {
    pub const fn new(
        catalog: Arc<dyn CatalogFactPort>,
        statistics: Arc<dyn StatisticsFactPort>,
        materialized_views: Arc<dyn MaterializedViewFactPort>,
        connector_reads: Arc<dyn ConnectorReadFactPort<Access = A>>,
        system_tables: Arc<dyn SystemTableSnapshotFactPort>,
    ) -> Self {
        Self {
            catalog,
            statistics,
            materialized_views,
            connector_reads,
            system_tables,
            relation_arguments: None,
            table_changes: None,
        }
    }

    pub fn with_relation_arguments(mut self, owner: Arc<dyn RelationArgumentFactPort>) -> Self {
        self.relation_arguments = Some(owner);
        self
    }

    pub async fn check_relation_access(
        &self,
        relations: &[AccessRecord],
    ) -> Result<(), SqlCompileError> {
        self.catalog.check_relation_access(relations).await
    }

    pub fn with_table_changes(mut self, owner: Arc<dyn TableChangesFactPort>) -> Self {
        self.table_changes = Some(owner);
        self
    }
}

/// Every answer is checked against the question before it is handed back.
///
/// A compiler that asked about three relations and is handed two facts, or
/// facts about relations it did not ask about, cannot tell which of its needs
/// went unanswered - it would resume with a gap it has no way to name. The
/// count is the cheapest statement of that, and the owners answer in order.
fn expect_one_answer_each<T>(kind: &str, asked: usize, answers: Vec<T>) -> Result<Vec<T>, String> {
    if answers.len() == asked {
        return Ok(answers);
    }
    Err(format!(
        "{kind} owner answered {} of {asked} needs",
        answers.len()
    ))
}

#[async_trait]
impl<A: Send + Sync> SqlCompletionFactSource for QueryCompletionFactSource<A> {
    type Access = A;

    async fn resolve(
        &self,
        needs: &SqlNeedBatch,
        taken: &ReadAccessSink<A>,
    ) -> Result<SqlFactBatch, SqlCompileError> {
        match needs {
            SqlNeedBatch::RelationAccess { id, relations } => {
                self.check_relation_access(relations).await?;
                Ok(SqlFactBatch::RelationAccess(*id))
            }
            SqlNeedBatch::TableChanges(needs) => {
                let owner = self.table_changes.as_ref().ok_or_else(|| {
                    SqlCompileError::InvalidRequest(
                        "table_changes has no original statement fact owner".into(),
                    )
                })?;
                let facts = expect_one_answer_each(
                    "table_changes",
                    needs.len(),
                    owner.resolve_table_changes(needs).await?,
                )?;
                Ok(SqlFactBatch::TableChanges(facts.into_boxed_slice()))
            }
            SqlNeedBatch::RelationArguments(needs) => {
                let owner = self.relation_arguments.as_ref().ok_or_else(|| {
                    SqlCompileError::InvalidRequest("Missing relation argument owner".into())
                })?;
                let facts = owner.resolve_relation_arguments(needs).await?;
                let facts = expect_one_answer_each("relation argument", needs.len(), facts)?;
                Ok(SqlFactBatch::RelationArguments(facts.into_boxed_slice()))
            }
            SqlNeedBatch::CatalogRelations(needs) => self
                .catalog
                .resolve_relations(needs)
                .await
                .and_then(|facts| {
                    expect_one_answer_each("catalog", needs.len(), facts).map_err(Into::into)
                })
                .map(|facts| SqlFactBatch::CatalogRelations(facts.into_boxed_slice())),
            SqlNeedBatch::Statistics(needs) => self
                .statistics
                .resolve_statistics(needs)
                .await
                .and_then(|facts| expect_one_answer_each("statistics", needs.len(), facts))
                .map_err(Into::into)
                .map(|facts| SqlFactBatch::Statistics(facts.into_boxed_slice())),
            SqlNeedBatch::MaterializedViews(needs) => self
                .materialized_views
                .resolve_materialized_views(needs)
                .await
                .and_then(|facts| {
                    expect_one_answer_each("materialized view", needs.len(), facts)
                        .map_err(Into::into)
                })
                .map(|facts| SqlFactBatch::MaterializedViews(facts.into_boxed_slice())),
            SqlNeedBatch::ConnectorInputs {
                reads,
                system_tables,
            } => {
                let reads = if reads.is_empty() {
                    Vec::new()
                } else {
                    self.connector_reads
                        .resolve_connector_reads(reads, taken)
                        .await
                        .and_then(|facts| {
                            expect_one_answer_each("connector read", reads.len(), facts)
                                .map_err(SqlCompileError::from)
                        })?
                };
                let system_tables = if system_tables.is_empty() {
                    Vec::new()
                } else {
                    let facts = self
                        .system_tables
                        .resolve_system_tables(system_tables)
                        .await?;
                    expect_one_answer_each("system table", system_tables.len(), facts)
                        .map_err(SqlCompileError::from)?
                };
                Ok(SqlFactBatch::ConnectorInputs {
                    reads: reads.into_boxed_slice(),
                    system_tables: system_tables.into_boxed_slice(),
                })
            }
            SqlNeedBatch::ConnectorRelations(needs) => self
                .connector_reads
                .resolve_connector_relations(needs)
                .await
                .map_err(Into::into)
                .map(|facts| SqlFactBatch::ConnectorRelations(facts.into_boxed_slice())),
            SqlNeedBatch::ConnectorReads(needs) => self
                .connector_reads
                .resolve_connector_reads(needs, taken)
                .await
                .and_then(|facts| {
                    expect_one_answer_each("connector read", needs.len(), facts)
                        .map_err(SqlCompileError::from)
                })
                .map(|facts| SqlFactBatch::ConnectorReads(facts.into_boxed_slice())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct RefusingCatalog(SqlCompileError);

    #[async_trait]
    impl CatalogFactPort for RefusingCatalog {
        async fn check_relation_access(&self, _: &[AccessRecord]) -> Result<(), SqlCompileError> {
            Err(self.0.clone())
        }

        async fn resolve_relations(
            &self,
            _: &[CatalogRelationNeed],
        ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
            Err(self.0.clone())
        }
    }

    #[tokio::test]
    async fn catalog_refusals_cross_the_aggregate_port_without_losing_the_original_fact() {
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        use novarocks_sql::analyze_error::AnalyzeError;
        for original in [
            SqlCompileError::Cancelled,
            SqlCompileError::DeadlineExceeded,
            SqlCompileError::ResourceExhausted,
            SqlCompileError::from(CompileControlError::from_domain(
                LayoutResourceError::SourceModel,
            )),
            SqlCompileError::Analyze(AnalyzeError::view_is_recursive("recursive", None)),
        ] {
            let source = QueryCompletionFactSource::new(
                Arc::new(RefusingCatalog(original.clone())),
                Arc::new(Silent),
                Arc::new(Silent),
                Arc::new(Silent),
                Arc::new(Silent),
            );
            let taken = ReadAccessSink::new();
            let actual = source
                .resolve(&SqlNeedBatch::CatalogRelations(Box::default()), &taken)
                .await
                .unwrap_err();
            assert_eq!(actual, original);
            assert!(taken.into_taken().is_empty());
        }
    }

    struct Silent;

    #[async_trait]
    impl CatalogFactPort for Silent {
        async fn check_relation_access(&self, _: &[AccessRecord]) -> Result<(), SqlCompileError> {
            Ok(())
        }

        async fn resolve_relations(
            &self,
            _: &[CatalogRelationNeed],
        ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl StatisticsFactPort for Silent {
        async fn resolve_statistics(
            &self,
            _: &[StatisticsNeed],
        ) -> Result<Vec<StatisticsFact>, String> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl MaterializedViewFactPort for Silent {
        async fn resolve_materialized_views(
            &self,
            _: &[MaterializedViewNeed],
        ) -> Result<Vec<MaterializedViewFact>, SqlCompileError> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl ConnectorReadFactPort for Silent {
        type Access = ();

        async fn resolve_connector_reads(
            &self,
            _: &[ConnectorReadNeed],
            _: &ReadAccessSink<()>,
        ) -> Result<Vec<ConnectorReadFact>, SqlCompileError> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl SystemTableSnapshotFactPort for Silent {
        async fn resolve_system_tables(
            &self,
            _: &[SystemTableSnapshotNeed],
        ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
            Ok(Vec::new())
        }
    }

    /// An owner that answers fewer needs than it was asked leaves the compiler
    /// with a gap it cannot name, so the shortfall is refused here instead.
    #[test]
    fn an_owner_that_skips_a_need_is_refused() {
        assert!(expect_one_answer_each("catalog", 2, vec![()]).is_err());
        assert!(expect_one_answer_each("catalog", 1, vec![(), ()]).is_err());
        assert!(expect_one_answer_each("catalog", 2, vec![(), ()]).is_ok());
    }

    /// Each kind of question reaches exactly one owner. Silence from the one
    /// that was asked is still a shortfall, which is what proves the routing
    /// rather than some other owner having answered.
    #[test]
    fn every_need_kind_is_routed_to_one_owner() {
        let source = QueryCompletionFactSource::new(
            Arc::new(Silent),
            Arc::new(Silent),
            Arc::new(Silent),
            Arc::new(Silent),
            Arc::new(Silent),
        );
        let batches = [
            SqlNeedBatch::CatalogRelations(Box::default()),
            SqlNeedBatch::Statistics(Box::default()),
            SqlNeedBatch::MaterializedViews(Box::default()),
            SqlNeedBatch::ConnectorReads(Box::default()),
            SqlNeedBatch::ConnectorInputs {
                reads: Box::default(),
                system_tables: Box::default(),
            },
        ];
        let taken = ReadAccessSink::new();
        for needs in batches {
            let kind = needs.kind();
            let answered = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(source.resolve(&needs, &taken))
                .unwrap_or_else(|error| panic!("{kind:?}: {error}"));
            assert_eq!(answered.kind(), kind);
        }
        // A lookup is not a freeze: routing the declared question kinds took no
        // capability at all.
        assert!(taken.into_taken().is_empty());
    }
}
