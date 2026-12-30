// SPDX-License-Identifier: Apache-2.0

//! Schema-only projection of the original row mutation and its signed target.

use super::{
    DmlExecutionKernel, build_update_mor_producer, merge_effect_set, validate_update_assignments,
};
use crate::dml::error::DmlExecutionError;
use crate::execution::{
    mutation::{MutationDescriptionInput, OwnedMutationStatement, PreparedMutationDescription},
    mutation_match_read::{describe_mutation_match_read, mutation_match_select},
};
use crate::write_target::ConnectorWriteTargetBinding;
use novarocks_catalog::resolver::ResolvedTableTarget;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_api::connector::{
    ConnectorRowMutationIntent, ConnectorRowMutationPreparation, ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorWriteOperationId;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};

pub(super) struct DescribedMutationTarget {
    pub(super) target: ResolvedTableTarget,
    pub(super) reference: String,
    pub(super) binding: ConnectorWriteTargetBinding,
    pub(super) columns: Vec<ColumnDef>,
}

pub(super) async fn admit_described_mutation_target(
    state: &DmlExecutionKernel,
    input: &MutationDescriptionInput,
) -> Result<DescribedMutationTarget, DmlExecutionError> {
    input
        .control
        .checkpoint(CompilePhase::Validate, 0)
        .map_err(DmlExecutionError::Control)?;
    let session = input.request.session();
    let (target, reference) = super::super::mutation::resolve_target(
        state,
        &input.statement,
        session.current_catalog(),
        session.current_database(),
    )?;
    let pin = novarocks_catalog::connector::acquire_metadata_planning_pin(
        state.connector_control().as_ref(),
        &target.catalog,
    )?;
    let (binding, _) = super::async_preparation::load_authorized_mutation_target(
        state,
        input.request.execution(),
        &input.statement,
        &target,
        pin,
        &input.connector,
        &input.source,
    )
    .await?;
    input
        .control
        .checkpoint(CompilePhase::Validate, 0)
        .map_err(DmlExecutionError::Control)?;
    let columns = binding.dml_target_columns()?;
    input
        .control
        .checkpoint(CompilePhase::Validate, 0)
        .map_err(DmlExecutionError::Control)?;
    Ok(DescribedMutationTarget {
        target,
        reference,
        binding,
        columns,
    })
}

impl DescribedMutationTarget {
    pub(super) fn sign(
        &self,
        input: &MutationDescriptionInput,
    ) -> Result<ConnectorRowMutationPreparation, DmlExecutionError> {
        let (intent, operation) = match &input.statement {
            OwnedMutationStatement::Update(_) => (ConnectorRowMutationIntent::Update, "UPDATE"),
            OwnedMutationStatement::Merge(mutation) => (
                ConnectorRowMutationIntent::Merge {
                    effects: merge_effect_set(mutation).effects(),
                },
                "MERGE",
            ),
        };
        let (_, signed) = self.binding.prepare_row_mutation(
            &self.reference,
            ConnectorWriteOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
            intent,
            input.connector.clone(),
        )?;
        if !matches!(
            signed.strategy(),
            ConnectorRowMutationStrategy::MergeOnRead | ConnectorRowMutationStrategy::PrimaryKey
        ) {
            return Err(format!(
                "{operation} cannot be served by row-mutation strategy {:?}",
                signed.strategy()
            )
            .into());
        }
        Ok(signed)
    }
}

pub async fn describe_update(
    state: &DmlExecutionKernel,
    input: MutationDescriptionInput,
) -> Result<PreparedMutationDescription, DmlExecutionError> {
    let OwnedMutationStatement::Update(update) = &input.statement else {
        return Err("UPDATE description requires its original UPDATE syntax".into());
    };
    let admitted = admit_described_mutation_target(state, &input).await?;
    let DescribedMutationTarget {
        target,
        reference,
        binding,
        columns,
    } = &admitted;
    validate_update_assignments(&update.assignments, columns)
        .map_err(DmlExecutionError::Analyze)?;
    if binding.derive_write_lease()?.keyed_dml().is_some() {
        // A direct UPDATE does not need a primary key. Describe its user
        // expressions against the original target without opening a writer.
        let (query, kind, _) = build_update_mor_producer(
            target,
            update,
            input.request.session().current_catalog(),
            columns,
            reference,
            super::MutationIdentity::Keys(Vec::new()),
        )?;
        let overlay =
            crate::execution::delete::absorption::original_target_overlay(target, binding)?
                .with_mutation_target(&target.table, None);
        let assignments = super::async_preparation::bind_mutation_write_assignments(
            &query,
            &kind,
            &input.control,
            true,
            |ordinal| {
                let field = binding
                    .metadata()
                    .execution_schema()
                    .bindings()
                    .get(ordinal)
                    .ok_or_else(|| {
                        novarocks_sql::compiler::SqlCompileError::InvalidRequest(
                            "Unknown UPDATE assignment target".into(),
                        )
                    })?;
                Ok((field.clone(), None))
            },
        )?;
        return Ok(PreparedMutationDescription {
            query,
            overlay,
            assignments,
        });
    }
    let signed = admitted.sign(&input)?;
    let (mut query, kind, _) = build_update_mor_producer(
        target,
        update,
        input.request.session().current_catalog(),
        columns,
        reference,
        super::MutationIdentity::from_preparation(&signed)?,
    )?;
    let from = mutation_match_select(&mut query)?;
    let factor = match from {
        novarocks_sql_parser::ast::Relation::Join(join) => join.left.as_mut(),
        relation => relation,
    };
    let overlay = describe_mutation_match_read(
        target,
        factor,
        true,
        &signed,
        binding.metadata(),
        binding.planning_pin(),
    )?
    .with_mutation_target(
        &target.table,
        update.table.branch_is_explicit().then(|| reference.clone()),
    );
    let assignments = super::async_preparation::describe_mutation_write_assignments(
        &query,
        &kind,
        signed.match_contract(),
        &input.control,
    )?;
    Ok(PreparedMutationDescription {
        query,
        overlay,
        assignments,
    })
}
