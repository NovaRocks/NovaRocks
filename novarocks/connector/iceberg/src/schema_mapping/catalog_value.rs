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

//! The catalog table author consumes the same validated formal source domains
//! as the read author. Format annotations contribute no execution semantics.
use crate::iceberg::spec::{Schema, TableMetadata, Type};
use crate::typed_read::IcebergMetadataColumn;
use crate::typed_read::runtime::IcebergReadProjection;
use arrow::datatypes::{Field, Schema as ArrowSchema};
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorReadExecutionSchema, PureConnectorCompileError,
};
type Failure = PureConnectorCompileError<ConnectorError>;
fn bad() -> Failure {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "Iceberg catalog metadata column has no explicit author",
    )
    .into()
}
pub(crate) fn table(
    metadata: &TableMetadata,
    declaration: &Schema,
    pseudo_columns: &[String],
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorReadExecutionSchema, Failure> {
    creation.work(1)?;
    let document = super::nominal_declaration::TableNominalDocument::from_metadata(metadata)?;
    table_from_document(&document, declaration, pseudo_columns, None, None, creation)
}

pub(crate) fn statistics_read_projection(
    metadata: &TableMetadata,
    declaration: &Schema,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorReadExecutionSchema, Failure> {
    creation.work(1)?;
    let document = super::nominal_declaration::TableNominalDocument::from_metadata(metadata)?;
    table_read_projection(
        &document,
        declaration,
        &[],
        None,
        IcebergReadProjection::for_state_owner(
            crate::document_storage::keyed::aggregate_state::read_storage_owner(metadata)?,
        ),
        creation,
    )
}

/// Reuse the same validated document for catalog schema and planning facts.
pub(crate) fn table_with_document(
    document: &super::nominal_declaration::TableNominalDocument,
    declaration: &Schema,
    pseudo_columns: &[String],
    mutation: Option<&crate::typed_read::schema_binding::MutationMetadataSchema>,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorReadExecutionSchema, Failure> {
    creation.work(1)?;
    table_from_document(
        document,
        declaration,
        pseudo_columns,
        mutation,
        None,
        creation,
    )
}

pub(crate) fn table_read_projection(
    document: &super::nominal_declaration::TableNominalDocument,
    declaration: &Schema,
    pseudo_columns: &[String],
    mutation: Option<&crate::typed_read::schema_binding::MutationMetadataSchema>,
    projection: IcebergReadProjection,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorReadExecutionSchema, Failure> {
    table_from_document(
        document,
        declaration,
        pseudo_columns,
        mutation,
        Some(projection),
        creation,
    )
}

fn table_from_document(
    document: &super::nominal_declaration::TableNominalDocument,
    declaration: &Schema,
    pseudo_columns: &[String],
    mutation: Option<&crate::typed_read::schema_binding::MutationMetadataSchema>,
    projection: Option<IcebergReadProjection>,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorReadExecutionSchema, Failure> {
    let integers = crate::scalar_integer_domain::of_schema(declaration, &document.integers)?;
    let nominals = &document.nominals;
    creation.work(1)?;
    let count = declaration
        .as_struct()
        .fields()
        .len()
        .checked_add(pseudo_columns.len() + 2 * usize::from(mutation.is_some()))
        .ok_or_else(bad)?;
    let mut fields = creation.reserve(count)?;
    let mut bindings = creation.reserve(count)?;
    for field in declaration.as_struct().fields() {
        let integer = integers.get(&field.id).copied();
        let value = if let Some(projection) = projection {
            super::typed_value::from_field(
                field,
                !field.required,
                nominals,
                integer,
                projection,
                creation,
            )?
        } else {
            super::typed_value::from_storage_field(
                field,
                nominals,
                integer,
                super::typed_value::StoragePurpose::Catalog,
                creation,
            )?
        }
        .binding;
        let name = creation.text(&field.name)?;
        creation.work(1)?;
        fields.push(creation.arc(Field::new(
            name,
            value.data_type().clone(),
            value.nullable(),
        ))?);
        bindings.push(value);
    }
    for name in pseudo_columns {
        creation.work(name.len() + 1)?;
        let mut found = None;
        for column in crate::typed_read::ALWAYS_BOUND_METADATA_COLUMNS
            .into_iter()
            .chain(crate::typed_read::ROW_LINEAGE_METADATA_COLUMNS)
        {
            creation.work(1)?;
            if column.column_name() == name {
                found = Some(column);
                break;
            }
        }
        let column: IcebergMetadataColumn = found.ok_or_else(bad)?;
        let value = metadata_column(column, creation)?;
        let name = creation.text(name)?;
        fields.push(creation.arc(Field::new(
            name,
            value.data_type().clone(),
            value.nullable(),
        ))?);
        bindings.push(value);
    }
    if let Some(mutation) = mutation {
        for field in [mutation.spec_field(), mutation.partition_field()] {
            let value = crate::typed_read::schema_binding::mutation_partition::field_value(
                field, creation,
            )?;
            let name = creation.text(&field.name)?;
            fields.push(creation.arc(Field::new(
                name,
                value.data_type().clone(),
                value.nullable(),
            ))?);
            bindings.push(value);
        }
    }
    let fields = creation.arrow_fields(fields)?;
    let schema = creation.arc(ArrowSchema::new(fields))?;
    let storage = creation.storage();
    let (request, work) = creation.observers();
    ConnectorReadExecutionSchema::try_new_observed(
        schema,
        bindings.into_boxed_slice(),
        storage,
        |layout| request(layout).map_err(Failure::Control),
        |units| work(units).map_err(Failure::Control),
    )
}

/// Static format roles own their complete declaration independently of any
/// current or historical data schema and its field-ID scalar domains.
pub(crate) fn metadata_column(
    column: IcebergMetadataColumn,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<novarocks_scalar_types::FunctionValueType, Failure> {
    metadata_column_with_nullability(column, column.nullable(), creation)
}

fn metadata_column_with_nullability(
    column: IcebergMetadataColumn,
    nullable: bool,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<novarocks_scalar_types::FunctionValueType, Failure> {
    let ty = Type::Primitive(column.declared_type());
    Ok(super::typed_value::from_declaration(&ty, nullable, None, None, creation)?.binding)
}
