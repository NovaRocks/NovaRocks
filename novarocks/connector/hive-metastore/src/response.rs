// SPDX-License-Identifier: Apache-2.0

//! Format-neutral HMS facts. Missing fields stay absent until a table format
//! decides whether it needs them. Paths and properties are not interpreted.

use crate::wire::generated as rpc;
use std::collections::BTreeMap;

pub type Parameters = BTreeMap<String, String>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Database {
    pub catalog: Option<String>,
    pub name: String,
    pub description: Option<String>,
    pub location: Option<String>,
    pub managed_location: Option<String>,
    pub parameters: Option<Parameters>,
    pub owner: Option<String>,
    pub owner_type: Option<i32>,
    pub database_type: Option<i32>,
    pub connector_name: Option<String>,
    pub remote_database: Option<String>,
}

impl TryFrom<rpc::Database> for Database {
    type Error = &'static str;
    fn try_from(db: rpc::Database) -> Result<Self, Self::Error> {
        Ok(Self {
            catalog: db.catalog_name,
            name: db.name.ok_or("missing database name")?,
            description: db.description,
            location: db.location_uri,
            managed_location: db.managed_location_uri,
            parameters: db.parameters,
            owner: db.owner_name,
            owner_type: db.owner_type.map(|t| t.0),
            database_type: db.type_.map(|t| t.0),
            connector_name: db.connector_name,
            remote_database: db.remote_dbname,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSummary {
    pub catalog: Option<String>,
    pub database: String,
    pub name: String,
    pub table_type: String,
    pub comment: Option<String>,
    pub owner: Option<String>,
    pub owner_type: Option<i32>,
}

impl From<rpc::TableMeta> for TableSummary {
    fn from(t: rpc::TableMeta) -> Self {
        Self {
            catalog: t.cat_name,
            database: t.db_name,
            name: t.table_name,
            table_type: t.table_type,
            comment: t.comments,
            owner: t.owner_name,
            owner_type: t.owner_type.map(|t| t.0),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub name: Option<String>,
    pub hive_type: Option<String>,
    pub comment: Option<String>,
}

impl From<rpc::FieldSchema> for Field {
    fn from(field: rpc::FieldSchema) -> Self {
        Self {
            name: field.name,
            hive_type: field.type_,
            comment: field.comment,
        }
    }
}

fn fields(cols: Option<Vec<rpc::FieldSchema>>) -> Option<Vec<Field>> {
    cols.map(|items| items.into_iter().map(Field::from).collect())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Serde {
    pub name: Option<String>,
    pub library: Option<String>,
    pub parameters: Option<Parameters>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortColumn {
    pub name: Option<String>,
    pub order: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Skew {
    pub columns: Option<Vec<String>>,
    pub values: Option<Vec<Vec<String>>>,
    pub locations: Option<BTreeMap<Vec<String>, String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Storage {
    pub columns: Option<Vec<Field>>,
    pub location: Option<String>,
    pub input_format: Option<String>,
    pub output_format: Option<String>,
    pub compressed: Option<bool>,
    pub serde: Option<Serde>,
    pub bucket_count: Option<i32>,
    pub bucket_columns: Option<Vec<String>>,
    pub sort_columns: Option<Vec<SortColumn>>,
    pub parameters: Option<Parameters>,
    pub skew: Option<Skew>,
    pub stored_as_subdirectories: Option<bool>,
}

impl From<rpc::StorageDescriptor> for Storage {
    fn from(sd: rpc::StorageDescriptor) -> Self {
        Self {
            columns: fields(sd.cols),
            location: sd.location,
            input_format: sd.input_format,
            output_format: sd.output_format,
            compressed: sd.compressed,
            serde: sd.serde_info.map(|s| Serde {
                name: s.name,
                library: s.serialization_lib,
                parameters: s.parameters,
            }),
            bucket_count: sd.num_buckets,
            bucket_columns: sd.bucket_cols,
            sort_columns: sd.sort_cols.map(|cols| {
                cols.into_iter()
                    .map(|c| SortColumn {
                        name: c.col,
                        order: c.order,
                    })
                    .collect()
            }),
            parameters: sd.parameters,
            skew: sd.skewed_info.map(|s| Skew {
                columns: s.skewed_col_names,
                values: s.skewed_col_values,
                locations: s.skewed_col_value_location_maps,
            }),
            stored_as_subdirectories: sd.stored_as_sub_directories,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub catalog: Option<String>,
    pub database: String,
    pub name: String,
    pub owner: Option<String>,
    pub owner_type: Option<i32>,
    pub table_type: Option<String>,
    pub storage: Option<Storage>,
    pub partition_keys: Option<Vec<Field>>,
    pub parameters: Option<Parameters>,
    pub original_view: Option<String>,
    pub expanded_view: Option<String>,
    pub temporary: Option<bool>,
    pub write_id: Option<i64>,
    pub access_type: Option<i8>,
    pub required_read_capabilities: Option<Vec<String>>,
}

impl TryFrom<rpc::Table> for Table {
    type Error = &'static str;
    fn try_from(t: rpc::Table) -> Result<Self, Self::Error> {
        Ok(Self {
            catalog: t.cat_name,
            database: t.db_name.ok_or("missing table database")?,
            name: t.table_name.ok_or("missing table name")?,
            owner: t.owner,
            owner_type: t.owner_type.map(|t| t.0),
            table_type: t.table_type,
            storage: t.sd.map(Storage::from),
            partition_keys: fields(t.partition_keys),
            parameters: t.parameters,
            original_view: t.view_original_text,
            expanded_view: t.view_expanded_text,
            temporary: t.temporary,
            write_id: t.write_id,
            access_type: t.access_type,
            required_read_capabilities: t.required_read_capabilities,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partition {
    pub catalog: Option<String>,
    pub database: String,
    pub table: String,
    pub values: Vec<String>,
    pub storage: Option<Storage>,
    pub parameters: Option<Parameters>,
    pub write_id: Option<i64>,
}

impl TryFrom<rpc::Partition> for Partition {
    type Error = &'static str;
    fn try_from(p: rpc::Partition) -> Result<Self, Self::Error> {
        Ok(Self {
            catalog: p.cat_name,
            database: p.db_name.ok_or("missing partition database")?,
            table: p.table_name.ok_or("missing partition table")?,
            values: p.values.ok_or("missing partition values")?,
            storage: p.sd.map(Storage::from),
            parameters: p.parameters,
            write_id: p.write_id,
        })
    }
}
