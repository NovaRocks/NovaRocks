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

//! Stable output handles over a complete SDK row. A count scan still needs
//! one physical channel in the execution schema, even for zero SQL columns.
use crate::{
    domain::{PaimonColumn as Key, PaimonReadView as Table},
    recipe::invalid,
    schema::PaimonDataType as Type,
};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind};
use paimon::spec::DataType;

pub(crate) fn unsupported() -> Error {
    Error::new(
        ConnectorErrorKind::Unsupported,
        "Unsupported Paimon read layout or selector",
    )
}

pub(crate) fn admit_split(unit: &paimon::DataSplit) -> Result<(), Error> {
    if unit.is_streaming()
        || unit.row_ranges().is_some()
        || unit.scores().is_some()
        || unit
            .data_deletion_files()
            .unwrap_or_default()
            .iter()
            .any(Option::is_some)
        || unit.data_files().iter().any(|file| {
            !file.file_name.ends_with(".parquet")
                || file.delete_row_count.unwrap_or(0) != 0
                || file.write_cols.is_some()
                || file.external_path.is_some()
        })
    {
        return Err(unsupported());
    }
    Ok(())
}

pub(crate) const COUNT: &str = "__paimon_row_count";
pub(crate) fn count() -> Result<Key, Error> {
    Key::try_new(i32::MAX, COUNT, Type::Int32, false, u32::MAX)
}

impl Table {
    pub(crate) fn columns(&self) -> Result<Vec<Key>, Error> {
        let s = &self.recipe.schema;
        if !s.primary_keys().is_empty()
            || s.core_options().file_format() != "parquet"
            || s.options().iter().any(|(name, value)| match name.as_str() {
                "deletion-vectors.enabled" => !value.eq_ignore_ascii_case("false"),
                "primary-key" | "merge-engine" | "sequence.field" | "changelog-producer" => true,
                _ => name.ends_with(".aggregate-function"),
            })
        {
            return Err(unsupported());
        }
        s.fields()
            .iter()
            .enumerate()
            .map(|(index, f)| {
                if f.id() == i32::MAX || f.name().eq_ignore_ascii_case(COUNT) {
                    return Err(unsupported());
                }
                let ty = match f.data_type() {
                    DataType::Int(_) => Type::Int32,
                    DataType::BigInt(_) => Type::Int64,
                    DataType::VarChar(_) => Type::Utf8,
                    DataType::Date(_) => Type::Date32,
                    _ => return Err(unsupported()),
                };
                Key::try_new(
                    f.id(),
                    f.name(),
                    ty,
                    f.data_type().is_nullable(),
                    index.try_into().map_err(|_| invalid())?,
                )
            })
            .collect()
    }

    pub(crate) fn keys(&self) -> Result<Vec<Key>, Error> {
        let columns = self.columns()?;
        if self.projection().is_empty() {
            return Ok(vec![count()?]);
        }
        self.projection()
            .iter()
            .map(|id| {
                columns
                    .iter()
                    .find(|k| k.field_id() == *id)
                    .cloned()
                    .ok_or_else(invalid)
            })
            .collect()
    }
}
