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

//! SystemRead currently materializes an entire relation before returning.
//! No product reader can accept this without bounded intermediate storage.
pub(crate) fn suffix(value: &str) -> Option<(&str, &'static str)> {
    let (table, suffix) = value.rsplit_once('$')?;
    if !crate::catalog::ordinary(table) {
        return None;
    }
    ["snapshots", "schemas", "partitions", "files"]
        .into_iter()
        .find(|s| s.eq_ignore_ascii_case(suffix))
        .map(|kind| (table, kind))
}
// Only the isolated, bounded in-memory fixture can use the unbudgeted SDK
// reader. A projected output cannot bound its internal working set.
#[cfg(test)]
pub(crate) async fn probe(
    table: &paimon::Table,
    kind: &str,
    columns: &[&str],
    materialize: bool,
) -> Result<arrow::datatypes::SchemaRef, novarocks_connector_types::ConnectorError> {
    use crate::{file_io::sdk_error, recipe::invalid};
    let allowed: &[&str] = match kind {
        "snapshots" => &["snapshot_id", "schema_id", "commit_kind"],
        "schemas" => &["schema_id"],
        "partitions" => &["record_count", "file_count", "file_size_in_bytes"],
        "files" => &["bucket", "file_format", "record_count"],
        _ => return Err(invalid()),
    };
    if columns.iter().any(|field| !allowed.contains(field)) {
        return Err(invalid());
    }
    let mut read = table.new_system_read(kind).map_err(sdk_error)?;
    read.with_projection(columns).map_err(sdk_error)?;
    let schema = read.schema();
    if materialize {
        let result = read.read().await.map_err(sdk_error)?;
        if result.schema() != schema || result.num_rows() == 0 {
            return Err(invalid());
        }
    }
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn suffixes_do_not_allow_arbitrary_sdk_system_names() {
        assert_eq!(suffix("t$SNAPSHOTS"), Some(("t", "snapshots")));
        for name in [
            "t$tags",
            "t@dev$files",
            "t$schemas$files",
            "$files",
            "files",
        ] {
            assert_eq!(suffix(name), None);
        }
    }
}
