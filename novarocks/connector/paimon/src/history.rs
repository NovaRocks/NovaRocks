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

//! SQL has already evaluated the request in the statement time zone.
use crate::catalog::ordinary;
use novarocks_connector_api::connector::ConnectorHistorySelector as Choice;
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};

fn refused() -> Error {
    Error::new(
        Kind::Unsupported,
        "Paimon history requires a positive snapshot id, an evaluated instant or an unambiguous main-branch tag",
    )
}

fn option(choice: &Choice) -> Result<(&'static str, String), Error> {
    match choice {
        Choice::SnapshotId(n) if *n > 0 => Ok(("scan.snapshot-id", n.to_string())),
        Choice::TimestampMillis(ms) => Ok(("scan.timestamp-millis", ms.to_string())),
        Choice::NamedReference(name) if ordinary(name) && name != "main" => {
            Ok(("scan.tag-name", name.clone()))
        }
        _ => Err(refused()),
    }
}
use crate::{
    access::ManagedIo,
    catalog::view::{AuthorizedTable, FrozenReadView, check_schema},
    file_io::sdk_error,
};
use std::sync::Arc;

pub(crate) async fn select(
    authorized: Arc<AuthorizedTable>,
    io: &ManagedIo,
    choice: &Choice,
) -> Result<FrozenReadView, Error> {
    let (key, value) = option(choice)?;
    // Never layer a tag or timestamp over a current pinned scan.
    let base = authorized.open(io)?;
    if let Choice::NamedReference(name) = choice {
        let branches = base
            .filesystem_branch_manager()
            .map_err(sdk_error)?
            .list_all()
            .await
            .map_err(sdk_error)?;
        if branches.iter().any(|branch| branch == name) {
            return Err(refused());
        }
    }
    let resolved = base
        .copy_with_time_travel_strict([(key.to_owned(), value.clone())].into())
        .await
        .map_err(sdk_error)?;
    let snapshot = resolved
        .travel_snapshot()
        .ok_or_else(|| Error::new(Kind::NotFound, "Paimon historical snapshot was not found"))?;
    if snapshot.id() <= 0
        || snapshot.schema_id() != resolved.schema().id()
        || snapshot.schema_id() > authorized.schema.id()
        || matches!(choice,Choice::SnapshotId(n) if *n!=snapshot.id())
        || matches!(choice,Choice::TimestampMillis(ms) if i128::from(snapshot.time_millis())>i128::from(*ms))
        || snapshot.base_manifest_list().is_empty()
        || snapshot.delta_manifest_list().is_empty()
    {
        return Err(refused());
    }
    // check_schema has already excluded selectors in the original schema.
    // Retain the SDK's historical field options, excluding only our selector.
    let mut options = resolved.schema().options().clone();
    if options.remove(key) != Some(value) {
        return Err(refused());
    }
    let schema = resolved.schema().copy_with_replaced_options(options);
    check_schema(&schema)?;
    Ok(FrozenReadView {
        table: authorized,
        schema: Arc::new(schema),
        snapshot: Some(Arc::new(snapshot.clone())),
        historical: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn named_numbers_never_become_snapshot_ids() {
        assert_eq!(
            option(&Choice::NamedReference("17".into())).unwrap().0,
            "scan.tag-name"
        );
        assert_eq!(
            option(&Choice::SnapshotId(17)).unwrap().0,
            "scan.snapshot-id"
        );
        assert_eq!(option(&Choice::TimestampMillis(-1)).unwrap().1, "-1");
        assert!(option(&Choice::SnapshotId(0)).is_err());
        for name in ["../escape", "", "main", "a@dev", "name$files"] {
            assert!(option(&Choice::NamedReference(name.into())).is_err());
        }
    }
}
