// SPDX-License-Identifier: Apache-2.0

//! Synthetic file columns occupy the same tail positions on the coordinator
//! and worker, after all physical fields (including skipped ones) and keys.
use crate::columns::{invalid, layout};
use arrow_schema::DataType;
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation as Creation;
use novarocks_connector_types::{ConnectorError as Error, PureConnectorCompileError as Compile};
use novarocks_scalar_types::{
    FunctionValueType, TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum Hidden {
    Path,
    Size,
    Modified,
    Partition,
}

impl Hidden {
    pub(crate) fn fields(partitioned: bool) -> &'static [Self] {
        use Hidden::*;
        if partitioned {
            &[Path, Size, Modified, Partition]
        } else {
            &[Path, Size, Modified]
        }
    }
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Path => "$path",
            Self::Size => "$file_size",
            Self::Modified => "$file_modified_time",
            Self::Partition => "$partition",
        }
    }

    pub(crate) fn modified_type() -> TemporalType {
        TemporalType::TimestampWithTimeZone(
            TemporalPrecision::new(3).expect("millisecond precision"),
        )
    }

    pub(crate) fn typed(
        self,
        creation: &mut Creation<'_>,
    ) -> Result<(DataType, FunctionValueType), Compile<Error>> {
        let bad = || invalid("Invalid hidden Hive column type");
        let kind = match self {
            Self::Path | Self::Partition => ValueKind::String,
            Self::Size => ValueKind::Scalar(DataType::Int64),
            Self::Modified => ValueKind::Temporal(Self::modified_type()),
        };
        let ty = layout(&kind)?;
        creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| bad())?)?;
        let value = ValueTypeRef::try_new(kind, true, creation.storage()).map_err(|_| bad())?;
        let layout = ValueLayout::try_new(&ty, creation.storage()).map_err(|_| bad())?;
        let binding = FunctionValueType::try_from_value(value, layout).map_err(|_| bad())?;
        Ok((ty, binding))
    }
}

#[cfg(test)]
mod tests {
    use super::Hidden;
    #[test]
    fn partition_name_is_only_addressable_for_partitioned_tables() {
        let names = |part| {
            Hidden::fields(part)
                .iter()
                .map(|c| c.name())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(false), ["$path", "$file_size", "$file_modified_time"]);
        assert_eq!(
            names(true),
            ["$path", "$file_size", "$file_modified_time", "$partition"]
        );
    }
}
