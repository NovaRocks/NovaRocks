// SPDX-License-Identifier: Apache-2.0

//! Hive file ordinals are independent of SQL-visible column positions.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use arrow_schema::DataType;
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation as Creation;
use novarocks_connector_types::{
    ConnectorError as Error, ConnectorErrorKind as Kind, PureConnectorCompileError as Compile,
};
use novarocks_hive_metastore::{Field, Table};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionValueType, TemporalPrecision, TemporalType, ValueKind,
    ValueLayout, ValueTypeRef,
};
use std::collections::BTreeSet;

pub(crate) fn invalid(reason: &str) -> Error {
    Error::new(
        Kind::CorruptData,
        format!("HIVE_INVALID_METADATA: {reason}"),
    )
    .with_public_failure_detail()
}

#[derive(Debug)]
pub(crate) struct Column {
    pub name: String,
    pub kind: ValueKind,
    pub comment: Option<String>,
}

fn primitive(input: &str, precision: &str) -> Result<Option<ValueKind>, Error> {
    use ValueKind::Scalar;
    let invalid_type = || invalid("Invalid Hive column type");
    let text = input.trim().to_ascii_lowercase();
    let ty = match text.as_str() {
        "boolean" => Scalar(DataType::Boolean),
        "tinyint" => Scalar(DataType::Int8),
        "smallint" => Scalar(DataType::Int16),
        "int" => Scalar(DataType::Int32),
        "bigint" => Scalar(DataType::Int64),
        "float" => Scalar(DataType::Float32),
        "double" => Scalar(DataType::Float64),
        "date" => Scalar(DataType::Date32),
        "string" => ValueKind::String,
        "binary" => ValueKind::Binary,
        "timestamp" => {
            let digits = match precision {
                "MILLISECONDS" => 3,
                "MICROSECONDS" => 6,
                "NANOSECONDS" => 9,
                _ => return Err(invalid("Invalid timestamp precision")),
            };
            ValueKind::Temporal(TemporalType::Timestamp(
                TemporalPrecision::new(digits).map_err(|_| invalid_type())?,
            ))
        }
        "void" | "interval_year_month" | "interval_day_time" | "variant" => return Ok(None),
        "" => return Err(invalid_type()),
        value => {
            let Some((name, args)) = value.strip_suffix(')').and_then(|v| v.split_once('(')) else {
                return Err(
                    Error::new(Kind::Unsupported, "Unsupported Hive column type")
                        .with_public_failure_detail(),
                );
            };
            match name {
                "char" | "varchar" => {
                    let width = args.trim().parse::<u32>().map_err(|_| invalid_type())?;
                    let (kind, max) = if name == "char" {
                        (CharacterKind::Char, 255)
                    } else {
                        (CharacterKind::Varchar, 65535)
                    };
                    // HiveChar and HiveVarchar lengths are measured in code points.
                    if !(1..=max).contains(&width) {
                        return Err(invalid_type());
                    }
                    ValueKind::BoundedCharacter(
                        CharacterType::new(kind, width).ok_or_else(invalid_type)?,
                    )
                }
                "decimal" => {
                    let (p, s) = args.split_once(',').ok_or_else(invalid_type)?;
                    let p = p.trim().parse::<u8>().map_err(|_| invalid_type())?;
                    let s = s.trim().parse::<u8>().map_err(|_| invalid_type())?;
                    if !(1..=38).contains(&p) || s > p {
                        return Err(invalid_type());
                    }
                    Scalar(DataType::Decimal128(p, s as i8))
                }
                _ => {
                    return Err(
                        Error::new(Kind::Unsupported, "Unsupported Hive column type")
                            .with_public_failure_detail(),
                    );
                }
            }
        }
    };
    Ok(Some(ty))
}

pub(crate) fn columns(table: &Table, precision: &str) -> Result<Vec<Column>, Error> {
    let file = table
        .storage
        .as_ref()
        .and_then(|sd| sd.columns.as_deref())
        .ok_or_else(|| invalid("Missing Hive storage columns"))?;
    let partitions = table.partition_keys.as_deref().unwrap_or_default();
    bind(file, partitions, precision)
}

fn bind(file: &[Field], partitions: &[Field], precision: &str) -> Result<Vec<Column>, Error> {
    let mut names = BTreeSet::new();
    let mut result = Vec::new();
    for (fields, precision, partition) in
        [(file, precision, false), (partitions, "MILLISECONDS", true)]
    {
        for field in fields {
            let name = field
                .name
                .as_deref()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("Missing Hive column name"))?
                .to_lowercase();
            if !names.insert(name.clone()) {
                return Err(invalid("Duplicate Hive column"));
            }
            let ty = field
                .hive_type
                .as_deref()
                .ok_or_else(|| invalid("Missing Hive column type"))?;
            let Some(kind) = primitive(ty, precision)? else {
                if partition {
                    return Err(Error::new(
                        Kind::Unsupported,
                        "Unsupported Hive partition column type",
                    )
                    .with_public_failure_detail());
                }
                continue;
            };
            result.push(Column {
                name,
                kind,
                comment: field.comment.clone(),
            });
        }
    }
    Ok(result)
}

impl Column {
    pub fn typed(
        &self,
        creation: &mut Creation<'_>,
    ) -> Result<(DataType, FunctionValueType), Compile<Error>> {
        let invalid_type = || invalid("Invalid Hive value layout");
        let ty = match &self.kind {
            ValueKind::Scalar(t) => t.clone(),
            ValueKind::Temporal(t) => t.carrier(),
            kind => kind
                .ordinary_byte_execution_layout()
                .ok_or_else(invalid_type)?,
        };
        creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| invalid_type())?)?;
        let value = ValueTypeRef::try_new(self.kind.clone(), true, creation.storage())
            .map_err(|_| invalid_type())?;
        let layout = ValueLayout::try_new(&ty, creation.storage()).map_err(|_| invalid_type())?;
        let binding =
            FunctionValueType::try_from_value(value, layout).map_err(|_| invalid_type())?;
        Ok((ty, binding))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn field(name: &str, ty: &str) -> Field {
        Field {
            name: Some(name.into()),
            hive_type: Some(ty.into()),
            comment: None,
        }
    }
    #[test]
    fn partition_time_is_independent_of_data_precision() {
        for (unit, digits) in [("MILLISECONDS", 3), ("MICROSECONDS", 6), ("NANOSECONDS", 9)] {
            let columns = bind(
                &[field("Ref", "bigint"), field("created", "timestamp")],
                &[field("ds", "timestamp")],
                unit,
            )
            .unwrap();
            assert_eq!(
                columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                ["ref", "created", "ds"]
            );
            let timestamp = |n| {
                ValueKind::Temporal(TemporalType::Timestamp(TemporalPrecision::new(n).unwrap()))
            };
            assert_eq!(columns[1].kind, timestamp(digits));
            assert_eq!(columns[2].kind, timestamp(3));
        }
    }
    #[test]
    fn foreign_types_and_invalid_definitions_never_become_strings() {
        let bind = |file: &[Field], keys: &[Field]| bind(file, keys, "MILLISECONDS");
        assert!(
            bind(
                &[field("gone", "void"), field("kept", "decimal(38,2)")],
                &[]
            )
            .unwrap()
            .len()
                == 1
        );
        assert!(bind(&[], &[field("bad", "void")]).is_err());
        assert!(bind(&[field("day", "int")], &[field("DAY", "date")]).is_err());
        for ty in [
            "varchar(65536)",
            "decimal(2,3)",
            "char(0)",
            "decimal(39,0)",
            "stringjunk",
            "",
        ] {
            assert!(bind(&[field("bad", ty)], &[]).is_err(), "{ty}");
        }
    }
}
