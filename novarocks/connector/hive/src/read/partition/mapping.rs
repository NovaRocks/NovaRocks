// SPDX-License-Identifier: Apache-2.0

//! Partition metadata describes the type to read, never a new file ordinal.
//! Only differences used by this scan belong in the split.
use super::*;
use novarocks_hive_metastore::Field;

pub(super) fn sources(
    columns: &[FieldRead],
    fields: &[Field],
    by_name: bool,
) -> Result<BTreeMap<usize, Scalar>, Error> {
    let mut index = BTreeMap::new();
    if by_name {
        let names = columns
            .iter()
            .filter(|c| matches!(c.ty, PhysicalType::File(_)))
            .map(|c| c.name.as_str())
            .collect::<BTreeSet<_>>();
        for field in fields {
            let name = field
                .name
                .as_ref()
                .ok_or_else(|| bad_metadata("Missing Hive partition column name"))?
                .to_lowercase();
            if names.contains(name.as_str()) && index.insert(name, field).is_some() {
                return Err(bad_metadata("Duplicate Hive partition column"));
            }
        }
    }
    let mut sources = BTreeMap::new();
    for column in columns {
        let PhysicalType::File(target) = column.ty else {
            continue;
        };
        let field = if by_name {
            index.get(&column.name).copied()
        } else {
            fields.get(column.ordinal)
        };
        let Some(field) = field else { continue };
        let raw = field
            .hive_type
            .as_deref()
            .ok_or_else(|| bad_metadata("Missing Hive partition column type"))?;
        // A timestamp read for a date or text coercer uses TIMESTAMP_NANOS.
        let precision = match target {
            Scalar::Timestamp(3) => "MILLISECONDS",
            Scalar::Timestamp(6) => "MICROSECONDS",
            _ => "NANOSECONDS",
        };
        let Some(source) = Scalar::parse(raw, precision)? else {
            return Err(Error::hive_partition_schema_mismatch());
        };
        if source != target {
            if !allowed(source, target) {
                return Err(Error::hive_partition_schema_mismatch());
            }
            sources.insert(column.ordinal, source);
        }
    }
    Ok(sources)
}

// Trino 484 HiveCoercionPolicy. Called only for different types.
fn allowed(source: Scalar, target: Scalar) -> bool {
    use Scalar::*;
    matches!(
        (source, target),
        (_, String | Varchar(_))
            | (
                String | Varchar(_),
                Char(_)
                    | Boolean
                    | Tinyint
                    | Smallint
                    | Integer
                    | Bigint
                    | Float
                    | Double
                    | Date
                    | Timestamp(_)
            )
            | (Char(_), Char(_))
            | (Timestamp(_), Date)
            | (Tinyint, Smallint | Integer | Bigint)
            | (Smallint, Integer | Bigint)
            | (Integer, Bigint)
            | (
                Tinyint | Smallint | Integer | Bigint | Float,
                Double | Decimal(..)
            )
            | (Double, Float | Decimal(..))
            | (
                Decimal(..),
                Float | Double | Tinyint | Smallint | Integer | Bigint | Decimal(..)
            )
    )
}

#[cfg(test)]
mod tests;
