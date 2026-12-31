// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0481 (docs/adr/ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)
//! HMS catalog selection and partition identity are independent of SQL types.

/// Trino 484 ThriftHiveMetastoreClient.prependCatalogToDbName. An absent
/// database is a pattern for all databases, distinct from an empty name.
pub(crate) fn database(catalog: Option<&str>, name: Option<&str>) -> String {
    match (catalog, name) {
        (None, Some(name)) => name.to_owned(),
        (None, None) => unreachable!("default listing uses get_all_databases"),
        (Some(catalog), Some("")) => format!("@{catalog}#!"),
        (Some(catalog), name) => format!("@{catalog}#{}", name.unwrap_or_default()),
    }
}

/// Split before unescaping. A slash or equals sign in a value is data.
/// Like Hive FileUtils, each valid %XX represents a character, not a UTF-8
/// octet in a URL. Invalid percent sequences and plus signs remain literal.
pub fn partition_values(name: &str) -> Option<Vec<String>> {
    name.split('/')
        .map(|pair| {
            let (_, value) = pair.split_once('=')?;
            let mut chars = value.chars();
            let mut out = String::with_capacity(value.len());
            while let Some(character) = chars.next() {
                if character == '%' {
                    let mut digits = chars.clone();
                    if let Some(high) = digits.next().and_then(|c| c.to_digit(16))
                        && let Some(low) = digits.next().and_then(|c| c.to_digit(16))
                    {
                        out.push(char::from((high * 16 + low) as u8));
                        chars = digits;
                        continue;
                    }
                }
                out.push(character);
            }
            Some(out)
        })
        .collect()
}
