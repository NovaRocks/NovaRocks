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

use super::*;
use crate::{
    Value,
    columns::BoundColumn,
    discovery::Binding,
    read::{Op, comparison, domain_bind, null_preserving},
};
use keyed_dml::{CommandChoice, CommandFilter, CommandValue, TableCommand};
use novarocks_connector_types::{Bound, Domain, relation::RelationPredicate};

impl Control {
    pub(super) fn source<'a>(&self, table: &'a ConnectorTableMetadata) -> Result<&'a Binding> {
        let facts = table.source_read_facts().ok_or_else(invalid)?;
        facts.validate_owner(&self.catalog.key)?;
        let source = facts.value::<Binding>(self.catalog.key.catalog_name.as_str())?;
        if source.query.is_some() || source.columns.iter().any(|c| c.original.is_view) {
            return Err(Error::new(
                Kind::Unsupported,
                "MySQL mutations require a base table",
            ));
        }
        Ok(source)
    }
}

fn assignment(column: &BoundColumn, value: CommandValue) -> Option<Value> {
    use CommandValue as V;
    use arrow_schema::DataType::*;
    if matches!(value, V::Null) {
        return Some(Value::NULL);
    }
    column.mapping.write_target()?;
    Some(match (&column.mapping.output, value) {
        (ValueKind::Scalar(Int8), V::Integer(n)) => Value::from(i8::try_from(n).ok()?),
        (ValueKind::Scalar(Int16), V::Integer(n)) => Value::from(i16::try_from(n).ok()?),
        (ValueKind::Scalar(Int32), V::Integer(n)) => Value::from(i32::try_from(n).ok()?),
        (ValueKind::Scalar(Int64), V::Integer(n)) => Value::Int(n),
        (ValueKind::Scalar(Boolean), V::Boolean(v)) => Value::Int(i64::from(v)),
        (ValueKind::Scalar(Decimal128(..) | Float32 | Float64), V::Integer(n)) => Value::Int(n),
        (ValueKind::Scalar(Decimal128(p, s)), V::Decimal(text)) => {
            let parts = text.trim_start_matches('-').split_once('.')?;
            if parts.1.len() > usize::try_from(*s).ok()?
                || parts.0.trim_start_matches('0').len() + usize::try_from(*s).ok()?
                    > usize::from(*p)
            {
                return None;
            }
            Value::from(text)
        }
        (ValueKind::String, V::Text(s)) => Value::from(s),
        (ValueKind::BoundedCharacter(ty), V::Text(s))
            if s.chars().count() <= ty.length() as usize =>
        {
            Value::from(s)
        }
        (ValueKind::Binary, V::Binary(v)) => Value::Bytes(v),
        _ => return None,
    })
}

fn term(column: &BoundColumn, domain: &Domain, params: &mut Vec<Value>) -> Option<String> {
    let name = quote(&column.original.name);
    if domain.null_allowed() && !null_preserving(column) {
        return None;
    }
    if domain.values().is_all() {
        return null_preserving(column).then(|| {
            if domain.null_allowed() {
                "TRUE".to_owned()
            } else {
                format!("{name} IS NOT NULL")
            }
        });
    }
    let mut alternatives = Vec::new();
    if domain.null_allowed() {
        alternatives.push(format!("{name} IS NULL"));
    }
    let mut render = |op: Op, symbol: &str, v: &novarocks_connector_types::ConnectorValue| {
        let bind = domain_bind(v)?;
        if comparison(column, op, &bind)? != RelationPredicate::Exact {
            return None;
        }
        let marker = MySql::placeholder(&bind);
        params.push(bind.into_value());
        Some(format!("{name} {symbol} {marker}"))
    };
    for range in domain.values().ranges() {
        if let (Bound::Inclusive(l), Bound::Inclusive(h)) = (range.low(), range.high())
            && l == h
        {
            alternatives.push(render(Op::Eq, "=", l)?);
            continue;
        }
        let mut bounds = Vec::new();
        match range.low() {
            Bound::Inclusive(v) => bounds.push(render(Op::Ge, ">=", v)?),
            Bound::Exclusive(v) => bounds.push(render(Op::Gt, ">", v)?),
            Bound::Unbounded => {}
        }
        match range.high() {
            Bound::Inclusive(v) => bounds.push(render(Op::Le, "<=", v)?),
            Bound::Exclusive(v) => bounds.push(render(Op::Lt, "<", v)?),
            Bound::Unbounded => {}
        }
        if bounds.is_empty() {
            return None;
        }
        alternatives.push(bounds.join(" AND "));
    }
    (!alternatives.is_empty()).then(|| format!("({})", alternatives.join(" OR ")))
}

fn render(
    remote: &(String, String),
    columns: &[BoundColumn],
    command: TableCommand,
) -> Option<(String, Vec<Value>)> {
    let table = table(&remote.0, &remote.1);
    let column = |name: &str| {
        columns
            .iter()
            .find(|c| c.original.output_name(false) == name)
    };
    let mut params = Vec::new();
    let (mut sql, CommandFilter(filter)) = match command {
        TableCommand::Truncate => return Some((format!("TRUNCATE TABLE {table}"), params)),
        TableCommand::Delete(filter) => (format!("DELETE FROM {table}"), filter),
        TableCommand::Update(values, filter) => {
            let mut sets = Vec::new();
            for (name, value) in values {
                let col = column(&name)?;
                params.push(assignment(col, value)?);
                sets.push(format!("{} = ?", quote(&col.original.name)));
            }
            if sets.is_empty() {
                return None;
            }
            (format!("UPDATE {table} SET {}", sets.join(", ")), filter)
        }
    };
    if !filter.is_empty() {
        let terms = filter
            .into_iter()
            .map(|(name, domain)| term(column(&name)?, &domain, &mut params))
            .collect::<Option<Vec<_>>>()?;
        sql.push_str(" WHERE ");
        sql.push_str(&terms.join(" AND "));
    }
    Some((sql, params))
}

impl keyed_dml::ConnectorKeyedDml for Control {
    fn command<'a>(
        &'a self,
        metadata: &'a ConnectorTableMetadata,
        command: TableCommand,
        context: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<CommandChoice>> {
        Box::pin(async move {
            let source = self.source(metadata)?;
            let truncate = matches!(command, TableCommand::Truncate);
            let Some((sql, values)) = render(&source.remote, &source.columns, command) else {
                return Ok(CommandChoice::RowLevel);
            };
            let (schema, target) = source.remote.clone();
            let transactional = truncate
                || Stage::new(schema, target, Vec::new(), &[])
                    .transactional(&self.catalog, context)
                    .await?;
            let kind = stage::Command::Import { transactional };
            let count = stage::send(&self.catalog, &sql, values, context, None, kind)
                .await
                .map_err(|error| {
                    if kind.uncertain(&error) {
                        let cause = remote(error);
                        Error::new(
                            cause.kind(),
                            format!("{cause}. MySQL change may have taken effect, do not retry"),
                        )
                    } else {
                        remote(error)
                    }
                })?;
            Ok(if truncate {
                CommandChoice::NoCount
            } else {
                CommandChoice::Counted(count)
            })
        })
    }
    fn prepare_keyed(
        &self,
        request: ConnectorRowMutationPreparationRequest,
        table: &ConnectorTableMetadata,
        changes: &[keyed_dml::KeyedChange],
    ) -> Result<ConnectorRowMutationPreparationOutcome> {
        self.sign(request, table, changes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::{column, parse};
    use novarocks_connector_types::{ConnectorValue, ConnectorValueType};

    fn columns() -> Vec<BoundColumn> {
        let config = parse(&[]).unwrap();
        let mut code = column("varchar", "varchar(32)");
        code.characters = Some(32);
        code.bytes = Some(128);
        code.name = "code".into();
        code.ordinal = 2;
        code.collation = Some("utf8mb4_general_ci".into());
        [column("int", "int"), code]
            .into_iter()
            .map(|c| {
                c.bind(config.types, &config.forced, false)
                    .unwrap()
                    .unwrap()
            })
            .collect()
    }

    #[test]
    fn binds_assignments_before_the_complete_filter() {
        let command = TableCommand::Update(
            vec![
                ("code".into(), CommandValue::Null),
                ("x".into(), CommandValue::Integer(19)),
            ],
            CommandFilter(vec![
                (
                    "x".into(),
                    Domain::single_value(ConnectorValue::Integer(7)).unwrap(),
                ),
                ("code".into(), Domain::not_null(ConnectorValueType::Varchar)),
            ]),
        );
        let (sql, values) = render(&("s".into(), "t".into()), &columns(), command).unwrap();
        assert_eq!(
            sql,
            "UPDATE `s`.`t` SET `code` = ?, `x` = ? WHERE (`x` = ?) AND `code` IS NOT NULL"
        );
        assert_eq!(values, vec![Value::NULL, Value::Int(19), Value::Int(7)]);
    }

    #[test]
    fn constant_assignment_respects_character_length_without_a_locator() {
        let cols = columns();
        let assign = |s: &str| assignment(&cols[1], CommandValue::Text(s.into()));
        let full = "店".repeat(32);
        assert_eq!(assign(&full), Some(Value::from(full.clone())));
        assert!(assign(&(full + "x")).is_none());
    }

    #[test]
    fn text_pruning_never_authorizes_a_partial_delete() {
        let command = TableCommand::Delete(CommandFilter(vec![
            (
                "x".into(),
                Domain::single_value(ConnectorValue::Integer(7)).unwrap(),
            ),
            (
                "code".into(),
                Domain::single_value(ConnectorValue::Varchar(Arc::from("A "))).unwrap(),
            ),
        ]));
        assert!(render(&("s".into(), "t".into()), &columns(), command).is_none());
    }
}
