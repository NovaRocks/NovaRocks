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
use novarocks_connector_types::{
    CatalogName, ConnectorColumnDefinition as Column, ConnectorColumnPath,
    ConnectorColumnPosition as Position, ConnectorDataType as Data, ConnectorNamespaceIdentity,
    ConnectorSchemaChange as Change,
};
use novarocks_scalar_types::{CharacterKind, CharacterType, TemporalPrecision, TemporalType};

fn column(name: &str, data_type: Data, nullable: bool) -> Column {
    Column {
        name: name.into(),
        comment: None,
        data_type,
        nullable,
        default: None,
    }
}

#[test]
fn mysql_ddl_keeps_key_order_and_escapes_remote_names_and_comments() {
    let columns = [
        column("part", Data::Int, false),
        column("order`id", Data::BigInt, false),
        column(
            "amount",
            Data::Decimal {
                precision: 15,
                scale: 3,
            },
            true,
        ),
    ];
    let key = |a: &str, b: &str| {
        [(
            Arc::from("primary_key"),
            DdlPropertyValue::ArrayVarchar(vec![Some(a.into()), Some(b.into())]),
        )]
    };
    assert_eq!(
        create_table_sql(
            "s",
            "t`s",
            &columns,
            &key("order`id", "part"),
            Some(r"x'\y")
        )
        .unwrap(),
        r"CREATE TABLE `s`.`t``s` (`part` INTEGER NOT NULL, `order``id` BIGINT NOT NULL, `amount` DECIMAL(15,3) NULL, PRIMARY KEY (`order``id`, `part`)) COMMENT 'x''\\y'"
    );
    assert!(create_table_sql("s", "t", &columns, &key("amount", "part"), None).is_err());
    assert!(create_table_sql("s", "t", &columns, &key("part", "missing"), None).is_err());
}

#[test]
fn mysql_ddl_rejects_comments_from_copied_columns() {
    let mut copied = column("source", Data::Int, true);
    copied.comment = Some("copied".into());
    assert!(create_table_sql("s", "t", &[copied], &[], None).is_err());
}

#[test]
fn mysql_ddl_preserves_remote_type_and_text_size_boundaries() {
    let varchar = |length| {
        Data::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, length).unwrap())
    };
    let p = TemporalPrecision::new(9).unwrap();
    for (data, expected) in [
        (varchar(255), "TINYTEXT"),
        (varchar(256), "TEXT"),
        (varchar(65_535), "TEXT"),
        (varchar(65_536), "MEDIUMTEXT"),
        (varchar(16_777_215), "MEDIUMTEXT"),
        (varchar(16_777_216), "LONGTEXT"),
        (Data::String, "LONGTEXT"),
        (Data::Binary, "MEDIUMBLOB"),
        (Data::Json, "JSON"),
        (Data::Float, "FLOAT"),
        (Data::Temporal(TemporalType::Time(p)), "TIME(6)"),
        (Data::Temporal(TemporalType::Timestamp(p)), "DATETIME(6)"),
        (
            Data::Temporal(TemporalType::TimestampWithTimeZone(p)),
            "TIMESTAMP(6)",
        ),
    ] {
        let sql = create_table_sql("shop", "t", &[column("x", data, true)], &[], None).unwrap();
        assert!(sql.contains(&format!("`x` {expected} NULL")), "{sql}");
    }
    assert!(
        create_table_sql(
            "s",
            "t",
            &[column(
                "x",
                Data::Decimal {
                    precision: 38,
                    scale: 31
                },
                false
            )],
            &[],
            None
        )
        .is_err()
    );
}

#[test]
fn mysql_ddl_projects_first_and_after_and_refuses_nullability_changes() {
    let add = |position| Change::AddColumn {
        parent: ConnectorColumnPath { segments: vec![] },
        column: column("n", Data::Int, false),
        position,
    };
    for (position, suffix) in [
        (Position::Default, ""),
        (Position::First, " FIRST"),
        (
            Position::After {
                column: "key".into(),
            },
            " AFTER `key`",
        ),
    ] {
        assert_eq!(
            sql::alter_sql("`t`", &[add(position)]).unwrap(),
            format!("ALTER TABLE `t` ADD COLUMN `n` INTEGER NOT NULL{suffix}")
        );
    }
    let path = ConnectorColumnPath {
        segments: vec!["n".into()],
    };
    assert!(
        sql::alter_sql(
            "`t`",
            &[Change::SetColumnNullability {
                path,
                nullable: true
            }]
        )
        .is_err()
    );
}

#[test]
fn mysql_ddl_drop_missing_and_cascade_are_independent() {
    for cascade in [false, true] {
        for policy in [DropPolicy::FailIfMissing, DropPolicy::NoOpIfMissing] {
            let op = Op::DropNamespace {
                namespace: ConnectorNamespaceIdentity {
                    catalog_name: CatalogName::parse("mysql").unwrap(),
                    namespace: "shop".into(),
                },
                cascade,
                policy,
            };
            assert_eq!(no_op(&op, 1008), policy == DropPolicy::NoOpIfMissing);
            assert!(!no_op(&op, 1044));
        }
    }
}
