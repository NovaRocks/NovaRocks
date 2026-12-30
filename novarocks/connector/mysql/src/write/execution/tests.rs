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
    config::tests::{column, parse},
    discovery::Binding,
};
use novarocks_connector_types::CatalogName;

fn recipe() -> Recipe {
    Recipe {
        schema: "db".into(),
        target: "live".into(),
        stage: "tmp".into(),
        id: "sink".into(),
        names: vec!["a".into(), "b`2".into()],
        columns: vec![Input::Plain, Input::Plain],
        mode: Destination::Staged,
        transactional: true,
        keyed: None,
        batch_size: 10,
        decimals: "MAP_TO_NUMBER".into(),
        rounding: "UNNECESSARY".into(),
        scale: 0,
        unsupported: "IGNORE".into(),
    }
}

#[test]
fn private_ctas_has_no_sink_column_and_only_direct_writes_publish_early() {
    let mut r = recipe();
    let insert = |r: &Recipe| r.commands(83).unwrap().remove(0);
    let stage = insert(&r);
    assert_eq!(
        stage.sql,
        "INSERT INTO `db`.`tmp` (`a`, `b``2`, `sink`) VALUES (?, ?, ?)"
    );
    assert_eq!(stage.sink_id, Some(83));
    assert_eq!(stage.visibility, Visibility::Private);
    r.mode = Destination::Rename;
    let rename = insert(&r);
    assert_eq!(
        rename.sql,
        "INSERT INTO `db`.`tmp` (`a`, `b``2`) VALUES (?, ?)"
    );
    assert_eq!(rename.sink_id, None);
    assert_eq!(rename.visibility, Visibility::Private);
    r.mode = Destination::Direct;
    let direct = insert(&r);
    assert_eq!(
        direct.sql,
        "INSERT INTO `db`.`live` (`a`, `b``2`) VALUES (?, ?)"
    );
    assert_eq!(direct.sink_id, None);
    assert_eq!(direct.visibility, Visibility::Transactional);
    r.transactional = false;
    assert_eq!(insert(&r).visibility, Visibility::Immediate);
}

#[test]
fn merge_preserves_clause_order_and_uses_old_keys_after_assignments() {
    let mut r = recipe();
    let cfg = parse(&[]).unwrap();
    let mut a = column("int", "int");
    a.name = r.names[0].clone();
    a.primary_key_ordinal = Some(2);
    let mut b = column("bigint", "bigint unsigned");
    b.name = r.names[1].clone();
    b.ordinal = 2;
    b.primary_key_ordinal = Some(1);
    let raw = [a, b];
    let catalog_name = CatalogName::parse("shop").unwrap();
    let source = Binding {
        key: LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
        },
        identity: ConnectorTableIdentity {
            catalog_name,
            namespace: r.schema.as_str().into(),
            table: r.target.as_str().into(),
        },
        remote: (r.schema.clone(), r.target.clone()),
        query: None,
        columns: raw
            .iter()
            .map(|c| c.bind(cfg.types, &cfg.forced, false).unwrap().unwrap())
            .collect(),
        raw: raw.into(),
        row_count: "$rows".into(),
        pushdown: Default::default(),
    };
    r.keyed = Some(Keyed {
        keys: source.primary_key().unwrap(),
        actions: vec![
            Action::Update(vec![1]),
            Action::Delete,
            Action::Update(vec![1, 0]),
            Action::Insert,
        ],
    });
    let commands = r.commands(19).unwrap();
    let predicate = "`b``2` = CAST(? AS UNSIGNED) AND `a` = CAST(? AS SIGNED)";
    assert_eq!(
        commands[0].sql,
        format!("UPDATE `db`.`live` SET `b``2` = ? WHERE {predicate}")
    );
    assert_eq!(commands[0].inputs, [1, 2, 3]);
    assert_eq!(
        commands[1].sql,
        format!("DELETE FROM `db`.`live` WHERE {predicate}")
    );
    assert_eq!(commands[1].inputs, [2, 3]);
    assert_eq!(
        commands[2].sql,
        format!("UPDATE `db`.`live` SET `b``2` = ?, `a` = ? WHERE {predicate}")
    );
    assert_eq!(commands[2].inputs, [1, 0, 2, 3]);
    for command in &commands[..3] {
        assert_eq!(command.visibility, Visibility::Transactional);
        assert_eq!(command.sink_id, None);
    }
    assert_eq!(commands[3].inputs, [0, 1]);
    assert_eq!(commands[3].sink_id, Some(19));
    assert_eq!(commands[3].visibility, Visibility::Private);
    r.mode = Destination::NoInsert;
    assert!(r.commands(19).is_err());
    r.keyed.as_mut().unwrap().actions.truncate(3);
    assert_eq!(r.commands(19).unwrap().len(), 3);
}
