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
use crate::{Failure, Value};
use ConnectorMutationFailure as Problem;
use ExternalMutationFinalization::{self as Cleanup, Complete, Failed};
use std::collections::BTreeSet;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Stage {
    pub schema: String,
    pub target: String,
    pub temp: String,
    pub rename: bool,
    pub id: String,
    pub columns: Vec<String>,
}
pub(super) enum Imported {
    Applied(u64, Cleanup),
    Refused(Problem, Cleanup),
    Unknown(Problem, ExternalMutationEvidence),
}

fn new_name(prefix: &str) -> String {
    format!("nr_{prefix}_{}", uuid::Uuid::now_v7().simple())
}
pub(super) fn unknown(f: &Failure) -> bool {
    matches!(
        f,
        Failure::OutcomeUnknown | Failure::UnexpectedCommandResult
    )
}
fn problem(phase: &str, err: Failure) -> Problem {
    let e = remote(err);
    Problem::from_connector(Error::new(e.kind(), format!("MySQL {phase}: {e}")))
}
#[derive(Clone, Copy)]
pub(super) enum Command {
    Stage,
    Import { transactional: bool },
    Cleanup,
}
impl Command {
    pub(super) fn uncertain(self, e: &Failure) -> bool {
        unknown(e)
            || (matches!(
                self,
                Self::Import {
                    transactional: false
                }
            ) && matches!(
                e,
                Failure::Rejected {
                    stage: crate::Stage::Execute,
                    ..
                }
            ))
    }
}
pub(super) async fn send(
    c: &Catalog,
    sql: &str,
    values: Vec<Value>,
    ctx: &ConnectorRequestContext,
    sent: Option<&std::sync::atomic::AtomicBool>,
    kind: Command,
) -> std::result::Result<u64, Failure> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let cleanup = matches!(kind, Command::Cleanup);
    let local = AtomicBool::new(false);
    let sent = sent.unwrap_or(&local);
    let control = ctx.original_operation_control();
    let progress = if cleanup {
        None
    } else {
        control
            .check_active()
            .map_err(|_| Failure::NotExecuted(crate::Stage::Connect))?;
        Some(
            ctx.open_publication()
                .map_err(|_| Failure::NotExecuted(crate::Stage::Execute))?,
        )
    };
    let run = async {
        let endpoint = c
            .config
            .endpoint_for(ctx.login_override(&c.handle))
            .map_err(|_| Failure::NotExecuted(crate::Stage::Connect))?;
        let connection = if c.config.timeout.is_zero() {
            endpoint.write().await
        } else {
            tokio::time::timeout(c.config.timeout, endpoint.write())
                .await
                .map_err(|_| Failure::NotExecuted(crate::Stage::Connect))?
        }?;

        if !cleanup {
            control
                .check_active()
                .map_err(|_| Failure::NotExecuted(crate::Stage::Execute))?;
        }
        connection
            .send_command(sql, values, Some(sent), progress.as_ref())
            .await
    };
    let deadline = async {
        loop {
            let at = control.deadline();
            tokio::select! {
              _=control.deadline_shortened_since(at)=>continue,
              _=tokio::time::sleep_until(at.into())=>break,
            }
        }
    };
    // Preserve late CREATE acknowledgements so cancellation cannot orphan
    // a known destination. Cleanup ignores the cancelled work token.
    tokio::pin!(run);
    tokio::pin!(deadline);
    let mut cancelled = cleanup;
    let result = loop {
        tokio::select! {
            biased;
            result=&mut run=>break result,
            _=&mut deadline=>break Err(if sent.load(Ordering::Acquire){Failure::OutcomeUnknown}else{Failure::NotExecuted(crate::Stage::Execute)}),
            _=ctx.stop().stopped(), if !cancelled=>{
                if !sent.load(Ordering::Acquire){break Err(Failure::NotExecuted(crate::Stage::Execute))}
                cancelled=true;
            }
        }
    };
    if let (Err(e), Some(p)) = (&result, progress.as_ref()) {
        p.observe(
            Some(if kind.uncertain(e) {
                LakePublicationDisposition::CommitUnknown
            } else {
                LakePublicationDisposition::KnownUncommitted
            }),
            false,
            true,
        );
    }
    result
}
pub(crate) async fn create(
    c: &Catalog,
    ctx: &ConnectorRequestContext,
    sql: &str,
) -> std::result::Result<(), Failure> {
    let outcome = send(c, sql, vec![], ctx, None, Command::Stage).await;
    c.invalidate(ctx);
    outcome.map(|_| ())
}
pub(super) fn evidence(
    c: &Control,
    id: ConnectorMutationOperationId,
    phase: &str,
    table: &str,
) -> Result<ExternalMutationEvidence> {
    ExternalMutationEvidence::try_new(
        1,
        c.descriptor.clone(),
        c.catalog.key.incarnation,
        id,
        phase,
        table.to_owned().into(),
    )
}

impl Stage {
    pub fn new(schema: String, target: String, columns: Vec<String>, all: &[String]) -> Self {
        let mut id = String::from("nr_sink_id");
        while all.iter().any(|n| n.eq_ignore_ascii_case(&id)) {
            id.push('_')
        }
        Self {
            schema,
            target,
            temp: new_name("stage"),
            rename: false,
            id,
            columns,
        }
    }
    fn name(&self, n: &str) -> String {
        table(&self.schema, n)
    }
    pub(super) fn created_name(&self) -> &str {
        if self.rename {
            &self.temp
        } else {
            &self.target
        }
    }
    pub(super) fn rename_sql(&self) -> String {
        format!(
            "RENAME TABLE {} TO {}",
            self.name(&self.temp),
            self.name(&self.target)
        )
    }
    pub fn encode(&self) -> Result<bytes::Bytes> {
        serde_json::to_vec(self)
            .map(Into::into)
            .map_err(|_| invalid())
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(|_| invalid())
    }
    fn copy_sql(&self, mode: &str) -> String {
        let target = self.name(&self.target);
        let temp = self.name(&self.temp);
        if mode.eq_ignore_ascii_case("OFF") {
            format!("CREATE TABLE {temp} AS SELECT * FROM {target} WHERE 0 = 1")
        } else {
            format!("CREATE TABLE {temp} LIKE {target}")
        }
    }
    pub async fn copy(&self, c: &Catalog, ctx: &ConnectorRequestContext) -> Result<()> {
        let lookup = c.operation(ctx).await?;
        let mut mode = None;
        lookup
            .query("SELECT @@GLOBAL.gtid_mode", vec![], |row| {
                mode = Some(
                    row.get_opt::<String, _>(0)
                        .ok_or_else(invalid)?
                        .map_err(|_| invalid())?,
                );
                Ok(())
            })
            .await?;
        create(c, ctx, &self.copy_sql(mode.as_deref().ok_or_else(invalid)?))
            .await
            .map_err(|e| {
                tracing::warn!(stage=%self.temp, error=%e,"MySQL staging creation failed");
                remote(e)
            })?;
        let add = format!(
            "ALTER TABLE {} ADD COLUMN {} BIGINT",
            self.name(&self.temp),
            quote(&self.id)
        );
        if let Err(e) = create(c, ctx, &add).await {
            let cleanup = self.cleanup(c, ctx, None, false).await;
            return Err(Error::new(
                remote(e).kind(),
                format!("MySQL staging identifier failed, cleanup {cleanup:?}"),
            ));
        }
        Ok(())
    }
    fn import_sql(&self, ids: &str) -> String {
        let names = self
            .columns
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(", ");
        let id = quote(&self.id);
        format!(
            "INSERT INTO {} ({names}) SELECT {names} FROM {} s WHERE EXISTS (SELECT 1 FROM {} a WHERE a.{id} = s.{id})",
            self.name(&self.target),
            self.name(&self.temp),
            self.name(ids)
        )
    }
    pub async fn cleanup(
        &self,
        c: &Catalog,
        ctx: &ConnectorRequestContext,
        ids: Option<&str>,
        target: bool,
    ) -> Cleanup {
        let mut errors = Vec::new();
        for object in ids
            .into_iter()
            .chain([self.temp.as_str()])
            .chain(target.then_some(self.target.as_str()))
        {
            if let Err(e) = Self::drop_one(c, ctx, &self.name(object)).await {
                errors.push(e)
            }
        }
        if errors.is_empty() {
            Complete
        } else {
            Failed(Problem::new(
                ConnectorMutationFailureKind::Unavailable,
                errors.join(", "),
            ))
        }
    }
    pub async fn drop_one(
        c: &Catalog,
        ctx: &ConnectorRequestContext,
        object: &str,
    ) -> std::result::Result<(), String> {
        let result = send(
            c,
            &format!("DROP TABLE {object}"),
            vec![],
            ctx,
            None,
            Command::Cleanup,
        )
        .await;
        c.invalidate(ctx);
        tracing::info!(object, outcome=?result,"MySQL cleanup");
        result
            .map(|_| ())
            .map_err(|e| format!("DROP {object}: {e}"))
    }
    pub(super) async fn transactional(
        &self,
        c: &Catalog,
        ctx: &ConnectorRequestContext,
    ) -> Result<bool> {
        let lookup = c.operation(ctx).await?;
        let mut transactional = false;
        lookup.query("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=CAST(? AS BINARY) AND TABLE_NAME=CAST(? AS BINARY)",vec![Value::from(self.schema.clone()),Value::from(self.target.clone())],|row|{
         transactional=row.get_opt::<String,_>(0).and_then(|v|v.ok()).is_some_and(|e|e.eq_ignore_ascii_case("InnoDB"));
         Ok(())
     }).await?;
        Ok(transactional)
    }
    pub async fn publish(
        &self,
        ctl: &Control,
        ctx: &ConnectorRequestContext,
        id: ConnectorMutationOperationId,
        ids: &BTreeSet<i64>,
        sent: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<Imported> {
        let ctas = sent.is_some();
        let c = &ctl.catalog;
        let helper = new_name("sinks");
        let sql = format!(
            "CREATE TABLE {} ({} BIGINT NOT NULL PRIMARY KEY)",
            self.name(&helper),
            quote(&self.id)
        );
        if let Err(e) = create(c, ctx, &sql).await {
            tracing::warn!(table=%helper,error=%e,"MySQL sink selection table creation failed");
            return Ok(Imported::Refused(
                problem("sink selection", e),
                self.cleanup(c, ctx, None, ctas).await,
            ));
        }
        let drop_ids = Some(helper.as_str());
        let prefix = format!("INSERT INTO {} VALUES ", self.name(&helper));
        let entries = ids.iter().copied().collect::<Vec<_>>();
        // COM_STMT_PREPARE returns a two-byte parameter count.
        for chunk in entries.chunks(u16::MAX as usize) {
            let sql = format!("{prefix}{}", vec!["(?)"; chunk.len()].join(","));
            if let Err(e) = send(
                c,
                &sql,
                chunk.iter().copied().map(Value::Int).collect(),
                ctx,
                None,
                Command::Stage,
            )
            .await
            {
                return Ok(Imported::Refused(
                    problem("sink IDs", e),
                    self.cleanup(c, ctx, drop_ids, ctas).await,
                ));
            }
        }
        let transactional = match self.transactional(c, ctx).await {
            Ok(value) => value,
            Err(e) => {
                return Ok(Imported::Refused(
                    Problem::from_connector(e),
                    self.cleanup(c, ctx, drop_ids, ctas).await,
                ));
            }
        };
        let kind = Command::Import { transactional };
        let imported = send(c, &self.import_sql(&helper), vec![], ctx, sent, kind).await;
        match imported {
            Ok(rows) => Ok(Imported::Applied(
                rows,
                self.cleanup(c, ctx, drop_ids, false).await,
            )),
            Err(e) if kind.uncertain(&e) => {
                let cleanup = self.cleanup(c, ctx, drop_ids, false).await;
                tracing::warn!(target=%self.target,?cleanup,"MySQL import effect is unknown");
                Ok(Imported::Unknown(
                    problem("import", e),
                    evidence(
                        ctl,
                        id,
                        if ctas {
                            "staged-create-publish"
                        } else {
                            "mysql-import"
                        },
                        &self.name(&self.target),
                    )?,
                ))
            }
            Err(e) => Ok(Imported::Refused(
                problem("import", e),
                self.cleanup(c, ctx, drop_ids, ctas).await,
            )),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_ctas_preserves_its_publication_mode_and_names() {
        let mut stage = Stage::new("db".into(), "a`b".into(), vec!["x".into()], &[]);
        assert_eq!(stage.created_name(), "a`b");
        stage.rename = true;
        let decoded = Stage::decode(&stage.encode().unwrap()).unwrap();
        assert_eq!(decoded.created_name(), stage.temp);
        assert_eq!(
            decoded.rename_sql(),
            format!("RENAME TABLE `db`.`{}` TO `db`.`a``b`", stage.temp)
        );
    }
    #[test]
    fn only_confirmed_transactional_rejection_allows_import_compensation() {
        let rejection = Failure::Rejected {
            stage: crate::Stage::Execute,
            code: 1062,
            state: "23000".into(),
        };
        for transactional in [true, false] {
            let command = Command::Import { transactional };
            assert_eq!(command.uncertain(&rejection), !transactional);
            assert!(command.uncertain(&Failure::OutcomeUnknown));
            assert!(!command.uncertain(&Failure::NotExecuted(crate::Stage::Prepare)));
        }
    }
    #[test]
    fn stage_keeps_omitted_columns_out_of_both_lists() {
        let s = Stage::new(
            "db".into(),
            "t".into(),
            vec!["x".into()],
            &["x".into(), "note".into(), "NR_SINK_ID".into()],
        );
        assert_eq!(s.id, "nr_sink_id_");
        assert!(
            s.copy_sql("OFF")
                .ends_with("AS SELECT * FROM `db`.`t` WHERE 0 = 1")
        );
        assert!(s.copy_sql("ON_PERMISSIVE").ends_with("LIKE `db`.`t`"));
        let sql = s.import_sql("ids");
        assert!(sql.contains("(`x`) SELECT `x` FROM"));
        assert!(sql.contains("WHERE EXISTS"));
        assert!(!sql.contains("note"));
    }
}
