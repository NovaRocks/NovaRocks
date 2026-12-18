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

use anyhow::Result;
use novarocks_connector_types::{
    ConnectorControlRuntimeId, ConnectorInstanceId, ConnectorProviderBindingKey,
    ConnectorProviderId, ProviderBindingEpoch,
};
use novarocks_iceberg::catalog_config::parse_catalog_configuration;
use novarocks_query::sql::session::registry::{
    CatalogPropertyIdentity, PropertyDeclaration, SessionPropertyBaseline,
    SessionPropertyDefaultSource as Source, SessionPropertySupport as Support,
};
use novarocks_server_application::provider_manifest::ServerProviderManifest;
use std::fmt::Write;

fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

fn properties<'a>(
    output: &mut String,
    title: &str,
    properties: impl Iterator<Item = &'a PropertyDeclaration>,
) -> Result<()> {
    writeln!(output, "\n## {title}\n")?;
    writeln!(
        output,
        "| 属性 | 类型 | 支持情况 | 公开基准值 | 来源 | 说明 |"
    )?;
    writeln!(output, "|---|---|---|---|---|---|")?;
    let mut rows: Vec<_> = properties.filter(|p| !p.hidden()).collect();
    rows.sort_by_key(|p| p.name());
    for p in rows {
        let support = match p.support() {
            Support::Applied => "生效",
            Support::AcceptedWithoutExecutionEffect => "无执行效果",
            Support::Restricted => "受限",
            Support::Unsupported => "不支持",
        };
        let source = match p.default_source() {
            Source::Product => "内置".to_owned(),
            Source::Deployment(key) => format!("部署 `{key}`"),
            Source::ExecutionNode(key) => format!("执行节点 `{key}`"),
        };
        let value = match p.default_value() {
            Some(v) => {
                let rendered = v.render()?;
                if rendered.is_empty() {
                    "空字符串".into()
                } else {
                    format!("`{}`", cell(&rendered))
                }
            }
            None => "—".to_owned(),
        };
        writeln!(
            output,
            "| `{}` | {} | {support} | {value} | {source} | {} |",
            p.name(),
            p.value_type().sql_name(),
            cell(p.description())
        )?;
    }
    Ok(())
}

fn session() -> Result<String> {
    let registry = ServerProviderManifest::seal()?
        .compose_configured_session_property_registry(SessionPropertyBaseline::trino_defaults()?)?;
    // Bind a synthetic catalog locally. The configuration parser performs no network I/O.
    let instance_id = ConnectorInstanceId::parse("lake")?;
    let identity = CatalogPropertyIdentity {
        source_entry_id: "00000000-0000-0000-0000-000000000001".parse()?,
        control_runtime_id: ConnectorControlRuntimeId::from_bytes([1; 16]),
        binding_key: ConnectorProviderBindingKey {
            instance_id: instance_id.clone(),
            incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
        },
        instance_id,
        provider_id: ConnectorProviderId::parse(novarocks_iceberg::PROVIDER_ID)?,
        generation: 1,
    };
    let defaults = parse_catalog_configuration(
        "lake",
        &[
            ("iceberg.catalog.type".into(), "rest".into()),
            ("uri".into(), "http://rest.invalid".into()),
        ],
    )
    .map_err(anyhow::Error::msg)?
    .session_defaults();
    let iceberg = registry.bind_catalog_with_defaults("lake", identity, &defaults)?;
    let mut output = String::from(
        "# Session 属性索引\n\n[配置说明](README.md) · 由 `tools/ci/docs-reference.sh write` 生成。\n\n\
         公开基准值来自默认配置。部署和执行节点可以决定实际默认值，— 表示没有可公开的固定值。\
         不列隐藏属性或用户会话覆盖。Iceberg 属性需加实际 Catalog 名，例如 `lake.incremental_refresh_enabled`。\n",
    );
    properties(&mut output, "系统", registry.system_declarations())?;
    properties(&mut output, "Iceberg", iceberg.declarations())?;
    Ok(output)
}

fn functions() -> Result<String> {
    use novarocks_functions::FunctionKind;
    use novarocks_server_application::{
        composition::compose_process_function_set, static_plan::ServerStaticPlan,
    };

    let installed = compose_process_function_set()?;
    let plan = ServerStaticPlan::compose(&installed, &ServerProviderManifest::seal()?)?;
    let catalog = plan
        .coordinator_required_constant_interpreter()
        .sealed_functions();
    let mut rows: Vec<_> = catalog
        .public_function_overloads()
        .map(|entry| {
            let kind = match entry.kind {
                FunctionKind::Scalar => "scalar",
                FunctionKind::Aggregate => "aggregate",
                FunctionKind::Window => "window",
                FunctionKind::Table => "table",
            };
            (entry.name, kind, entry.argument_types, entry.return_type)
        })
        .collect();
    rows.sort_unstable();
    let mut output = String::from(
        "# 公开函数签名\n\n[函数用法](README.md) · 由 `tools/ci/docs-reference.sh write` 生成。\n\n\
         按名称查找，或用 `SHOW FUNCTIONS` 核对当前服务。参数中的 `T` 表示类型变量，— 表示参数列表为空。\
         `count` 的空参数形式在 SQL 中写成 `count(*)`。\n",
    );
    let mut previous = None;
    for (name, kind, args, result) in rows {
        let letter = name
            .chars()
            .next()
            .expect("function name")
            .to_ascii_uppercase();
        if previous != Some(letter) {
            writeln!(
                output,
                "\n## {letter}\n\n| 名称 | 类别 | 参数类型 | 返回类型 |\n|---|---|---|---|"
            )?;
            previous = Some(letter);
        }
        let args = if args.is_empty() {
            "—".into()
        } else {
            format!("`{}`", cell(args))
        };
        writeln!(
            output,
            "| `{}` | {kind} | {args} | `{}` |",
            cell(name),
            cell(result)
        )?;
    }
    Ok(output)
}

fn main() -> Result<()> {
    match std::env::args().nth(1).as_deref() {
        Some("session") => print!("{}", session()?),
        Some("functions") => print!("{}", functions()?),
        _ => anyhow::bail!("Usage: documentation <session|functions>"),
    }
    Ok(())
}
