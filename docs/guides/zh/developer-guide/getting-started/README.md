<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 做第一次开发验证

[开发者手册](../README.md) · [开发示例](../development/README.md) · [选择测试](../testing/README.md)

用 `current_groups()` 做一次小范围验证。从仓库根目录开始。只运行第一个 Rust 测试无需启动 FE、BE 或数据湖。

## 准备源码和工具链

按[准备源码和客户端](../../user-guide/getting-started/README.md#1-准备源码和客户端)安装系统依赖和 Rust。工具链跟随仓库的 [rust-toolchain.toml](../../../../../rust-toolchain.toml)。确认工作树版本，区分已提交源码和本地修改。

```bash
git status --short --branch
git rev-parse HEAD
rustc -Vv
cargo metadata --locked --no-deps --format-version 1 > /dev/null
```

## 验证一个公开签名

```bash
cargo test --locked -p novarocks-builtin-functions --test it \
  public_function_metadata::current_groups_uses_the_installed_signature_and_the_current_statement -- --exact
```

应看到这一条具名测试通过，汇总为 `1 passed`。若显示 `0 passed`，核对[集成测试入口](../../../../../novarocks/scalar/builtin-functions/tests/it/main.rs)和[用例名](../../../../../novarocks/scalar/builtin-functions/tests/it/public_function_metadata.rs)。首次编译需要下载依赖。遇到编译或链接错误时，保留第一处错误并核对工具链、系统库和可用空间。

## 从 SQL 再检查一次

```bash
cargo build --locked -p novarocks-server --bin novarocks --target-dir "$PWD/target"
BIN="$PWD/target/debug/novarocks"
"$BIN" --build-info
mkdir -p logs/experiments
```

沿用[两个角色目录](../../user-guide/getting-started/README.md#2-创建两个角色目录)启动本机实例，在另一个终端用 CLI 执行[开发示例](../development/README.md#从-sql-核对签名)。完成后用 Ctrl+C 停止测试进程。这个步骤验证实际服务公开的行为。涉及节点间协议和资源回收时继续做[独立集群验证](../testing/README.md)。

若查询结果和预期不符，可以按[本机调试步骤](../development/debugging.md)确认运行版本和进程，沿[查询路径](../architecture/request.md)定位差异。
