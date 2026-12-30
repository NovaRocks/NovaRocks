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

# 用 Trino CLI 484 验证连接和批处理

[客户端选择](README.md) · [Trino HTTP](http.md) · [身份与 TLS](../security/README.md)

按[本地试用](../getting-started/README.md)下载 484 版可执行文件并授予执行权限。保留 CLI 变量。下例运行在已启动的本机 FE，使用 JDK 21。先检查版本，再用同一次调用执行多条语句。

```bash
"$CLI" --version
"$CLI" --server http://127.0.0.1:18040 --user root \
  --catalog system --schema runtime --source handbook --timezone UTC \
  --client-request-timeout 30s --session enable_dynamic_filtering=false \
  --output-format TSV_HEADER \
  --execute "SELECT current_catalog, current_schema, current_user;
             SHOW SESSION LIKE 'enable_dynamic_filtering';
             PREPARE inc FROM SELECT CAST(? AS INTEGER) + 1;
             EXECUTE inc USING 41;
             DEALLOCATE PREPARE inc;"
```

核对 system、runtime、root 和 false，最后的查询结果是 42。输出中的 PREPARE 等完成标志与数据行应分开处理。检查进程退出码，不能只读标准输出第一行。交互模式省略 `--execute`，文件模式用 `--file` 指定 SQL 文件。

| CLI 参数 | 由谁处理 | 使用条件 |
|---|---|---|
| `--server`、`--user` | CLI 连接 FE 并传身份 | 端口是主监听。HTTP 自报仅限可信网络 |
| `--catalog`、`--schema` | CLI 随请求发送 | 会话中 USE 会影响下一条语句，重新启动 CLI 后重新指定 |
| `--source`、`--timezone` | CLI 发送来源和时区 | 可在查询记录核对来源，服务端强制时区设置也会影响结果 |
| `--session` | 每个参数指定一个 `name=value` | 可以重复，目录属性带目录名。用 SHOW SESSION 查看接受的值 |
| `--client-request-timeout` | CLI 的客户端请求时限 | 服务端运行时间另查 query_max_run_time，脚本还要决定总等待时间和取消方式 |
| `--password`、`--truststore-path` | CLI 读取密码和信任库 | 使用匹配证书名称的 HTTPS 地址，交互输入密码。此处的明文练习没有验证远端证书链 |

### 多页输出

将[同一条查询](pages.md#三种客户端的核对样本)保存为 rows.sql。用 `"$CLI" --server http://127.0.0.1:18040 --user root --output-format TSV_HEADER --file rows.sql > rows.tsv`。成功退出后应有标题和 8000 条数据。第二列的 NULL 在这种 TSV 输出中显示为空字段，空字符串也可能如此呈现。需要保留两者区别时按 [JDBC](jdbc.md) 或 [HTTP](pages.md) 的类型和值读取。

## 用作业身份查询

按[服务端配置](../security/README.md#oauth2-作业与预置访问令牌)启用 OAuth2。将作业秘密注入环境变量 `TRINO_OAUTH2_CLIENT_SECRET`，保留读取秘密的开关。不要把值写进命令或 URL。

```bash
trino https://sql.example.com:8443 --user etl --oauth2-client-id=nightly --oauth2-client-secret --oauth2-scope=warehouse --execute 'SELECT current_user'
```

显式 scope 覆盖挑战中的默认值。结果应为 `etl`。省略 `--user` 时 CLI 发送进程的系统用户名，与令牌映射名不同会触发代理检查。已有访问令牌时可单独使用 `--access-token` 对应的受保护配置文件。

**Job example** · Set `TRINO_OAUTH2_CLIENT_SECRET` in the job environment. Run the command above with the mapped user. Expect `etl`. Without `--user`, the CLI requests the operating system user and may require impersonation privileges.

## 通过浏览器登录

在没有桌面的终端运行以下命令。在可信浏览器中打开 CLI 给出的地址，授权后回到原终端，检查返回值是否为 `alice`。请让终端保持运行，并避免采集包含该链接的输出。

```bash
trino https://sql.example.com --user alice --external-authentication --external-authentication-redirect-handler=PRINT --execute 'SELECT current_user'
```

Trino 484 CLI 默认用 `ALL`，先尝试打开浏览器，失败时打印链接。`PRINT` 直接打印。客户端默认等待两分钟，超时后从 CLI 重新发起。服务端的[回调登记与等待期限](../security/README.md#浏览器登录与回调登记)单独配置。

**Browser login** · The default `ALL` handler tries to open a browser and prints the URL if that fails. For a headless terminal use `PRINT`. Keep the CLI running and check that the query returns `alice`. The client waits two minutes by default. Keep login links out of logs.

### 令牌到期后继续查询

FE [启用刷新](../security/README.md#交互会话续期)后，保持同一个 CLI 进程，在访问令牌到期后再运行 `SELECT current_user`。仅需轮询时 CLI 直接取得新会话。收到完整挑战时，外部认证会再次引导登录。预置 `--access-token` 可处理仅轮询挑战，遇到要求浏览器跳转的 Bearer 会终止并返回 401。作业凭据仍由客户端按作业范围重新申请。

**Renewal** · Keep the same CLI open and repeat `SELECT current_user` after expiry. External authentication can prompt again. A preset token can follow a poll-only challenge for up to two minutes. If a redirect is required, update the preset credential before retrying.

## 向 Iceberg 目录提供额外凭据

在受保护的 CLI 配置文件中使用 `extra-credential=token=<目录令牌>` 或 `extra-credential=credential=<客户端ID>:<密钥>`。对应命令行选项是 `--extra-credential`。请勿把真实值写入命令行、历史或日志。更新凭据后重新启动 CLI。

SQL 登录与目录取权分别处理。目录拒绝时请核对目录凭据及其权限。默认目录不限制接收方，同一句涉及的多个目录可能使用同名键。接收范围不同请分开连接和查询。详见[选择顺序与角色限制](../connectors/iceberg/catalog.md#向-rest-目录提供额外凭据)。
