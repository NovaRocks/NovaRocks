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

# 按请求验证身份与权限

[身份与安全](README.md) · [通信验证](cluster-tls.md) · [外部访问验证](../storage/verify.md)

## 谁能提出请求

| 入口 | 请求者和凭据 | 在哪里核验 |
|---|---|---|
| FE `/v1/statement`、后续页、查询操作 | 客户端按主监听认证，后续请求保留相同身份 | 核对用户、组和所属查询 ID。能读节点指标不能证明能提交语句 |
| FE `/novarocks/v1/workers` 和各角色 `/metrics` | 本角色认证或固定管理用户 | 分别向 FE 和各 BE 主监听发请求。只能看到该入口提供的范围 |
| BE 向 FE 公告 | BE 使用部署材料签发内部 JWT | 查看 BE 公告日志和 FE 成员记录。不要手工复制令牌 |
| FE 调用 BE、BE 间传送 | 节点通过部署 JWT 认证。TLS 模式还验证目标服务 | Control 核实进程，Data 传输任务和数据。按[通信验证](cluster-tls.md)检查两个端口 |
| Iceberg 元数据和数据文件 | 发起访问的进程使用本角色 Catalog 和存储凭据 | 先看定义，再读实际列。按[从列目录到读写文件](../storage/verify.md)逐步确定失败请求 |

## 同一用户的两种结果

仅在隔离的[本机四进程部署](../deployment/README.md#扩至三个-be)做以下对照。保持 FE 和 BE2 的默认自报配置。在 BE1 的 `config.properties` 中单独设置 `management.user=monitor`。它允许可达该 HTTP 入口的请求以固定用户读取管理数据，不能据此把入口开放给外部。按[用户和组示例](README.md#选择客户端入口)只在 FE 配置组文件，内容为 `analysts:alice,bob`。重启有改动的角色。

```bash
FE=http://127.0.0.1:18040
for endpoint in "$FE/metrics" "$FE/novarocks/v1/workers" \
    http://127.0.0.1:18041/metrics http://127.0.0.1:18042/metrics; do
  curl -sS -o /dev/null -w '%{http_code}\n' "$endpoint"
  curl -sS -o /dev/null -w '%{http_code}\n' -H 'X-Trino-User: alice' "$endpoint"
done
```

| 连接 | 未指定用户 | 指定 alice | 如何解释 |
|---|---:|---:|---|
| FE 指标、成员，BE2 指标 | 401 | 200 | 默认需要身份，alice 可以读取 |
| BE1 指标 | 200 | 403 | 固定管理身份是 monitor，显式请求的 alice 与之不一致 |

`management.user.https-enabled=true` 让该固定身份也用于 HTTPS 管理读。它不会让调用者以该用户执行 SQL。用 [CLI](../clients/cli.md) 分别指定 `--user alice` 和 `--user monitor`，连接 FE 执行同一条查询。

```sql
SELECT current_user, current_groups();
```

在上述组文件下，第一份结果是 alice 和只含 analysts 的数组，另一份是 monitor 和空数组。FE 不启用固定管理身份时，对 `/v1/statement` 做不带身份的 HEAD 得到 401，带 alice 得到 200。组文件修改后，等读取间隔过去再发起新语句。实验结束移除临时管理和组设置，恢复改动前的角色配置再重启，重新检查未指定身份的管理请求。

## 什么时候需要停止上线

- HTTPS 上的 `http-server.authentication.type` 按声明顺序选择认证方式。`PASSWORD` 需要密码文件。`PASSWORD,INSECURE` 仍接受自报身份，不适用于必须验证密码的入口。明文监听按单独的 `allow-insecure-over-http` 开关处理，禁止在其上传输密码。参见[完整键名与用户映射](../configuration/http-keys.md#身份管理读和映射)。
- 对照认证得到的名字、映射后的用户和请求中的 `X-Trino-User`、`X-Trino-Original-User`。映射规则按方法设置。不能通过同时传入不一致的用户头取得代理权限。缺少身份和凭据不匹配通常是 401，禁用 HTTP 自报或身份冲突可返回 403，转发头被拒绝为 406。代理配置见[证书、公告和转发](README.md#证书公告和转发)。
- 默认已登录用户可查看和取消他人查询。组身份不会自行生成表权限。没有可依赖的 SQL `GRANT`、`REVOKE`、`SET ROLE` 等授权流程，见[元数据与权限语句](../sql-statements/metadata.md)。业务要求用户间强隔离时，先验证部署隔离和外部资源策略能覆盖读写、查询详情与取消。无法满足就停止切换。
- 认证已过但 REST 返回拒绝时，核对该 Catalog 的服务身份和命名空间权限。能读表定义而数据文件被拒绝时，保留访问角色、操作类别、时间、服务错误码，检查对应存储前缀、区域和凭据来源。写入还可能需要单独的对象创建和 Catalog 提交权限。只在授权的演练表上测试，不在工单中粘贴文件签名、口令或请求头。
