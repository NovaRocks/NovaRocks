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
# 网页界面

[集群运维](README.md) · [身份与安全](../security/README.md) · [查询详情与终止](queries.md) · [配置矩阵](../configuration/config-support.md)

FE 可以直接提供 Trino 484 的原版网页界面。值班人员用浏览器查看集群、节点和查询，打开一条查询的概览，并终止有权终止的查询。FE 的发布包不含网页文件，部署者安装后才会启用。

## 安装

网页文件来自 [`io.trino:trino-web-ui:484`](https://repo.maven.apache.org/maven2/io/trino/trino-web-ui/484/)，许可为 Apache License 2.0。只使用 484，不改动其中的文件。JAR 也在官方镜像 `trinodb/trino:484` 的 `/usr/lib/trino/lib/io.trino_trino-web-ui-484.jar`。

1. 用 Maven Central 同一目录下的校验值核对 JAR。
2. 取出 JAR 里 `webapp/dist/` 之下的内容，放到 FE 安装根的 `web-ui/`。安装根是 `bin/` 的上一级目录。`index.html` 要直接位于 `web-ui/` 下。
3. 重启 FE。文件只在启动时读取一次。

```bash
JAR=/path/to/trino-web-ui-484.jar
HOME_DIR=/opt/novarocks
OUT=$(mktemp -d)
unzip -q "$JAR" 'webapp/dist/*' -d "$OUT"
mkdir "$HOME_DIR/web-ui"
cp -R "$OUT/webapp/dist/." "$HOME_DIR/web-ui/"
ls "$HOME_DIR/web-ui"
```

列表里应有 `assets`、`index.html` 和 `static`。使用容器时，把准备好的目录只读挂载到容器内安装根的 `web-ui`。BE 不提供网页，无需安装。

`web-ui.enabled` 与安装目录共同决定是否启用。

| `web-ui.enabled` | `web-ui/` | 结果 |
|---|---|---|
| 未设置 | 不存在或为空 | 不启用，没有任何 `/ui` 地址 |
| 未设置 | 完整 | 启用 |
| `true` | 不存在或为空 | 预检和启动都报错 |
| 未设置或 `true` | 有内容，但层级错误或无法读取 | 预检和启动都报错 |
| `false` | 任意 | 不读取目录，不启用 |

启动前先用[配置预检](launcher.md)核对结果。预检和启动使用同一份判断。

```bash
bin/launcher run --etc-dir /etc/novarocks/coordinator --print-config
```

## 选择登录方式

| `web-ui.authentication.type` | 登录页 | 要求 |
|---|---|---|
| `FORM` | 用户名和密码 | FE 配置了[密码验证源](../security/README.md)，浏览器经 HTTPS 访问 |
| `INSECURE` | 只填用户名 | 适合没有 SQL 认证的试用环境 |
| `JWT` | [代理逐请求提供令牌](../security/web-ui-jwt.md) | 有效 HTTPS，共用 FE 的 JWT 验证配置 |
| `OAUTH2` | [提供方授权](../security/web-ui-oauth2.md) | 公开 HTTPS，共用 FE 的 OAuth2 配置 |
| `FIXED` | 不登录，所有人使用 `web-ui.user` 指定的身份 | 适合大屏等只读场合，权限按该用户判断 |

不设置时，SQL 认证列表里有 PASSWORD 就用 `FORM`，第一项是 INSECURE 时用 `INSECURE`。第一项是 JWT 时用 `JWT`。没有 PASSWORD 且首项是 OAUTH2 时用 `OAUTH2`。

SQL 只接受 JWT 时，也可以单独让网页使用密码。设置 `web-ui.authentication.type=FORM`，再配置密码验证源。SQL 仍不接受这份密码。

表单会话默认 24 小时，用 `web-ui.session-timeout` 调整。FE 重启后需要重新登录。设置 `web-ui.shared-secret` 可以让会话跨过重启，这个值应按[秘密引用](../configuration/README.md)提供。界面关闭时，其余 `web-ui.*` 键保留也不起作用。

表单登录名先按 SQL 的用户映射换成 NovaRocks 用户，会话只保存映射后的名字。页眉在登录后先显示输入的名字，刷新后显示映射后的名字。之后每次查看和终止都用映射后的名字检查，因此授权文件里的 `principals` 规则要允许这个名字代表它自己。

## 谁能看到什么

| 页面 | 需要的权限 |
|---|---|
| 首页统计、节点列表 | 登录即可，内容不含查询 ID、用户或 SQL |
| 节点详情 | 登录即可，其中的查询 ID 按查看权限过滤 |
| 查询列表和详情 | 自己的查询，以及[查询规则](../security/access.md)授予 `view` 的查询 |
| 终止按钮 | 自己的查询，以及授予 `kill` 的查询 |

每次请求都按当前的用户组和规则判断。撤权后，下一次刷新就看不到。能查看一条查询的人，会看到它的 SQL、会话属性、客户端地址，以及视图背后的表名，即使本人不能读取那些表。

## 启用后客户端链接的变化

SQL 响应里的 `infoUri` 改为网页地址 `<FE 地址>/ui#/queries/<查询 ID>`。Trino 命令行和其他工具里的链接会打开这条查询的网页。

原来用 `infoUri` 取 JSON 的脚本，要改为用同一 FE 地址加 `/v1/query/<查询 ID>`。这个地址的内容、认证和权限都没有变化，未启用网页时也可以使用。

```bash
curl -fsS -H 'X-Trino-User: root' "$FE/v1/query/$QID"
```

## 经过代理访问

先按[证书、公告和转发](../security/README.md#证书公告和转发)设置 `http-server.process-forwarded=ACCEPT` 和受信任的转发头。

网页固定使用站点根下的 `/ui`。代理给 SQL 加了路径前缀时，例如 `/lake`，还要把同一站点的 `/` 和 `/ui/*` 转到同一个 FE。只转发 `/lake/ui/` 时，页面能打开，但脚本、登录和查询请求都会失败。因此一个站点只能对应一个启用网页的 FE。

转发时保留 `GET`、`POST`、`PUT` 方法和 Cookie。终止查询使用 `PUT`。

## 读懂数字

- **0 可能表示还没有收到。** 网页不能区分零和未知。BE 失联后，页面保留已经收到的部分。需要区分时读[原生详情](queries.md#查询详情与历史)，缺项在那里会省略。
- **输入只算扫描阶段。** 列表和详情的处理行数不含 Exchange 再次接收的行，首页的累计行数包含，所以首页更大。
- **写入语句的输出行为 0。** 写入行数是写入算子收到的行数，是否提交看语句结论。
- **物理输入行按数据源产出计。** 数据源自己过滤掉的行不计，引擎随后过滤的行仍计入。
- **读取耗时是各次读取之和。** 并行读取时可以超过查询总时长。
- **数据量可以是估算。** 字典编码的列按平均条目大小估算，适合在 NovaRocks 内部比较，不宜与 Trino 逐项对照。

查询结束后，页面可能继续刷新一小段时间，等待最后的统计。缺失的统计最晚在 `query.remote-task.max-error-duration` 约定的清理期限后放弃，期限调长时等待也会变长。SQL 客户端不受影响。

## 节点详情

在 Workers 里点开一个节点，可以看它的处理器、CPU、内存和正在占用内存的查询。FE 每次刷新都向该 BE 读取一次，没有人打开页面时不读取。

| 页面标签 | 在 NovaRocks 中的含义 |
|---|---|
| Heap memory | 进程内存上限 |
| Heap utilization | 内存分配器占用的常驻内存与上限之比 |
| Non-Heap memory used | 分配器以外的常驻内存。分配器的读数可能大于进程实际常驻的部分，此时显示 0 |
| Process CPU utilization | 该进程在两次读取之间的平均占用，占满全部处理器为 100% |
| System CPU utilization | 整台机器在同一时间段的平均占用。容器中也按宿主机计算 |
| Memory usage | BE 的查询内存池。FE 没有查询内存池，不显示这一块 |

- 查询列表只显示你有权查看的查询，其余查询仍计入总量。各行之和因此可能小于总量。执行详情因内存不足被放弃的查询也只计入总量。
- 多人同时打开同一节点时，CPU 按相邻两次读取计算，时间段会更短。
- 节点失联或读取失败时返回 503，节点已离开时返回 404。

## 与 Trino 484 的差异

| 位置 | 表现 |
|---|---|
| 查询的 Live plan 和 Splits | 始终提示稍后出现 |
| 查询的 Stage performance | 显示 `Stage not found.` |
| 查询概览底部 | 没有阶段信息 |
| 节点详情的 Heap、Non-Heap | 不是 JVM 内存，含义见[节点详情](#节点详情) |
| 节点详情的 Capture Snapshot | 提示 501。NovaRocks 没有 Java 线程 |
| 节点详情的查询列表 | 只列有权查看的查询 |
| 相同的引用对象 | 只列一次 |
| JSON 标签 | 不含行过滤、列掩码和视图正文 |

## 更新、关闭和回退

替换文件时，先准备好新目录，停下 FE 后整体换掉 `web-ui/`，再启动。运行中的 FE 仍使用启动时读到的文件。

移走 `web-ui/` 或设置 `web-ui.enabled=false` 后重启，网页地址消失，`infoUri` 恢复为原生地址。网页不保存数据。换回不支持网页的旧版本前，先删除所有 `web-ui.*` 键，旧版本会把它们当作未知键拒绝。

## 常见问题

| 现象 | 处理 |
|---|---|
| `/ui/` 返回 404 | 界面未启用。用预检查看 `web-ui.enabled` 的结果和安装目录 |
| 登录页显示不允许登录 | 当前经明文 HTTP 访问，而部署要求 HTTPS。换用 HTTPS 地址 |
| 密码正确却登录失败 | 查看 FE 日志。目录服务没有回答时也会拒绝登录，不会改用下一个验证源 |
| 登录后很快又要登录 | 检查 `web-ui.session-timeout`、FE 是否重启过，以及代理是否保留 Cookie |
| 查询列表为空 | 没有查看权限时也会得到空列表。用原查询的提交者核对，再检查查询规则 |
| 链接里的查询打不开，返回 410 | 记录已[过期](queries.md#查询详情与历史)，或 FE 重启过 |
| 点击终止后查询仍然成功 | 查询在请求到达前已经完成，结论不再改变 |
