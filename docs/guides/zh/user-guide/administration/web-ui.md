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

FE 可以直接提供 Trino 484 的原版网页界面。值班人员用浏览器查看集群、节点和查询，打开一条查询，查看它的概览、执行计划和各阶段的耗时，并终止有权终止的查询。FE 的发布包不含网页文件，部署者安装后才会启用。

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
| 查询列表和详情，包括执行计划、阶段和 Task 明细 | 自己的查询，以及[查询规则](../security/access.md)授予 `view` 的查询 |
| 终止按钮 | 自己的查询，以及授予 `kill` 的查询 |

每次请求都按当前的用户组和规则判断。撤权后，下一次刷新就看不到。能查看一条查询的人，会看到它的 SQL、会话属性、客户端地址，以及视图背后的表名，即使本人不能读取那些表。

执行计划会显示列、条件和表达式。下面几种情况会隐去它们，整张图只保留节点、连线、扫描的公开表名和统计。

- 读取的表或写入的目标命中了行过滤或列掩码。
- 查询经过视图，而提交者看不到基表的某些列。
- FE 没有足够内存保留说明文字。

隐去的内容对所有查看者都一样，管理员也不例外。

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

浏览器声明支持 gzip 时，FE 压缩 `/ui` 下的文件和数据，代理不必再压缩一次。代理需要读取正文时，去掉请求的 `Accept-Encoding`，FE 就返回原文。

## 读懂数字

- **调度时间不等于 CPU 时间。** 它包含扫描等待当前这批数据读完的时间。慢存储会让调度时间远大于 CPU 时间。旧版本不含这段等待，升级前后不能直接比较。
- **0 可能表示还没有收到。** 网页不能区分零和未知。BE 失联后，页面保留已经收到的部分。需要区分时读[原生详情](queries.md#查询详情与历史)，缺项在那里会省略。
- **输入只算扫描阶段。** 列表和详情的处理行数不含 Exchange 再次接收的行，首页的累计行数包含，所以首页更大。
- **写入语句的输出行为 0。** 写入行数是写入算子收到的行数，是否提交看语句结论。
- **物理输入行按数据源产出计。** 数据源自己过滤掉的行不计，引擎随后过滤的行仍计入。
- **读取耗时是各次读取之和。** 并行读取时可以超过查询总时长。
- **数据量可以是估算。** 字典编码的列按平均条目大小估算，适合在 NovaRocks 内部比较，不宜与 Trino 逐项对照。

查询结束后，页面可能继续刷新一小段时间，等待最后的统计。worker 暂时没有回答时，FE 会一直重试到 `query.remote-task.max-error-duration` 约定的清理期限，默认一分钟。到期仍缺的统计不再补上，期限调长时等待也会变长。SQL 客户端不受影响。

## 阶段和 Task

一条查询拆成若干阶段，每个阶段在一台或多台 BE 上各运行一份，每份叫一个 Task。查询详情的四个标签从不同角度显示它们。

| 标签 | 能看什么 | 什么时候有内容 |
|---|---|---|
| Overview 底部 | 每个阶段的状态、CPU、内存和它的全部 Task | 开始执行后 |
| Live plan | 阶段之间怎样传数据，每个阶段里有哪些计划节点 | 开始执行后，运行中持续更新 |
| Stage performance | 选定阶段内每个算子的行数、耗时和各 Task 的分布 | 查询结束且统计到齐后 |
| Splits | 每个 Task 的四段时间 | 开始执行后 |

没有执行阶段的语句不显示这些内容，例如 `SET SESSION` 和只改元数据的 DDL。

### 跟着一条查询看

表 `multicast_source` 有 13,056 行，`k` 从 0 到 16，每个值 768 行。下面的查询用到它两次，优化器可以只扫描一次，把数据送给两处。

```sql
WITH shared AS (SELECT k FROM multicast_source)
SELECT k, count(*) AS n
FROM (
    SELECT k FROM shared WHERE k IN (0, 2)
    UNION ALL
    SELECT k FROM shared
) AS consumers
GROUP BY k
ORDER BY k
```

一处只留下 1,536 行，另一处留下全部 13,056 行，合计 14,592 行进入分组。结果有 17 行，`k` 为 0 和 2 时 `n` 是 1,536，其余是 768。

假设共享的扫描是阶段 2，查询 ID 简写为 `Q`。

1. 在 Live plan 中找到阶段 2。它只画一次，有两条线通向使用数据的位置。画了两次时，说明这次计划没有共享扫描。
2. 在 Overview 展开阶段 2，比较各 Task 的耗时和行数。明显偏慢的一行就是要查的分区，例如 `Q.2.1.0`。
3. 点开 `Q.2.1.0`，看它在读数据、等上游还是等下游。
4. 查询结束后，在 Stage performance 选择阶段 2，核对扫描和发送两部分的行数与耗时。

### 查询一直没有读数据

打开查询详情的 JSON 标签，找到 `scans`。每个扫描一项，查询运行时也能看，每次刷新都按当前时刻计算已经等了多久。

| 字段 | 含义 |
|---|---|
| `stageId`、`planNodeId` | 哪个阶段的哪个计划节点，编号与 [EXPLAIN ANALYZE](../sql-statements/explain-analyze.md) 相同 |
| `buildWait`、`waitingFor` | 等构建侧扫描分派数据等了多久，还差哪几个扫描 |
| `dynamicFilterWait`、`dynamicFilters` | 等动态过滤等了多久，每个过滤各是什么状态 |
| `requiredScope` | 只在扫描可能无须读取时出现。`PENDING` 表示还不知道有没有数据要读 |
| `source` | 数据来源在做什么。`UNOPENED` 还没打开，`FETCHING` 正在取下一批，`NOT_READY` 在等存储，`CLOSED` 已读完或已关闭 |
| `hasUnplacedSplits` | 已经找到数据，但各 Task 的队列都满了 |
| `allSplitsEnumerated`、`unsealedTasks` | 全部数据都已找到，还有几个 Task 没确认收完 |

`waitingFor` 长时间不变，先看它指向的那个扫描。例如探测侧在等阶段 3，而阶段 3 的扫描 `hasUnplacedSplits` 为 true，说明构建侧的 Task 消费得慢。打开那个阶段的 Task 继续查。

等待长不等于卡死，`scans` 只说明在等什么。这里没有过滤的取值、条件正文和文件路径。

### 编号

`Q.2.1.0` 依次是查询 `Q`、阶段 2、分区 1、尝试 0。分区从 0 开始，是这个阶段的第几份工作，不是节点序号。每个 Task 只运行一次，尝试总是 0。

阶段从结果往数据源编号。交付结果的根阶段是 0，点击 ORIGIN 就回到它。例如下面这条查询分成四段。

```sql
SELECT c.region, sum(o.amount) AS n
FROM orders o JOIN customers c ON o.customer_id = c.id
GROUP BY 1 ORDER BY n DESC LIMIT 3
```

| 阶段 | 这一段的工作 |
|---:|---|
| 0 | 合并各节点的结果，取 3 行 |
| 1 | 最终聚合，各节点先取自己的前 3 行 |
| 2 | 扫描 orders，连接并预聚合 |
| 3 | 扫描 customers |

命令行进度、错误信息、[EXPLAIN](../sql-statements/explain.md) 和 [EXPLAIN ANALYZE](../sql-statements/explain-analyze.md) 用同一个号。计划变了，号码也会变。日志使用另一套内部编号，换算方法见[阶段编号和算子统计](queries.md#阶段编号和算子统计)。

OPTIMIZE 分组执行时，后一组接着前一组编号。第一组是 0 到 2，第二组就是 3 到 5。页面只显示当前这一组，它的根是 3。

### 打开一个 Task

点击 Overview 里的 Task ID，FE 先检查你对这条查询的权限，再向运行它的那台 BE 读取一次。弹窗显示 JSON，其中 `stats.pipelines` 按流水线列出每个算子和尚未结束的线程。FE 不保存这份内容，再点一次就重新读取。

算子的时间分为四部分，可以判断慢在哪里。

| 字段 | 含义 |
|---|---|
| `addInputWall`、`getOutputWall`、`finishWall` | 接收输入、取输出和收尾的执行时间。扫描等数据读完计入 `getOutputWall` |
| `addInputCpu`、`getOutputCpu`、`finishCpu` | 对应部分占用的 CPU |
| `blockedWall` | 等上游数据或等下游腾出空间的时间 |

弹窗比阶段卡新，两处的数字可能不同。

### 缓冲的数据

Overview 的 Buffers 是 BE 已经算好、还没有被取走的数据。

- **根阶段的 Buffers 一直很大，说明客户端取得慢。** 根 Task 要等数据交给 FE 才能结束。结果有几百万行而客户端停住时，这里会停在几十 MB。
- **小结果看不出客户端是否取完。** FE 会先全部取走，根 Task 随即结束，Buffers 变成 0，即使客户端只读了第一页。
- **Task 结束后总是 0。** 查询成功、失败或取消后，全部阶段都是 0。

Task 结束后，明细保留 [`task.info.max-age`](../configuration/query-keys.md#taskinfomax-age) 规定的时间，默认 5 分钟。到期后点击得到 404，查询详情里的阶段和统计仍在。设为 `0s` 时，Task 一结束就点不开，查询详情依然完整。

运行中的开始时间、阻塞时间和待发送数据量每 3 秒更新一次，可用 [`task.info-update-interval`](../configuration/query-keys.md#taskinfo-update-interval) 调整。BE 关闭 [CPU 计时](../configuration/query-keys.md#taskcpu-timer-enabled)后，对应的 CPU 显示为 0，首页累计的 CPU 也会少算。

### Splits 时间线

每个 Task 占四段，依次是接收到第一个线程启动、第一个到最后一个线程启动、最后一个启动到最后一个结束，以及最后的收尾。

- 第一段长，说明 Task 建好后迟迟没有开始执行。
- 第二段长，说明线程排队启动，常见于节点繁忙。
- 时间来自各台 BE 自己的时钟。节点时钟不一致时，不同 Task 的先后不可靠，同一 Task 内的长度仍然准确。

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
| Stage performance 中没有对应类型的节点 | 原版页面不认识行模式匹配和部分 NovaRocks 特有节点，它们的上游可能不画出来。Live plan 和 JSON 仍有完整结构 |
| Stage performance 中同一流水线分成几列 | 各台 BE 的扫描和计算线程数不同时，按单线程、只有扫描并行、计算并行分列，见[下方说明](#流水线为什么分列) |
| Stage performance 横轴的 Task 序号 | 有的 Task 没有某个算子时，页面会跳过它并重新编号。用 Overview 的完整 Task ID 核对 |
| Stage performance 的每秒行数 | 原版页面按毫秒计算，却标成每秒。用行数和时间自行换算 |
| Live plan 连线上的数据量 | 显示的是接收阶段的输出量，不是这条线传输的量 |
| 写入语句的提交节点 | 只画出主要输入。统计等其他输入看 Live plan 和 JSON |
| Iceberg OPTIMIZE | 分组执行。运行中显示当前组，结束后显示最后一组，累计数字包含所有组。每一组的明细看[原生详情](queries.md#查询详情与历史)的 `nova.executions` |
| 只有结构的计划 | 不显示列、条件和表达式，见[谁能看到什么](#谁能看到什么) |
| 节点详情的 Heap、Non-Heap | 不是 JVM 内存，含义见[节点详情](#节点详情) |
| 节点详情的 Capture Snapshot | 提示 501。NovaRocks 没有 Java 线程 |
| 节点详情的查询列表 | 只列有权查看的查询 |
| 相同的引用对象 | 只列一次 |
| JSON 标签 | 不含行过滤、列掩码和视图正文。多出 `scans`，见[查询一直没有读数据](#查询一直没有读数据) |

### 流水线为什么分列

编号相同的流水线会相加，编号不同的分开显示。编号由流水线在 BE 内的序号乘 4，再加类别得到。单线程加 0，只有扫描并行加 1，计算并行加 2。

例如两台 BE 的扫描线程和计算线程分别是 1、1 和 4、1，它们的第一条流水线显示为 0 和 1 两列。改成 1、4 和 4、4 时，两台都是计算并行，合成编号 2 的一列。

分列时，把各列中同一个计划节点、同一种算子的数字相加，才是整个阶段的合计。给所有 BE 配置相同的线程数，通常就不会分列。

## 更新、关闭和回退

替换文件时，先准备好新目录，停下 FE 后整体换掉 `web-ui/`，再启动。运行中的 FE 仍使用启动时读到的文件。

移走 `web-ui/` 或设置 `web-ui.enabled=false` 后重启，网页地址消失，`infoUri` 恢复为原生地址。阶段编号、Task 相关配置和计量方式跟随服务端版本，不受网页开关影响。网页不保存数据。

FE 和全部 BE 要[一起升级或回退](lifecycle.md#升级集群)，网页文件始终用原版 484。换回不支持网页的旧版本前，先删除所有 `web-ui.*` 键，旧版本会把它们当作未知键拒绝。

## 常见问题

| 现象 | 处理 |
|---|---|
| `/ui/` 返回 404 | 界面未启用。用预检查看 `web-ui.enabled` 的结果和安装目录 |
| 登录页显示不允许登录 | 当前经明文 HTTP 访问，而部署要求 HTTPS。换用 HTTPS 地址 |
| 密码正确却登录失败 | 查看 FE 日志。目录服务没有回答时也会拒绝登录，不会改用下一个验证源 |
| 登录后很快又要登录 | 检查 `web-ui.session-timeout`、FE 是否重启过，以及代理是否保留 Cookie |
| 查询列表为空 | 没有查看权限时也会得到空列表。用原查询的提交者核对，再检查查询规则 |
| 链接里的查询打不开，返回 410 | 记录已[过期](queries.md#查询详情与历史)，或 FE 重启过 |
| 点开 Task 返回 404 | 明细已到期，BE 已离开或重启过，或者这条查询没有这个 Task。需要保留更久时调大 `task.info.max-age` |
| 点开 Task 返回 503 | BE 暂时没有回答，Task 还没有准备好，或明细过大。稍后再点，持续出现时查该 BE 的日志 |
| 点开 Task 返回 410 | 查询记录已过期，处理同上 |
| Stage performance 一直提示等待查询完成 | 查询仍在运行，或最后的统计还没到。最晚等到清理期限 |
| 查询已结束，但没有阶段信息 | 语句没有执行阶段，或 FE 已[裁剪明细](queries.md#历史保留) |
| 点击终止后查询仍然成功 | 查询在请求到达前已经完成，结论不再改变 |
