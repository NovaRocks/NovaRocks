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

# 整理订单小文件并保留可用历史

[Iceberg](README.md) · [维护参数与计数](maintenance.md) · [迁移前核实范围](../../migration/lake.md) · [误删恢复演练](recovery.md)

每天多次追加，可能使一个分区积累许多小文件。订单仍然正确时，可以先合并文件。整理完毕，旧文件仍可能支撑历史查询。要释放空间，另行决定哪些快照可以过期、哪些对象确实已无人引用。

## 交接 REST 基表

在同一 REST Catalog 内改名时，先确认目标 Schema 已存在、目标名空闲，调用者有改名权限。短名称继承源 Schema。以下例子把表移到另一个 Schema。

```text
ALTER TABLE lake.sales.events RENAME TO archive.events_2026
```

NovaRocks 调用目录的原生改名接口。服务不支持跨 Schema 改名时语句失败，文件保留在原位置。跨 Catalog 交接需分别执行[注销和注册](procedures.md#登记与注销-iceberg-基表)。

1. 暂停源端和目标端的写入、过期快照和孤儿文件清理。等在途提交、删除和自动清理结束，保留旧读者所需文件。
2. 记录表根、表 UUID、当前快照和最后一次已提交的完整元数据路径。普通 SQL 注销只解除目录登记，不返回最终指针。停写后才能把记录的路径用于交接。若另有获授权的服务端专用注销接口能返回最终指针，可改用该接口一次，保存实际响应，跳过 SQL 注销。
3. 确认注销成功后，在接收目录显式指定已确认的元数据文件。检查原 UUID、快照历史、字段和样例行，确认只有接收方可以写入和清理，再恢复业务。
4. 任何一步失答时继续停写并暂停清理。按查询 ID 查原请求和服务记录，再比对两边目录及文件。源名消失或目标恰好指向相同文件都无法单独证明本次操作成功。不要重发按名删除。

普通 `DROP TABLE` 请求服务端一并清理文件（`purgeRequested=true`）。服务拒绝时保留错误，客户端不会接手清理。损坏表不能按缺表处理。若要保留数据，请用 `unregister_table`，该操作不请求清理，缺表仍报错。物化视图的受管存储不能用普通表交接流程处理。

## 交接 Glue 基表

1. 停止源名、目标名上所有引擎的写入和 DDL。暂停清理调度，等待已经开始的快照过期、孤儿清理及提交后的元数据删除结束。核实失答的提交。保存原表 UUID、最后确认的 `metadata_location`、表根、快照和业务核对结果。
2. 在同一 Glue Catalog 内改名用 `ALTER TABLE orders_native.sales.events RENAME TO events_2026`。短目标继承原 Schema。跨 Schema 时先建目标 Schema。改名先创建新条目，再移除旧条目，中途两个名字都可见。文件保持原位。对旧名的并发写入可能被新名遗漏。
3. 转交另一个目录时，确认原清理权限已经收回。按[登记与注销](procedures.md#登记与注销-iceberg-基表)先注销，再用已确认文件注册。保留读者需要的全部文件。核实两侧目录后再开放接收方的写入和清理权限，避免两个目录同时决定哪些文件可以删除。
4. 遇到错误时，先分别直查两个条目和指针。创建失答后，即使新名指向同一文件也无法证明由本次创建。明确创建后若移除源名被拒，系统会核对两侧，条件符合时尝试移除目标名一次，原语句仍失败。若移除源名失答，目标可能是唯一入口。禁止按名重删或通过 DROP 清理重复条目。保持停写，查明实际状态并确认唯一的写入方后再恢复。

Glue 按名删除没有版本条件。回读之后若其他客户端重建同名条目，补偿也可能删到新条目。改名期间需要由操作方维持上述停写窗口。

## 删除 Glue 基表

`DROP TABLE` 会按账号、库和表名移除 Glue 条目。操作期间请暂停并发改名、重建、提交和读写。Glue 的按名删除没有版本条件。`IF EXISTS` 仅在确实缺表且没有同名视图时省略缺表错误。

**每张表必须使用独占的存储前缀。** 正常删除按删前元数据清理清单、统计文件、历史和当前元数据。`gc_enabled` 默认按 true 处理，还会删除数据文件并递归清空表目录，包含未登记的文件。false 时保留数据文件并跳过目录递归，引用元数据仍会清理。

可确认是 Iceberg 基表、但元数据文件丢失或无效时，Glue 条目移除后仍会递归删除。删除根路径为 `metadata_location` 去掉末尾 `/metadata/<文件名>` 后的部分，不匹配时使用原路径。此时无法读取 `gc_enabled`。指针本身缺失时，条目可能已移除，语句仍返回无效元数据错误。

目录删除失答后，查无此名或发现同名新表都不足以授权清理。请核对原请求记录、当前指针和文件归属后再处理。已知条目移除但目录清理失败时，先检查残留物，避免对同名新表再次执行删除。REST 的删除由服务端执行，HMS 保持只读。

## REST 建表与删除

普通新表优先使用显式或继承的位置。默认情况下还没有位置时查询命名空间，从其位置推导表目录。只有这一步受 `iceberg.unique-table-location` 控制，默认追加随机后缀。读取命名空间失败会中止建表。

有位置的普通建表使用暂存，最终一次发布。服务拒绝暂存时建表失败。开启服务选址或成功读取的命名空间没有位置且没有其他指定位置时，普通 CTAS 先建表再装载，其他读者可能看到空表。装载失败时先核对表 UUID、快照和写集。`IF NOT EXISTS` 可能直接跳过空表，切勿据此判断原装载成功。替换已有表沿用原身份和位置。`CREATE OR REPLACE` 遇到缺表时仍要求服务支持暂存。

`DROP TABLE` 请求服务执行 `purgeRequested=true`。服务拒绝时语句失败，客户端不会改走 Native Glue 或补删文件。成功仅表明服务接受了此次删除。核实物理回收时还需检查服务记录和存储。若需保留数据并移除目录条目，使用[注销过程](procedures.md#注销-rest-基表)。删除响应丢失时先核对原操作，避免再次按名称删除同名新表。

签名目录启用文件委派时，暂存建表需要服务提供可用的授权。写入 BE 还需能独立首取。暂存失败请核对目录的暂存记录，不能按同名表猜测结果。立即建表后取权失败可能留下可见空表。先恢复原用户和文件授权，核对原表 UUID、位置、当前快照与业务批次。确认同一张表仍为空且无人并发写入后，可向该表补做 INSERT。提交失答时先核实原批次是否已发布。

对 S3 Tables，写者会停止上传并尝试中止未完成的分段上传。FE 和 BE 都不列举或删除表桶中的候选对象。本地工作结束不能证明服务已回收文件。保留查询 ID、表身份和提交结果，通过服务核对残留及回收进展。不要手动清空表桶。

## 先问谁还需要旧版本

- 从授权的 Catalog 客户端核实表 UUID、位置和数据目录。按[元数据表](metadata-tables.md)列出引用、父链、文件和清单。未确认目录归属、其他表是否共用前缀之前，只做只读检查。
- 找到各分支、标签和运行中的长查询需要的快照，记录最早仍须保留的业务日期。向增量作业索取**每张表**最后确认的快照号。例如[订单 7 的同步作业](order-updates.md)已处理来源 s1，报表却停在目标 t0。不能按目标表最新提交或同步时间删去 t0。
- 一次增量读取还需要沿终点回到起点的父链与对应文件。仅保留两个端点或一张对账表不保证能续读。保留期要涵盖积压、修复和重新消费所需时间。无法证明时跳过过期和回收。
- 列出所有写入方，约定独占窗口，考虑迟到提交、旧文件登记、外部写入和仍在处理的删除。不能确认时不要扫描删除。若表上有行过滤或列掩码，先核实能否维护以及谁有权做全量对账。

## 让一个分区产生两份文件

在可写的 Iceberg REST Catalog 下新建独占 Schema，换掉全文的 `demo_archive`。确认有建表、写入、读取元数据和执行相关表过程的权限，所有对象只用于本次练习。沿用[五笔订单](maintenance.md#用五笔订单核对一次维护)的金额。

```sql
CREATE SCHEMA lake.demo_archive;
CREATE TABLE lake.demo_archive.sales (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=3, partitioning=ARRAY['region']);
INSERT INTO lake.demo_archive.sales VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
ALTER TABLE lake.demo_archive.sales EXECUTE create_tag(name => 'before_change');
INSERT INTO lake.demo_archive.sales VALUES (5,2.00,'A');
```

以下为**每个步骤前后**复用的检查。路径和快照号留在本次操作记录中，分享结果时隐去仓库地址。

```sql
SELECT name, type, snapshot_id FROM lake.demo_archive."sales$refs" ORDER BY name;
SELECT snapshot_id, parent_id, operation, committed_at
FROM lake.demo_archive."sales$snapshots" ORDER BY committed_at;
SELECT content, file_path, file_size_in_bytes, record_count
FROM lake.demo_archive."sales$files" ORDER BY file_path;
SELECT count(*) FROM lake.demo_archive."sales$manifests";
SELECT id, amount, region FROM lake.demo_archive.sales ORDER BY id;
SELECT count(*), sum(amount) FROM lake.demo_archive.sales;
SELECT count(*), sum(amount) FROM lake.demo_archive.sales FOR VERSION AS OF 'before_change';
```

将标签的快照记为 **a**，有四行，合计 20.00。main 指向 **b**，父快照是 a，多了订单 5，五行合计 22.00。核对分区 A 的两个小文件分别有两行、一行，B 有一个两行文件。若文件布局不同，按实际大小、分区和删除文件重新判断，不能只看表的总文件数。业务行与预期不符时停止。

## 合并文件，核对是否改了订单

```sql
ALTER TABLE lake.demo_archive.sales EXECUTE optimize;
```

取到终页后，按上节重新检查。这个布局预期重写两个数据文件，移除零个删除文件，新增一个数据文件。A 的新路径有三行，B 原路径保留。记录 main 的新快照 **c**，操作为 replace，父快照为 b。五行的编号、金额、区域逐项不变，标签仍为 a。同样的条件再执行一次，若没有候选，三项计数均为 0，main 不再推进。

若数据文件合适，只有清单太多，考虑单独执行 [optimize_manifests](maintenance.md#-重写-manifestoptimize_manifests)。它也可能生成 replace。只获准整理个别分区时，当前过程没有 WHERE，跳过执行。发生冲突或原请求结果不明时先[核实提交](lake-publication.md#不确定提交)。

增量读者可在此核对 b 到 c。把 301、302 替换为实际值，使用有[原始事件权限](table-changes.md)的账号。

```sql
SELECT count(*) FROM TABLE(lake.system.table_changes(
  'demo_archive','sales',BIGINT '301',BIGINT '302'));
```

若 c 是 b 后唯一的纯整理提交，应得 0。若未生成 c，就跳过这一步。已读到零行和因历史缺失而无法读取，需要分别处理。

## 何时跳过删除

刚建好的表不需要过期和孤儿清理。保留 a、b、c 和标签，直接做[恢复演练](recovery.md)。下面是日后独立安排的两个操作，**没有到期对象就跳过，不为演示调低保留期**。

| 判断 | 快照过期 | 孤儿清理 |
|---|---|---|
| 依据 | 历史、引用、各分支保留规则和截止时间 | 表根下文件修改时间与有效文件名集合 |
| 何时停 | 仍有读者依赖旧历史，最早可删日期未知，或 `gc_enabled=false` | 目录共用、无法完整列举或读取清单、仍可能发布旧文件，或未决写入尚未排除 |
| 不能推断 | 标签通常保护自身指向的快照，不能保护整个消费窗口 | 即使 `gc_enabled=false` 也能执行。文件从当前 `$files` 消失不足以说明可删 |

**过期**会改变可用历史，且可能删除文件。假定已批准保留最近 14 天和至少 5 个快照，表无额外分支保留设置，已逐个核实读者，且阈值满足当前连接的[保留期下限](maintenance.md#元数据维护的保留期与返回值)，才考虑此例。

```sql
ALTER TABLE lake.demo_archive.sales EXECUTE expire_snapshots(
  retention_threshold => '14d', retain_last => 5);
```

成功也返回零行。重新列出快照和引用，实际读取仍承诺保留的行与增量窗口，再单独查[文件回收结果](maintenance.md#过期后的文件回收)。若 b 已过期，a 和 c 均可读也无法从 b 继续。通知作业负责人保留原位点，先重建基线。

**孤儿清理**按另一套下限判断。仅当 14 天也长于本环境已核实的文件写入至提交间隔，且已排除外部登记和迟到发布，才考虑以下操作。它会实际删除，不提供候选预览。

```sql
ALTER TABLE lake.demo_archive.sales EXECUTE remove_orphan_files(retention_threshold => '14d');
```

核对扫描文件数、有效文件名数、删除文件数和字节数。同名保护会跨目录生效，不能用扫描数减有效数代替删除数。再读现存引用和业务行。失败可能已经部分删除，保留原查询 ID 与对象检查结果，暂停重试和手动补删。

[物化视图刷新后](materialized-views.md#刷新后的快照保留)的结果表和聚合状态表各自判断是否自动过期。不要直接维护私有表，基表上的策略也不替它们保留历史。先核实历史发布、嵌套视图和最长读取时间。

## 清理练习

接着恢复演练时，先保留所有对象。否则，在结果已确认、所有读写结束且没有保留要求后，只删除本次独占对象。

```sql
ALTER TABLE lake.demo_archive.sales EXECUTE drop_tag(name => 'before_change');
DROP TABLE lake.demo_archive.sales;
DROP SCHEMA lake.demo_archive;
```
