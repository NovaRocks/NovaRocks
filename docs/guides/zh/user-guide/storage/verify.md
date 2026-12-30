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

# 从列目录到真正读写文件

[文件系统](README.md) · [Catalog 接入](../connectors/iceberg/catalog.md) · [按文件查配置](../configuration/keys.md)

目录查询可能成功，但访问数据时失败。下面沿一张表逐步缩小范围。先确认参与查询的角色使用同名 Catalog，别把同一字符串形式的 URI 当作同一网络位置。

| 动作 | 主要访问者和对象 | 成功后还要核对 |
|---|---|---|
| 列出 Schema 和表 | FE 访问 REST 或 HMS | 目录身份、warehouse、命名空间。此时还没有证明数据文件可读 |
| 获取定义和快照 | FE 读取表定义，按需取元数据与清单 | 元数据位置、REST 路由、凭据有效期、对象读权限 |
| 规划和读取实际列 | FE 按快照解释清单，参与的 BE 取数据和相关删除文件 | 每台 BE 自己的端点、授权前缀、范围读取和删除文件可见性 |
| 追加和发布 | BE 写数据，FE 汇集文件信息、写清单并通过 REST 提交 | 创建、写、分段上传及中止权限，提交后从新查询回读 |
| 整理和回收 | 维护任务按引用和保留期列举、读取、删除对象 | 按前缀列举权限、删除范围和活动写入。查询成功不等于可清理 |

### 一次独立检查

配置 [S3 或 MinIO](README.md#s3-和-s3-兼容存储)，准备一个本次独占的 REST Schema，按实际名字替换 demo_shop。不要复用已有同名表。

```sql
SHOW SCHEMAS FROM lake LIKE 'demo!_shop' ESCAPE '!';
CREATE TABLE lake.demo_shop.s (id INTEGER, amount INTEGER);
SHOW CREATE TABLE lake.demo_shop.s;
INSERT INTO lake.demo_shop.s VALUES (1,100),(2,200);
SELECT content, file_format, record_count FROM lake.demo_shop."s$files";
SELECT id, amount FROM lake.demo_shop.s ORDER BY id;
INSERT INTO lake.demo_shop.s VALUES (3,300);
SELECT id, amount FROM lake.demo_shop.s ORDER BY id;
DROP TABLE lake.demo_shop.s;
SHOW TABLES FROM lake.demo_shop LIKE 's';
```

第一步结果仅含新建 Schema。定义应有两个整数列。首批 Parquet 数据文件的记录数合计 2。读取业务列后先看到 100、200，再看到 100、200、300。最后应无表返回。移除独占 Schema 时按 [DROP SCHEMA](../sql-statements/drop-schema.md) 操作。生产环境请单独核实物理对象清理，表名消失不能证明所有文件已删除。

### 核对 AWS 身份

以服务启动账户检查每台机器的区域和身份来源。环境密钥对使用 `AWS_ACCESS_KEY_ID` 与 `AWS_SECRET_ACCESS_KEY`，临时密钥还需要 `AWS_SESSION_TOKEN`。应用预览只检查配置。启动后对照上面的写入和实际列读取，分别核实 FE 的元数据权限和每台参与读取的 BE 的文件权限。

使用 IAM_ROLE 时先核对基础身份和 STS 区域，再核对目标角色的桶与前缀权限。续期后重新读取同一快照，核对结果与访问审计中的主体。若只有某台 BE 失败，检查该进程的服务环境与信任策略。诊断材料中只保留角色代号、区域、请求类型和状态码。

### 从首个失败点继续

1. 若预检出现 `MissingEnvironment`，确认启动该角色的用户和进程环境。仅在操作终端设置、服务管理器没有传入变量时，FE 和 BE 的结果会不同。
2. 若能列目录但读定义失败，先查 REST 或 HMS 的表指针和元数据存储。只记录查询 ID、角色和错误类别，分享前去掉认证头、签名参数和路径中的业务名。
3. 若能看定义但查询时失败，按查询 ID 查实际接收任务的 BE，核对其网络、区域、寻址和凭据。容器内的 `127.0.0.1` 只通向所在容器。跨主机核实 DNS、TLS 主机名和桶的地域，再区分对象不存在、拒绝访问和传输失败。
4. 若有些表可读、有些不可读，比较数据、清单和删除文件各自的桶、前缀与加密条件。不要只检查表根路径。一个查询成功仅说明参与本次读写的路径通过。
5. 若写入后连接中断，先核对[提交状态](../connectors/iceberg/lake-publication.md)和现有快照。不要凭客户端报错重发写入或手工删除已上传的文件。

本例检验 S3 协议的本地路径式寻址。原生 OSS 的接口边界见[协议和身份](properties.md)，云上网络、授权和服务端策略需在目标部署独立验证。

### 核对 FE 元数据复用

对同一张已写入数据的表连续执行两次需要读取列值的查询。比较同一 FE 的 `/metrics` 中 `novarocks_file_system_cache_bytes`，按 `manager="memory"` 和目录名筛选。冷读时 `kind="external"` 增加，重复查询可复用的清单使 `kind="cache"` 增加。用 `novarocks_file_system_cache_operations` 区分命中、未命中、填充、旁路和失败。节点共享容量、当前保留字节、扩读与逐出次数见 `novarocks_file_system_cache_manager`，不要按目录累加共享容量。

表头仍按请求观察，REST 内联的表信息不会计作文件命中。改变快照后核对新结果，只有仍被引用的不可变文件才能继续使用。禁用时使用独立目录做对照，确认结果相同。BE 的物理扫描量及实际回源量独立记录。
