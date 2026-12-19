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

# 按角色计算资源

[部署](README.md) · [内存与队列](../administration/resources.md) · [配置索引](../configuration/keys.md)

先画出共享范围。容器的可见 CPU、内存可能来自同一个虚拟机或同一父级配额。Docker 虚拟机若共有 16 GiB，四个容器的所有进程和依赖合计要能在 16 GiB 内工作。不能给每个容器各算 16 GiB。以下数字是演算起点，不是最低规格。

## 代入实际值

1. 分别取得进程可见内存 V、主机共享总额和其他服务的用量。Linux 上核实进程所在控制组及父级限制，启动日志查 `process visible memory detected`。不要根据 CPU 型号猜配额。
2. `novarocks.runtime.mem-limit` 按字节、K/M/G/T 二进制单位或 V 的百分比解析。当前版本再乘 0.9，取整后不超过 V，得到进程上界 P。默认 90% 在上界未被截断时约为 V 的 81%。四个同机进程各自按整机默认值计算会超订。进程上界也无法代替操作系统的资源隔离。
3. 每个 BE 独立计算预留 H、文件缓存 C 和布局池 B。`B = P − H − C`。headroom 和节点查询限制的百分比都以 P 为基数。缓存用整数字节。节点查询限制须大于零且不超过 B。实际可用池还会[随进程压力缩小](../administration/resources.md#worker-压力与进程保护)。
4. 每个文件系统另算安装包、日志峰值、临时目录、发布时的新旧两版和空闲空间。例有 40 GiB 可用，保留 12 GiB 系统余量、8 GiB 安装和替换、四个目录各 4 GiB，剩 4 GiB。目录若跨盘逐盘重算。对象存储容量另计。这里的文件缓存占内存，不能从磁盘预算扣减。

## 同机四进程

算例使用同一台 10 个逻辑 CPU、24 GiB 内存的主机，四个原生进程共享这些资源。假设为系统、Docker 中的对象存储和 Catalog 等共驻负载合计留 6 GiB，先观察实际峰值。其余 18 GiB 分给 4 个进程。CPU 规划为 FE 1 份，每个 BE 各 2 份，给系统和依赖留 3 份。下列线程设置只控制协调线程，未施加 CPU 隔离。

四份 `novarocks.properties` 都加入以下两行，已有同名键就替换。

<!-- example:budget all novarocks.properties -->

```properties
novarocks.runtime.mem-limit=5G
novarocks.runtime.coordination-runtime-worker-threads=1
```

仅三个 BE 的 `novarocks.properties` 另加一行。

<!-- example:budget be novarocks.properties -->

```properties
novarocks.runtime.cache.page-cache-capacity=536870912
```

FE 的 `config.properties` 设置单次查询跨执行进程的用户内存和包含可撤销内存在内的总内存上限。

<!-- example:budget fe config.properties -->

```properties
query.max-memory=3GB
query.max-total-memory=4GB
```

每个 BE 的 `config.properties` 单独设置预留和单查询节点上限。

<!-- example:budget be config.properties -->

```properties
memory.heap-headroom-per-node=25%
query.max-memory-per-node=1GB
```

| 每个 BE | 计算 | 字节 |
|---|---|---:|
| P | 5 × 0.9 GiB | 4831838208 |
| H | 4.5 GiB × 25% | 1207959552 |
| C | 512 MiB | 536870912 |
| B | 2.875 GiB | 3087007744 |
| 节点查询上限 | 1 GiB | 1073741824 |

在本机三个 BE 的管理端口分别查看 `/metrics`。`novarocks_memory_layout_bytes` 中 process、headroom、cache、pool 四个分量与表中一致。空闲时 `novarocks_memory_pool_capacity_bytes` 也为 3087007744。FE 用全查询限制，不能从 FE 端假定有同样一个节点池。

## 一台 FE 和三台独立 BE

假设 FE 主机能使用 8 个逻辑 CPU、16 GiB 内存，每台 BE 主机能使用 16 个逻辑 CPU、32 GiB 内存。Catalog 和存储在其他机器。保留 2 个 CPU 的调度余量，进程由编排层分别配 6 和 14 个 CPU。只在与此假设相符的角色上使用下列数值。

| 每台主机 | 可见内存 | 进程 P | 系统及其他进程余量 | H | C | B | 单查询节点上限 |
|---|---:|---:|---:|---:|---:|---:|---:|
| FE | 16 | 9 | 7 | — | — | — | — |
| 每台 BE | 32 | 27 | 5 | 6.75 | 2 | 18.25 | 8 |

表中单位均为 GiB。每台 BE 的 P 由 30 × 0.9 得到。三个节点的查询节点上限之和为 24 GiB，FE 将该查询用户内存限制在 18 GiB，含可撤销部分共 24 GiB。流量倾斜时单台 BE 仍可能先触发 8 GiB。不能把集群上限当作某台 BE 可用的额外容量。

FE 的 `novarocks.properties` 与 `config.properties` 分别加入下面两组。

```properties
novarocks.runtime.mem-limit=10G
novarocks.runtime.coordination-runtime-worker-threads=2
```

```properties
query.max-memory=18GB
query.max-total-memory=24GB
```

每个 BE 的 `novarocks.properties` 与 `config.properties` 分别加入下面两组。

```properties
novarocks.runtime.mem-limit=30G
novarocks.runtime.coordination-runtime-worker-threads=2
novarocks.runtime.cache.page-cache-capacity=2147483648
```

```properties
memory.heap-headroom-per-node=25%
query.max-memory-per-node=8GB
```

上述大主机数值是算例。把同一 BE 配置复制到只看见 24 GiB 的进程，27 GiB 会截为 24 GiB，H 变为 6 GiB，B 为 16 GiB。即使预检成功也没有验到 32 GiB 主机的容量。预检中的 mem-limit 可保留输入字符串，要看归一的预留字节和启动后实际布局。

## 从预检到真实查询

先备份目录，按[分角色预检](../configuration/lookup.md#声明角色和允许设置的角色)逐个检查。用同机配置的副本验证以下差异。

- 把节点查询上限放到 FE，得到 `unfulfilled-protection`。从 FE 删去这一行。
- BE 将 1GB 改成 3GB，超过 2.875 GiB，返回 `preparation-error`。只在副本将缓存改为 0，池变为 3.375 GiB，3GB 可以通过。对照后恢复原两项，禁止在配置文件里保留重复键。

静态配置重启对应角色才生效。检查[线程设置](../configuration/runtime-keys.md#novarocksruntimecoordination-runtime-worker-threads)、进程可见量和每个节点的指标后，在独占可写 REST Schema 中用新表执行下列语句。第四句是受控的失败例，请单独执行。

```sql
CREATE TABLE t (n INTEGER);
INSERT INTO t VALUES (1000000),(999999),(999998),(999997);
WITH SESSION query_max_memory_per_node = '128MB'
SELECT sum(length(rpad('x',n,'x'))) AS total_bytes FROM t;
WITH SESSION query_max_memory_per_node = '3MB'
SELECT sum(length(rpad('x',n,'x'))) AS total_bytes FROM t;
SELECT sum(length(rpad('x',n,'x'))) AS total_bytes FROM t;
SHOW SESSION LIKE 'query_max_memory_per_node';
```

本机 128MB 语句得到 3999994，3MB 语句得到 EXCEEDED_LOCAL_MEMORY_LIMIT，紧接着普通语句仍为 3999994。`WITH SESSION` 只影响这一句。该隐藏属性不会在 SHOW SESSION 中列出，最后空结果不能说明设置没有生效。用对应查询 ID 复核错误，工作量和实际峰值随计划而变。确认后执行 `DROP TABLE t`，需要撤销预算时恢复原文件、复检、重启并比较布局。
