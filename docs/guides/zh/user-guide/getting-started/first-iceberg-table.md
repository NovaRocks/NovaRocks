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

# 写入第一张 Iceberg 表

[第一次运行](README.md) · [Catalog](../connectors/iceberg/catalog.md) · [存储](../storage/README.md)

把入门例子的三笔销售额分两次写入。第一次插入后取得快照 ID，用它检查第二次追加是否改变了历史。使用可写的 Iceberg REST Catalog，Hive Metastore 在 NovaRocks 中只读。

## 准备数据湖

已有 REST 和 S3 兼容存储时，准备有权限的测试命名空间前缀，设置下节列出的四个环境变量，并核对地域、访问方式和认证。此例使用本地无认证 REST 和静态 S3 凭据。使用 OAuth2 或凭据下发时先看[认证要求](../connectors/iceberg/catalog.md#rest-认证)。

本机从零开始需 Docker Compose v2、Python 3 和 Bash。停止入门进程，保留原终端的 `RUN`、`BIN` 和两个角色目录。在仓库根目录准备[共享环境](../../../../../docker/iceberg-rest/README.md#从新工作树准备共享环境)。这里的 Compose 还会启动 Spark，本例无需用它导入数据。

```bash
fixture=docker/iceberg-rest
docker/fixture-inputs/provision.sh --consumer iceberg-rest --compose-env "$fixture/runtime/local/compose.env"
docker compose --env-file "$fixture/runtime/local/compose.env" -p nr-fixture-shared \
  -f "$fixture/compose.yml" up -d --wait --no-recreate
python3 "$fixture/generate-config.py"
```

已有共享服务时不要重建。使用现成的有效 `env.sh`，或先[恢复自定义端口和凭据](../performance/ssb.md#2-准备-ssb-sf1)再生成。宿主默认的 MinIO 和 REST 端口为 28000、28002，实际映射以本机项目为准。容器中要用同一网络内的可达地址，如 `http://minio:9000`、`http://rest:8181`。

## 为每个角色安装 lake

在终端一执行。共享服务的环境文件也定义内部密钥，以下保留快速入门用的那一份。自备服务跳过第一个代码块，另行设置 `NOVAROCKS_ICEBERG_REST_URI`、`AWS_S3_ENDPOINT`、`AWS_S3_ACCESS_KEY_ID` 和 `AWS_S3_SECRET_ACCESS_KEY`。不要把值粘贴到日志。

```bash
original_secret=$NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET
source docker/iceberg-rest/runtime/local/env.sh
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=$original_secret
unset original_secret
```

为 FE 和 BE1 安装 `lake`。已有三个 BE 时，先停止本次实例，把下一段的循环改成 `for role in fe be1 be2 be3; do`。每个参与的 BE 都需要一致的公开定义和各自的凭据。

```bash
for role in fe be1; do
  mkdir -p "$RUN/$role/catalog"
  cat > "$RUN/$role/catalog/lake.properties" <<'EOF'
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=${ENV:NOVAROCKS_ICEBERG_REST_URI}
fs.s3.enabled=true
s3.endpoint=${ENV:AWS_S3_ENDPOINT}
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:AWS_S3_ACCESS_KEY_ID}
s3.aws-secret-key=${ENV:AWS_S3_SECRET_ACCESS_KEY}
EOF
done
```

文件名决定 Catalog 名称。FE 要访问 Catalog 和规划所需的元数据，BE 要能打开实际数据文件。两者都通过自身的环境取值。选择一种方式启动。使用入门的组合进程时，在终端一运行下列命令并等待两个角色就绪。

```bash
"$BIN" all-in-one --coordinator-etc-dir "$RUN/fe" --worker-etc-dir "$RUN/be1"
```

使用独立进程时，跳过组合启动，按[部署教程](../deployment/README.md#启动两个进程)预检、启动并查看成员。已有三个 BE 时，只执行扩容一节的第二个代码块启动 BE2、BE3，确认三台都可调度。两种方式都能使用下方查询。

终端二沿用入门页下载的 `CLI`，在 Bash 中逐段执行，每步成功后再继续。若创建命名空间时提示已存在，换一个名称，不能删除已有对象。

```bash
FE=http://127.0.0.1:18040
NS="guide_$(openssl rand -hex 6)"
T=lake.$NS.sales
sql() { "$CLI" --server "$FE" --user root --output-format TSV --execute "$1"; }
sql 'SHOW CATALOGS'
echo "$NS"
```

## 两次写入和一次历史查询

确认能看到 `lake`。新表只有第一次插入产生的一个快照，故可直接读取其 ID。用双引号包围元数据表名，Shell 中的反斜杠保留 SQL 所需的双引号和美元符号。

```bash
sql "CREATE SCHEMA lake.$NS"
sql "CREATE TABLE $T (region VARCHAR, amount INTEGER) WITH (format_version = 3)"
sql "INSERT INTO $T VALUES ('Asia', 100), ('Europe', 200)"
SNAP=$(sql "SELECT snapshot_id FROM lake.$NS.\"sales\$snapshots\"")
echo "$SNAP"
```

`SNAP` 应为单个整数，来自本次写入。保留它，继续执行以下命令。

```bash
sql "INSERT INTO $T VALUES ('Asia', 300)"
sql "SELECT region, sum(amount) FROM $T FOR VERSION AS OF $SNAP GROUP BY region ORDER BY region"
sql "SELECT region, sum(amount) FROM $T GROUP BY region ORDER BY region"
```

| 查询 | Asia | Europe |
|---|---:|---:|
| 第一次写入的快照 | 100 | 200 |
| 当前表 | 400 | 200 |

如果表里已有多个快照，先[核对历史及父子关系](../connectors/iceberg/metadata-tables.md)，不要把多行结果直接放入 `FOR VERSION AS OF`。

## 排查读取失败

- 能看到 `lake`，但提示 `0 match its catalog placement`。检查合格 BE 是否真的安装了与 FE 匹配的 `lake.properties`，补齐后重启对应节点。
- BE 已获得任务，读取阶段报 `Dependency failure`。核查出错节点到对象存储的地址、地域和访问权限。这个错误也可能有其他原因，结合 Worker 日志和请求时间定位。修复后执行 `sql "SELECT region, amount FROM $T ORDER BY region, amount"`，应读到三行。仅列出 Catalog 不能证明数据文件可读。

## 清理

还可以在清理前把读表测试从本机组合进程切换到独立集群。保留终端二的 `NS`、`T`、`SNAP` 和 `sql`，在终端一停止原进程，按[构建与安装](../deployment/README.md#构建与安装)复用现有两个目录和当前数据服务。按[扩容](../deployment/README.md#扩至三个-be)准备 BE2、BE3，启动它们前分别复制 `be1/catalog/lake.properties` 到各自的 `catalog/`，并在有凭据的终端启动。确认三个 BE 合格后，重做上面两条 SELECT，结果应该保持一致。

如需继续做维护或诊断实验，暂时保留表。完成后仅对本次成功创建的对象执行以下命令。

```bash
sql "DROP TABLE $T"
sql "DROP SCHEMA lake.$NS"
```

按原方式停掉本次进程。保留共享服务、已有库表和底层仓库。下一步可学习 [UPDATE 和 MERGE](../connectors/iceberg/dml.md)、[分支与标签](../connectors/iceberg/branches-and-tags.md)及[时间旅行](../connectors/iceberg/time-travel.md)。
