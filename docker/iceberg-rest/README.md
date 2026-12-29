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

# Iceberg REST、对象存储与 Spark 测试环境

默认开发拓扑共用一个 `nr-fixture-shared` Compose 项目。工作树各自拥有
`runtime/local/env.sh`、`sql-test.toml`、FE/BE 角色目录、Spark 配置和本机运行数据。
默认宿主端口分别为 MinIO 28000、控制台 28001、stock REST 28002、MV REST 28003、Spark 28004。

## 从新工作树准备共享环境

在仓库根目录供给镜像并启动共享项目。第二个工作树用同样的项目名和
`--no-recreate` 启动时会保留原有服务。

```bash
fixture=docker/iceberg-rest
docker/fixture-inputs/provision.sh --consumer iceberg-rest --compose-env "$fixture/runtime/local/compose.env"
docker compose --env-file "$fixture/runtime/local/compose.env" -p nr-fixture-shared \
  -f "$fixture/compose.yml" up -d --wait --no-recreate
python3 "$fixture/generate-config.py"
source "$fixture/runtime/local/env.sh"
```

同一工作树可重新生成配置并保留既有的角色身份、端口和数据目录。
`spark-sql.sh` 的无参入口使用生成的 Iceberg v3 示例。传入文件时执行该文件原文。
Spark 和容器内 Trino 走所选 Compose 网络，宿主 FE/BE 走生成的宿主地址。

只运行默认用例时可以不准备 Spark。给 `provision.sh` 加 `--without-spark`，并在上面的
`up` 命令末尾写明 `rest rest-mv`，MinIO 随依赖启动。这样生成的 `compose.env` 没有
`SPARK_IMAGE`。运行依赖 Spark 的显式用例前，按完整命令重新准备。

使用相同 Compose 参数执行 `ps` 查看服务。维护者在升级窗口先执行 `down`
保留卷，再按新镜像供给结果执行 `up -d --wait`。清理工作树生成文件可单独执行，
共享容器和数据归共享项目。

## 需要独占项目的 SQL

### 阿里云 OSS 开发机

在已经配置 OSS 且预装两个 REST 镜像的 ECS 上，独占 MV SQL 可以直接复用同一任务的 OSS 配置和角色权限。确认独占项目空闲，使用共享项目的镜像清单生成两套端点。下列命令从仓库根目录执行，`NOVA_ENV_OBJECT_STORE_CONFIG` 指向本次任务的 OSS 配置文件。

```bash
fixture=docker/iceberg-rest
python3 "$fixture/generate-config.py" --with-exclusive --object-store-config "$NOVA_ENV_OBJECT_STORE_CONFIG"
(
  source "$fixture/runtime/local/env-exclusive.sh"
  docker compose --env-file "$NOVA_ENV_COMPOSE_ENV" -p "$NOVA_ENV_COMPOSE_PROJECT" \
    -f "$NOVA_ENV_COMPOSE_FILE" up --pull never --no-build -d --wait rest rest-mv
)
source "$fixture/runtime/local/env.sh"
```

独占项目使用单独的网络、卷和端口（29002、29003），仓库位于任务前缀下的 `fixtures/exclusive/`。SQL runner 将 `ice_rest` 绑定到独占 MV REST，并保留 stock REST 供能力检查。FE、BE 按各自角色取得 OSS 凭据。无需 MinIO 或静态密钥。此 OSS 模板不发布 hook 控制端口，声明需要该端口的显式用例会在预检时拒绝。窗口结束后，使用上面子 shell 中的相同参数将 `up` 及其后续参数换成 `down -v`，只清理本次创建的独占项目。

删除 schema 后仍可能有 OSS 文件。确认写者退出和目录回收后，按 SQL 回执的 `run_id` 和实际 schema 清理本次独占仓库子目录，或使用任务前缀的生命周期策略。

### 本地 MinIO

`nr-fixture-exclusive` 使用独立的网络和卷。MinIO、stock REST、带 hook 的 MV REST、
Spark 和控制端点分别监听 29000、29002、29003、29004、29005。先取得该项目的使用窗口，
再执行以下命令。开发运行按生成的独占端点使用已有项目。专用 CI 可显式启用
`--reset-exclusive-fixture`，只在选中独占成员时于实际调用前重置一次本项目。

```bash
docker/fixture-inputs/provision.sh --consumer iceberg-rest-exclusive \
  --compose-env "$fixture/runtime/local/compose-exclusive.env"
python3 "$fixture/generate-config.py" --with-exclusive
(
  source "$fixture/runtime/local/env-exclusive.sh"
  docker compose --env-file "$NOVA_ENV_COMPOSE_ENV" -p "$NOVA_ENV_COMPOSE_PROJECT" \
    -f "$NOVA_ENV_COMPOSE_FILE" up -d --wait
)
source "$fixture/runtime/local/env.sh"
```

只在本次独占窗口内需要干净数据时，用相同独占参数执行 `down -v` 再启动。
工作树的 `[exclusive_fixture]` 与标准 `[env]` 一起交给 SQL runner，项目的选择取决于实际成员条件。
带 hook、文档图的用例使用 MV REST，stock 能力拒绝仍走独占项目的 stock REST。
Spark 配置与 FE/BE 投影使用相应项目实际服务。

## 阿里云 OSS

按 [Linux 安装器](../../tools/dev/README.md) 准备同地域 OSS 与 RAM role。
手工准备时使用 `iceberg-rest-oss` 供给镜像与 Python SDK，传入该任务的绝对 OSS 配置路径，
生成脚本导出到 Compose 所需的环境。Spark 与 REST 走 S3 兼容地址，FE/BE 安装本角色的原生 OSS 端点和访问范围。

```bash
docker/fixture-inputs/provision.sh --consumer iceberg-rest-oss --platform linux/amd64 \
  --oss-sdk-python 3.12 --compose-env "$fixture/runtime/local/compose.env"
python3 "$fixture/generate-config.py" --object-store-config "$oss_config"
source "$fixture/runtime/local/env.sh"
docker compose --env-file "$NOVA_ENV_COMPOSE_ENV" -p nr-fixture-shared -f "$NOVA_ENV_COMPOSE_FILE" \
  up -d --wait --no-recreate
```

准备者配置临时 OSS 前缀的生命周期策略。标准基准数据与其他保留输入使用独立前缀。
普通 OSS 冒烟运行共享项目，选集见 [ECS 开发验证说明](../../tools/ci/aliyun_ci/README.md)。

## 已准备的输入与实际清理

- [标准 READY 数据集](../../tests/sql/fixtures/benchmarks/README.md) 由准备者显式生成或导入并深检。runner 读取当前选中比例的 READY 一次，按原 manifest 注册并读回，在清理时解除登记。
- [HMS 手工准备](../iceberg-hive/README.md) 使用独立的 HMS 项目，保留准备输入中的快照和唯一名称。异常清理由准备者执行。
- [参照输入供给](../fixture-inputs/README.md) 继续使用仓库声明。镜像命令使用 `--pull never`，非镜像输入由显式结果路径绑定。
- [System runner](../../tests/system-test-runner/README.md) 按场景拥有私有 REST，默认 MV 恢复及表维护场景使用所选对象存储，在 ECS 上按场景使用任务 OSS 的独立前缀。普通 SQL 完成 case/suite 清理后，按本次运行前缀尽力清理普通 REST schema，再实际退出所拥有的角色。

## 旧项目的一次性人工清理

旧 `nr-fixture-machine` 与本项目并存时，先结束仍用旧项目的运行并保留所需数据。
维护者执行以下命令盘点旧项目实际资源，按已确认的 ID 删除容器、网络和待废弃卷。
标准数据须先按 [READY 数据集说明](../../tests/sql/fixtures/benchmarks/README.md) 确认保留或导入。

```bash
old_project='label=com.docker.compose.project=nr-fixture-machine'
docker ps -a --filter "$old_project"
docker network ls --filter "$old_project"
docker volume ls --filter "$old_project"
docker rm -f "$old_container_id"
docker network rm "$old_network_id"
docker volume rm "$old_discardable_volume"
```

保留回执后，可将 `${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/fixture-machine` 和
旧工作树 `docker/iceberg-rest/runtime/current` 移到独立归档目录。新入口只使用
`runtime/local`。归属规则见 [ADR-0323](../../docs/adr/ADR-0323-consume-documented-sql-fixture-inputs.md)。

## External-Engine MV Read Interop

公开物化视图（V）保存 SQL、解析环境、列声明和结果存储表（S）的指针。S 保存可见结果列。
聚合物化视图还使用私有状态表（T），已发布的 S 记录引用本次计算确认的 T 快照。
普通 Iceberg 表按所选快照对应的 schema 呈现列，旧的隐藏列和应用键属性不参与列筛选。

其他引擎能否识别 V、解析存储指针、正确读取 S 并处理刷新状态，取决于其 catalog 与
连接器能力。本环境尚未完成跨引擎物化视图互读验收。直接扫描 S 不能证明公开视图语义、
新鲜度或改写资格。请通过 NovaRocks 管理和刷新物化视图，避免直接修改 S 或 T。

Linux 新开发节点的显式安装入口见 [Linux 环境准备](../../tools/dev/README.md)。Codex setup 显式供给镜像并生成本工作树配置。服务的启动沿上文 Compose 命令执行。
