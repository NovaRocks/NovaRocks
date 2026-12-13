# rest-mv 构建配方

本 fixture 从 Apache Iceberg 1.10.1 官方源码发布包完整构建 REST adapter，运行 base 与 stock REST 相同。它仅用于验证固定 MV 提案版本的 `storage-table` 保存合同。

## 固定来源

- 源码：`apache-iceberg-1.10.1.tar.gz`，commit `ccb8bc435062171e64bc8b7e5f56e6aed9c5b934`，SHA-1 `09690aa963fd38cefdba69a0d4c7b4eabe0d9ed1`，9216396 字节。下载字节已对照 Apache 发布的 SHA-512。
- 规范：[apache/iceberg#11041](https://github.com/apache/iceberg/pull/11041)，commit `f14886bb4c54d3e292df85161a0250fbb9ae6d12`。
- PoC：[apache/iceberg#9830](https://github.com/apache/iceberg/pull/9830)，commit `bb460f9a9493ceef13d10b6afbf0ee677b8f3a37`。提取时核对 PR head，与补丁中声明的 commit 一致。
- builder：官方 Gradle 8.14.3 + JDK 17，原生平台 `linux/amd64` / `linux/arm64`；推荐版本与平台由 `docker/fixture-inputs/versions.json` 声明，不锁定运行环境 digest。直接调用镜像中的 Gradle，避免源码包 `gradlew` 下载未校验的 wrapper JAR。
- 运行 base：推荐清单中的 `iceberg-rest`。最终镜像只覆盖 adapter JAR，继承用户、环境与启动方式。

## 补丁

| 补丁 | 来源及目的 |
|---|---|
| `0001` | 移植 PoC 的 6 个服务端类与解析测试；`fromJson` 保留 1.10.1 的 JsonUtil 调用形式。没有移植 Spark 或 refresh-state。 |
| `0002` | 本地规范修正：版本等价判断包含 storage-table；仅修改指针产生不同版本。 |
| `0003` | 本地规范修正：显式 null 与缺失字段同为普通 view；写出省略 null，非法非空形状仍拒绝；测试 servlet 将请求解析错误映射为 HTTP 400，实际 Reader I/O 错误仍向上传递。 |

显式供给的 `--artifact-url-prefix ORIGINAL=TRANSPORT` 也通过 recipe 声明的 `artifact_url_prefix_build_arg` 传给此构建。`transport.init.gradle` 在原 Gradle 命令执行前监听 settings/pluginManagement、buildscript 和 project Maven 仓库，仅改写匹配的目录 URL，未匹配仓库和原顺序保持不变，不额外加入 fallback。Maven Central 与 Gradle plugin portal 可分别选择镜像，完整参数见 [fixture 输入来源](../../fixture-inputs/README.md)。该 JSON 只存在于 builder 阶段，运行镜像不继承它；版本和校验元数据不因传输位置改变。

构建执行 `TestViewVersionParser`、`TestViewMetadata` 和 `TestRESTCatalogServlet`，然后构建 `:iceberg-open-api:shadowJar`。依赖与插件使用仓库内 `verification-metadata.xml` 的 SHA-256 严格校验；缺失或不符即构建失败。Gradle 使用 2 个 worker、1536 MiB heap；构建资源实测记录在实施计划。

源码包报告 `1.10.1`，stock JAR 的版本串为 `1.11.0-SNAPSHOT`，二者的源码 commit 同为 `ccb8bc43`。比较普通行为时忽略版本串、UUID、时间戳和位置。

## 退出条件

Iceberg 官方 REST fixture 发版并通过本配方的合约与生命周期检查后，切换到官方产物并删除源码构建和补丁。stock 对照保留为明确固定的旧版本。

## 运行与端点

按 [共享和独占项目说明](../README.md) 准备所需服务。共享与独占项目都包含
stock REST 和 MV REST，两个 catalog 使用各自 SQLite 卷。stock 和 MV 的宿主端口、
实际 warehouse 与 Spark 的容器端点来自所选项目的 `env.sh`。

## 合约与生命周期检查

```bash
python3 docker/iceberg-rest/rest-mv/probe.py contract --env-file docker/iceberg-rest/runtime/local/env.sh
```

`contract` 创建带随机后缀的 namespace，检查创建、只改指针的新 version、历史、显式 null 和普通 view/table 行为；stock `rest` 必须丢弃 `storage-table`。探针在 `finally` 中清理本次对象，清理失败保留为环境错误，不打印凭证，也不重启服务。它是显式业务合约探针，普通 CI 不在准备阶段自动调用；只有明确选择相应验证时才运行。

`lifecycle` 还检查非法形状返回 400、对象存储 metadata 与 REST 读回的一致性，以及重建 `rest-mv` 容器后 UUID 与历史仍可读取。在独占窗口把 `env-exclusive.sh` 传给探针，它使用同一项目的 Compose 定义重建 MV REST。

```bash
python3 docker/iceberg-rest/rest-mv/probe.py lifecycle --env-file docker/iceberg-rest/runtime/local/env-exclusive.sh
```

`parity` 用于参考构建；将输入的 `NOVAROCKS_ICEBERG_REST_MV_URI` 指向使用同一配方、去掉补丁的参考镜像，然后检查普通行为与 stock 相同，并且同样丢弃字段：

```bash
python3 docker/iceberg-rest/rest-mv/probe.py parity --env-file /path/to/reference/env.sh --expect-dropped
```

`--expect-dropped` 仅用于 `parity`。退出码为 0（通过）、1（合约不符）、2（环境或参数错误）；保留实际结果与清理事实，不借历史 BOM exit 75 改判为环境前检 BLOCKED。

## 依赖校验文件维护

源码基线、补丁或构建任务改变时，运行：

```bash
docker/iceberg-rest/rest-mv/update-verification-metadata.sh \
  --artifact-url-prefix https://repo.maven.apache.org/maven2/=https://maven.aliyun.com/repository/public/ \
  --artifact-url-prefix https://plugins.gradle.org/m2/=https://maven.aliyun.com/repository/gradle-plugin/
git diff -- docker/iceberg-rest/rest-mv/build/verification-metadata.xml
```

工具通过 provision 的 `--context-only rest-mv` 组装同一构建上下文，执行 Dockerfile 的 `verification-metadata-export` 目标，并用 `--refresh-dependencies` 重新解析父 POM，避免热缓存遗漏校验条目，再将结果写回 `build/verification-metadata.xml`。它按推荐配方取得缺失的 base 和源码输入并联网解析依赖；不发布消费准入 BOM/READY，也不改写 derived image 别名。可选参数为 `--image-source NAME=REPOSITORY`（可重复，显式选择推荐镜像的下载仓库）、`--artifact-url-prefix ORIGINAL=TRANSPORT`（可重复）和 `--docker-pull-timeout-seconds <seconds>`。维护入口与 provision 共用同一前缀校验和 recipe ARG 作者；context-only 下载及 metadata 构建消费相同映射。镜像不做环境 digest 比对；源码 artifact 与 Gradle 依赖的严格内容校验继续保留。

维护者审查新增依赖、插件、来源与校验和后提交变更。正常 provision 使用严格校验，缺项或不符即失败；BuildKit 的 `/home/gradle/.gradle` 缓存可在严格校验下复用。修改探针或本 README 不改变构建身份；`build/` 中全部文件仍属于构建 recipe 的定义输入。

## 服务维护

共享日常启动保留原容器，升级由维护者安排窗口。合约探针清理自身唯一 namespace，
生命周期探针只操作所选独占项目。旧环境的资源清理参见 [fixture 文档](../README.md)。
