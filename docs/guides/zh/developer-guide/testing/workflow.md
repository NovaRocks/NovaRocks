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

# 测试流程与结果判读

[开发者手册](../README.md) · [按改动选择测试](README.md) · [测试治理](test-governance.md)

从仓库根目录运行下面的命令。首次使用请先完成[构建与首次验证](../getting-started/README.md)中的工具准备。下表按需要的证据选择入口。各层判定见[测试治理](test-governance.md#四层验证与证据组合)。

| 要回答的问题 | 从哪里开始 | 结果能说明什么 |
|---|---|---|
| 这次改动影响了哪些行为？ | [开发验证](#开发验证) | 目标版本上按影响和声明选中的检查是否完成 |
| PR 上的绿勾覆盖了什么？ | [GitHub 检查](#github-检查) | 该次事件实际执行的工程检查、静态文档检查和参考资料比对结果 |
| 这个提交的常规用例是否通过？ | [手动默认回归](#手动默认回归) | 默认 Rust、System 和 SQL 等阶段的结果 |
| 还有哪些成员或模式没有验证？ | [核对全量覆盖](#核对全量覆盖) | 对照原生清单查缺项。当前没有一条命令能给出联合全量通过的结论 |

## 开发验证

改动过程中，先用 [Rust 测试入口](rust-test-organization.md) 或[行为对应的用例](README.md)复现问题。只想看一个包有哪些 Rust 测试，可以运行下面的命令。普通 Rust 单测无需启动 Docker 服务。Rust 文档测试另用 `tools/ci/dev-test.sh doc`。

```bash
tools/ci/dev-test.sh list -E 'package(novarocks-memory)'
```

交付前，确认本地 `origin/main` 是预期的比较基线。把已确认的 [`novarocks-verification` 声明](test-governance.md#功能声明发现与开发入口)中的 JSON 保存为文件，将 `decl` 设为该文件的绝对路径。为这次尝试新建目录，预览选择。

```bash
mkdir -p logs/experiments/verification
attempt="$(mktemp -d "$PWD/logs/experiments/verification/attempt-XXXXXXXX")"
evidence="$attempt/dev"
tools/ci/dev-verify.sh plan --base origin/main --root "$evidence" \
  --declaration "$decl" > "$attempt/selection.json"
```

`plan` 会准备程序并列举测试，无需部署外部服务。命令成功后，先读 `selection.json`。Rust 根据变更路径、包和反向依赖选择。SQL 和 System 根据[功能目录](../../../../../tests/functional-catalog/README.md)及修改过的测试输入选择，可能命中默认集合之外的成员。

核对选择理由、暂停项、移交全量的模型和所需环境。只有选中的用例需要外部输入时，才按 [SQL 输入要求](../../../../../tests/sql/README.md#原生运行与输入)或 [System 场景声明](../../../../../tests/system-test-runner/README.md#声明与收束材料)准备服务、数据和角色配置。缺少必需输入时记录缺口，保留原选择。

```bash
prepared="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["prepared"])' "$attempt/selection.json")"
tools/ci/dev-verify.sh run --base origin/main --root "$evidence" \
  --declaration "$decl" --prepared "$prepared"
```

只有当前工作树最近一次成功准备且源码仍匹配时才能复用 `--prepared`。源码或声明发生变化时重新预览。执行后记录输出中的 `run_id` 和 `composition` 路径，再按实际情况处理。

| 情况 | 下一步 |
|---|---|
| 某一侧没有完成 | 核实原调用已经退出，资源已清理，选择和准备仍有效，再用 `tools/ci/dev-verify.sh resume --root "$evidence"` 续跑。已完成的一侧沿用原记录。 |
| 只需重读本次普通结果 | 用 `tools/ci/dev-verify.sh compose --root "$evidence"`。查旧运行另加 `--run-id`。核对 `status`、`delivery` 和未完成项。 |

开发组合保留常规 Rust、命中的其他重项和 doctest。Loom 和 Miri 只由全量回归运行。开发组合中的 `joint_full_regression=NOT_RUN` 说明此次没有执行联合全量。

完整的参数和材料说明见[开发选测与结果组合](../../../../../tools/ci/README.md#development-selection-and-evidence-composition)。`NO_OBLIGATIONS` 表示本次没有应跑项，即使进程退出码为零，也没有测试通过的证据。

## GitHub 检查

打开 PR 的 Checks，先看事件和受测提交，再看实际运行的步骤。普通 PR 当前会看到以下检查。

- [工程检查](../../../../../.github/workflows/admission.yml)只处理 PR。`precheck` 运行格式检查，`rust-checks` 依次检查锁定的 Cargo 元数据、依赖政策、未使用依赖和 Clippy。两者各自按 PR 编号取消旧作业。结果不包含 nextest、doctest 或回归。
- [文档链接](../../../../../.github/workflows/docs-links.yml)按自身事件运行。`docs-links` 检查静态引用及已提交的参考资料。`docs-reference` 编译产品，比对配置、会话、函数和普通表属性的生成页，按 PR 编号取消旧作业。教程查询需要另行验证。检查是否阻止合入取决于仓库规则。

## 手动默认回归

由维护者选定提交，核对工作树、磁盘、[Docker 环境](../../../../../docker/iceberg-rest/README.md)、服务授权和数据。使用 cross-process 1 FE + 3 BE，各批沿用原生启动配置。共享服务可能跨轮保留。每次选下面一行运行。

```bash
tools/ci/local-full-ci.sh --scope default
tools/ci/local-full-ci.sh --scope default --collect-all
tools/ci/local-full-ci.sh --scope full --sql-config "$NOVAROCKS_SQL_TEST_CONFIG"
tools/ci/local-full-ci.sh --scope full --sql-config "$NOVAROCKS_SQL_TEST_CONFIG" --collect-all
```

全量命令会消费本轮 HMS 授权。先加载准备好的角色目录、服务环境和 [HMS 环境](../../../../../tests/sql/fixtures/iceberg-hms/README.md)，使用独有名称对和指向本轮回执的 TOML。显式传入 `--sql-config` 时跳过本地供给、启动和配置生成。SQL 按文件所在目录解析相对引用，System 保持原环境。省略该参数仍走常规准备路径，即使环境中有旧回执，整轮到达 HMS 时也会拒绝。

省略 `--scope default` 也可发起默认回归。工程检查、常规 nextest 和 doctest 后，脚本用同一份 `rust/inputs` 核对 ignored 归属、选择器及 SQL 和 System 声明，结果在 `declarations.json`。默认回归接着跑默认 System 和 SQL，不准备 Spark 镜像，也不启动 Spark 容器。依赖 Spark 的互操作用例只在全量或显式选择时运行。全量在声明检查后追加模型，再执行全部未暂停的 System 和 SQL。

`--collect-all` 只改变遇到普通断言失败后是否继续收集。选集和通过条件不变。范围、拓扑与实际执行见 `summary.md`。例如：

- 有效登记精确匹配 SQL 错误码，且没有其他失败、缺批和清理问题时，默认可通过。核对分类依据和原始非零退出。全量仍判失败。
- 场景退出 0 却缺少 shutdown 记录，两个策略都停止。先核实资源归属与清理情况，再考虑复验。
- 全量按原生声明逐套派发全部活动 SQL 成员。只有同一轮内每个成员有一次有效执行并完成必要收尾，才能确认 SQL 覆盖完整。System 先对整组选集执行原生预检，再按注册顺序逐项监督。查看 `system/dispatch.json`、`system/input-issues.json` 和各项的进程与资源收尾。收集模式只在确认单纯断言失败且退出与清理完整时继续。
- 缺输入时查看 `sql/input-issues/` 和对应套件日志。预检拒绝、传输故障或必要清理未确认都会阻断续收。按原始名称确认清理后，用新的输入和目录复验，另记结果。

局部诊断单独调用。`--cargo-only` 运行工程和常规 Rust 批次及声明检查，不启动产品集群。指定 `--suite`、`--all-discovered`、非默认 `--tier`、跳过项、单阶段、重分类或改变拓扑与 profile 时，不能再请求整轮范围或收集。检查 `SQL_CLUSTER_MODE`、`SQL_CLUSTER_SIZE`、`NOVA_CI_SYSTEM_CLUSTER_SIZE` 和命令行最终生效值。`--tier full` 仍是普通 SQL 默认档位。

## 核对全量覆盖

打开手动入口打印的 `summary.md`，从 Coverage 表进入同目录的 `coverage.json`。`Full increment` 表示全量比默认多出的活动成员。某域未列举成功时数量为 `unknown`，可以继续查看已经取得的调用。局部 `--cargo-only` 即使列举了 SQL 和 System，也没有要求执行它们。

在 `members` 中按完整身份查看 `required`、`selected` 和 `state`。用 `observations` 里的 `invocation_id` 找到 `calls` 中的批次、终态和 `refs` 原件。一次断言失败可以有完整记录。成员有结果但缺少批次收尾或调用终态时，仍有覆盖缺口。工作区 doctest 单列一次，不能加进 nextest 用例数。

普通 `dev-test.sh`、手动常规批次和阿里云常规 nextest 跳过内嵌 Loom，但正常编译仍可能构建其依赖。全量用本轮程序单独选中内嵌模型，再按专用脚本运行 Control Runtime、Resource API 和 Memory 的 Loom 及 Memory 的 Miri。先清除外部 `LOOM_*` 覆盖，准备离线依赖、nightly、miri、rust-src 和可用的离线标准库。核对 `rust-loom/`、`models/` 与 `invocations/`，缺工具或缺运行记录都不能通过。

全量要求在同一版本的同一轮运行中验证所有未暂停成员和必需模式。默认回归完成后，可以从以下三处核对还缺什么。涉及外部服务或特殊权限的范围要先核对授权，例如 [`iceberg-hms` 的运行条件](test-governance.md#构建选择与控制授权)。

| 领域 | 怎么核对 |
|---|---|
| SQL | 查看[原生用例分类](../../../../../tests/sql/correctness/README.md)和各套件的 `suite.toml`。默认的 `--tier full` 仍限常规用例。`--all-discovered` 扩大 SQL 选择，不会自动加入显式 System 场景。 |
| System | 按 [System 运行指南](../../../../../tests/system-test-runner/README.md)对照 `--list-default` 和 `--list`。后者还包括显式和暂停场景。核实所需程序、拓扑和权限后，用 `--only` 定向复验可执行的场景。 |
| Rust | 对照普通 nextest 成员、doctest、内嵌模型和[专用验证阶段](../../../../../tools/ci/README.md#development-selection-and-evidence-composition)。普通程序通过无法证明专用 Loom 构建或 Miri 解释执行也通过。 |

`sql/dispatch.json` 记录已结束调用。对照 `coverage.json` 的逐成员原因、原始失败和最后停止位置。历史比较先核对原件，再比较成员实际使用的发布、镜像、会话和断言。查询 ID、实测更新行数和提前停止进度只用于解释。缺少绑定或故障来源的旧记录不能定位首次产品失败。

例如 [`analytic` 套件](../../../../../tests/sql/correctness/analytic/suite.toml)同时包含常规窗口用例和两个显式穷举矩阵。`analytic_test_basic_window_function` 与 `analytic_test_basic_window_function_2` 标有 `explicit_only = true`，需要三个真实 BE。默认回归成功时，这两个矩阵仍可能没有运行。具备相应环境后，`tools/ci/local-full-ci.sh --suite analytic` 会在 SQL 阶段包含它们。该命令仍会执行前面的准备和检查。另一次专项复验应独立记录，原轮次的范围保持不变。

例如 `sql-case:analytic/analytic_test_basic_multi_window_function` 返回错误行，默认轮次的有效登记允许继续，下一套件初始化失败。先在 `first_faults` 找到原始错误及调用，再读 `decision` 核对当时的处置。下一套件的多条 `suite_init_failed` 只对应一次初始化故障，未运行的成员没有执行失败。分别查看 `first_blocker` 和 `outcome.stop`，收集模式下两处可能不同。全量若提前停止，后续矩阵仍有覆盖缺口。只有旧轮次尚未接入的显式成员会显示为 `unconnected`。

## 记录和复验

1. **确认版本和范围。** 开发验证查看 `$evidence/runs/<run_id>/selection.json` 和命令返回的组合文件。手动回归从脚本打印的 `logs/ci-full/<运行目录>/summary.md` 开始，核对 `source-start.json` 和 `source-end.json`。提前停止时说明缺失的材料。
2. **找到第一个失败。** 查看对应的原生输出，例如 `rust/execution-index.json`、SQL 的 `*.results.jsonl` 或 System 场景目录。收集模式还要看 `collection.json`，分别确认执行结果和退出清理。`tools/ci/local-full-ci.sh --from "$original"` 只重判原运行目录的 SQL。每次报告另存于 `logs/ci-reclassify/`，分别注明原来源、原范围和本次政策。历史记录缺少的字段标为未知。报告不会修改原始摘要，也不代表整轮通过。
3. **说明还有什么没测。** 记录受测提交、命令、实际成员与模式、结果、清理和材料路径。暂停注明原因，缺少前提或没有执行的部分记为 `NOT_RUN`。复验注明条件变化并保留首次失败。没有本轮完整材料时，联合全量仍记为 `NOT_RUN`。

已有预期的错误行可按观察的 `batch`、`failure.statement_index` 和 `attachments` 定位。在本轮根目录打开标为 `difference` 的相对目录，分别查看 `expected.result`、`actual.result` 和 `diff.txt`。同一语句重复失败要按调用找各自的目录。诊断快照、部分材料、缺件和外置目录分别标记。显式指定的外置目录不会自动随轮搬运。保留整个目录的相对结构和原有权限，日志、配置及结果行可能含敏感信息。搬迁后先做一次只读检查。

```bash
tools/ci/regression-report.sh --run "$original"
tools/ci/regression-report.sh --run "$original" --history "$previous" \
  --history "$archive" --retest "$rerun" --fix "$fix_commit" --output "$new_directory"
```

在仓库根目录执行。把 `original` 和 `rerun` 设为具体运行目录，`previous` 和 `archive` 可分别指向单轮和存放多轮的父目录。省略 `--history` 时只读指定轮次。复验和修复引用可省略。`--output` 指向输入之外的新目录，默认在 `logs/ci-report/` 下独立保存。命令成功表示完成读取与输出，原轮结论以当时的退出和证据为准。新报告生成失败时保留手动入口原判定，返回原件排查。

比较结果从新目录的 `summary.md` 和 `comparison.json` 阅读。先核对测试定义、必要输入、条件和清理，再看可比观察的时间与来源。假设 A 在 DOP 5 通过，B 未跑，C 在 DOP 6 通过，D 在 DOP 5 失败。若 A 是 D 的祖先且其他条件一致，可见区间为 `(A,D]`。从 A 分出但未合入 D 的旁支失败不参与定界。没有本地 Git 对象或顺序不明时只能看观察。之后 E 的同条件复验通过会单列，D 的原失败和问题登记保持原样。

有关已知失败、取消与复验的判定见[失败与结论边界](test-governance.md#失败与结论边界)。
