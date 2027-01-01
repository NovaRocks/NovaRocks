---
name: novarocks-aliyun-ecs-dev
description: "Run NovaRocks Linux checks listed in an approved plan or explicitly requested by the user on a task-scoped Aliyun ECS (Ubuntu 24.04 amd64). Reuse and extend the same instance while work remains, verify committed candidates, retrieve evidence and release compute at task completion. Other verification runs natively on local macOS."
---

# NovaRocks 阿里云临时开发机

## 何时使用

NovaRocks 的开发与验证默认在本机 macOS 上原生进行，见仓库 `AGENTS.md` §7.3。按 workbench 开发工作流契约第 8.9 节，
plan 不指定运行环境。只有两种情况使用本 skill：获批 plan 在某任务的验证列中列出了 **Linux 加测点**，或用户在对话中
明确要求 Linux 验证。

- 只运行加测点列出的测试。Rust 加测点用 `--rust-filter` 选出列出的测试；plan 明确要求 Linux 完整批次时才跑完整
  nextest。SQL/System 加测点在同一实例上用原生入口，只跑列出的用例。
- 本机已覆盖的验证点不在 Linux 上重复。加测结果与本机结果分别报告，Linux 通过不替代本机必需项。
- 执行中发现未列出的平台依赖时，先在执行记录中写明触发条件与理由，再增加加测点。

## 开发机与任务

一个子任务独占一块工作盘，同时至多使用一台 ECS。多个候选复用工作盘和 Cargo `target/`。默认在本地任务 worktree 编辑、评审、提交，远端按完整 SHA 验证。尚未推送的本地提交也可以验证。

**开发、排障或验证尚未完成，预计剩余时间不够就[原机续期](#原机续期)。不要为了延长时间先释放再换机。** 已授权用机的任务可按剩余工作量多次续期，遵守用户明确给出的费用和时间上限。始终保留自动释放，任务完成后及时收尾，不为闲置等待循环续期。

预装系统镜像提供默认 CI 所需工具。部署顶层 `preparation_sha` 单独固定运行时脚本的完整 Git 提交。切换脚本无需重新制镜，重连和换机沿用原申请。`--sha` 单独指定待测源码。

独立开发机默认走阿里云 Cargo 镜像。镜像出错时保留原始错误，禁止自动切源。显式选择与换机规则见[开发机 Cargo 源](references/controller.md#开发机-cargo-源)。

- **需要新开发机**时，用下文的 `dev-run`。第一次调用会申请计费实例并运行所选测试。先确认本次任务已授权申请。从授权部署配置读取模板 ID、数字版本、镜像 ID、工作盘和自动释放期限。独立盘部署直接使用指定的预装镜像，无需等待镜像资格报告。启用独立盘时先按[控制端说明](references/controller.md)核实无数据盘的计算模板。已有任务沿用原申请记录。
- **用户已给出实例 ID** 时，先核对它是否属于已有托管任务。托管机按原任务名接回；手动申请的机器直接用 Workbench 登录。登录、传代码和编译诊断见[在已有 ECS 上开发](references/workbench.md)。
- 只需完整 Rust 批次、并希望每批自动回收实例时，可以选仓库的 G16 `local-run`。多轮开发使用以下 `dev-*` 命令。指定的 Ubuntu 24.04 共享 MinIO 节点按 [Linux 开发环境](../../../../../tools/dev/README.md#ubuntu-2404-与本机-minio) 准备。

## 从本机提交第一轮

首次使用先看[控制端、模板与镜像配置](references/controller.md)。在本地候选 worktree 的 Bash 中，把 `controller_repo` 设为可信控制端 checkout、`operator_python` 设为其 venv 的 Python、`dev_config` 设为本部署的非秘密 JSON，三者都用绝对路径。新任务按控制端说明核实已授权的模板 ID 和固定数字版本，独立部署使用 OSS。`task` 原样使用 Workbench 任务名，保留大小写和必要后缀，后续各轮沿用。首次申请前确认独立工作盘的使用及按核实源码改名已获授权。

```bash
repo=$(git rev-parse --show-toplevel)
: "${controller_repo:?set the trusted controller checkout}"
: "${operator_python:?set the operator Python executable}"
: "${dev_config:?set the dev-task deployment JSON path}"
: "${task:?set the task name}"
evidence="$repo/logs/experiments/aliyun-ecs/$task"

cloud() (
  cd "$controller_repo/tools/ci" || exit 1
  "$operator_python" -m aliyun_ci --config "$dev_config" "$@"
)
run_candidate() {
  local sha
  sha=$(git -C "$repo" rev-parse --verify HEAD) || return 1
  cloud dev-run --task "$task" --source "$repo" --sha "$sha" --evidence-root "$evidence" "$@"
}
cloud validate-config
```

`validate-config` 可在本地执行。运行候选前提交本次改动，确认 `git status --porcelain` 为空。控制端验证准确 HEAD、制作 Git bundle，远端复核提交和文件内容。按当前任务选一项执行。

| 验证目的 | 本机 Bash 命令 |
|---|---|
| 定向 Rust 测试，以存储 crate 为例 | `run_candidate --test rust --rust-filter 'package(novarocks-fs)'` |
| 完整 nextest 和 doctest（仅当加测点要求 Linux 完整批次），复用当前开发机 | `run_candidate --test rust` |
| 一条真实 OSS 读写用例，1 FE + 3 BE | `run_candidate --test oss-smoke` |

首次调用不指定盘 ID 时，新建独立盘。默认容量取 `work_disk.size_gib`，例如 150 GiB。可加 `--data-disk-size-gib 80` 指定新盘容量。要接用已结束任务的盘，改用 `--data-disk-id "$disk_id"`，两项互斥。两个测试入口都会先绑定本任务的 OSS fixture。SQL 用例是 `iceberg-rest-object-store/object_store_read_write_delete`。

## 在线扩容原工作盘

从 `cloud dev-status --task "$task" --evidence-root "$evidence"` 读取 `disk.disk_id`、`disk.size_gib` 和 `disk.delete_with_instance`。在用户授权的容量和费用范围内，按[工作盘扩容权限和脚本版本](references/controller.md#独立工作盘在线扩容)核实目标，并把 `size_gib` 设为扩容后的总容量。

```bash
cloud dev-resize --task "$task" --disk-id "${disk_id:?use the attached retained disk ID}" \
  --size-gib "${size_gib:?set the authorized total capacity}" --evidence-root "$evidence"
```

核对回执中的盘 ID、文件系统 UUID、云盘容量和文件系统字节数。云盘已变大且文件系统尚未扩完时，用同一目标重试。保留原盘、工作树、镜像和增量目录。

## 原机续期

手动申请的实例按[手动实例续期](references/workbench.md#手动实例续期)操作。托管机使用支持 `cloud dev-extend --help` 的可信控制端。每次准备下一轮或启动耗时操作前，先查原任务。用 `deadline` 估算剩余工作时间，`auto_release` 还包含上传和收尾的预留时间。预计无法跑完时，在提交前续期。

```bash
cloud dev-status --task "$task" --evidence-root "$evidence"
```

核对 `state=open`、`compute=active`、`attempt` 和 `instance_id`。将 `instance_id` 设为回执中的原机 ID，按[期限计算与异常处理](references/controller.md#托管实例续期)确定新的 UTC 自动释放时间 `new_release_utc`。

```bash
cloud dev-extend --task "$task" --instance-id "${instance_id:?use the current instance ID}" \
  --auto-release "${new_release_utc:?set the new UTC release time}" --evidence-root "$evidence" &&
cloud dev-status --task "$task" --evidence-root "$evidence"
```

确认实例、尝试和工作盘不变，`deadline` 与 `auto_release` 均已按预期后移，再继续工作。**已交付轮次的超时保持原值**，不要重复启动写者。托管机禁止只改云端时间、改写原申请记录或用 `dev-close` 刷新期限。续期失败或结果不明时，保留现场，按原目标核查。

## 在同一台机上迭代

- 看结果时核对 `task`、`attempt`、`round`、实例 ID 和候选 SHA。上一轮 writer 已退出且清理完成后，在本地提交下一次修改，再运行相应的 `run_candidate`。运行期间登录排查可读日志，现场修改放在独立 worktree，带回本地提交后再验证。
- 连接中断，先用 `cloud dev-status --task "$task" --evidence-root "$evidence" --follow` 找回原轮次。若原请求尚在交付且需恢复提交，沿用任务名、SHA、测试、filter 和原请求 ID。默认连续提交相同输入会取回同一轮；确需再跑一次时，加新的 `--request-id rerun-02`。
- 原机仍在时重连。仅在抢占、到期等导致原机已确认释放、原独立盘已脱离且可用时，才用 `cloud dev-resume --task "$task" --evidence-root "$evidence"` 换机。控制端按原 ID、同区和原 UUID 挂回，返回 HEAD、未提交状态和证据目录。核对未提交及未跟踪文件，先保存改动，再另交候选。恢复不执行测试。原轮缺项单列。历史申请按原记录核查盘的实际去向。
- 回归入口使用 [受管运行](references/controller.md#受管运行)。提交前确认本轮云和身份授权。不要用另一个 Workbench 会话启动同一组写者。

## 接用另一项任务的工作盘

在阿里云控制台或通过 `DescribeDisks` 查询已获准使用的盘。盘名示例 `nr-dev-BUILD-02-8ca24ee3c3fa` 表示 BUILD-02 最近成功导入并核实的源码。测试失败也会更新。核对完整提交和任务记录后，用 DiskId 选择。盘名不证明可交接或测试通过。

前一任务先正常 `dev-close`。确认原实例释放、写者退出、归档和清理完成、工作盘可用。仅被抢占的任务先按原名恢复。新任务首次调用可用 `run_candidate --test oss-smoke --data-disk-id "$disk_id"`。后续沿用该申请，不能换盘。交接后原任务只读历史。禁止抢挂、清空、重置工作树或格式化原盘。见[工作盘交接](references/controller.md#按-id-交接工作盘)。

## 取回结果并释放

每次调用会打印本次证据目录。核对 `result.json` 中的 SHA、测试结果、`writers_exited`、`cleanup` 和 `archive`，以及 `evidence.tar.gz` 的摘要。SQL 冒烟看原生 runner 的 `results.jsonl`。计时使用 `timing.allocation_to_q3_seconds`，表示实际申请到第 3 句查询结果通过校验；`request_to_q3_seconds` 包含本机准备。缺少原控制端实时观测时保留 `NOT_MEASURED`。

释放前用 `DescribeDisks` 核对并记录系统盘和数据盘的 ID 与实际 `DeleteWithInstance`。用户要求保留的磁盘以及已设置为 `DeleteWithInstance=false` 的磁盘，清理时必须保留。禁止擅自改成 `true`、授权清理工具代为改动，或在实例释放后单独删除保留盘。即便系统盘已脱离实例并显示为数据盘，也按原磁盘 ID 保留。确需删除时，先列出磁盘 ID 并获得用户对删盘的明确同意。释放实例或回收任务的授权不包含删除保留盘的授权。

托管和手动清理都遵守此规则。只有确认释放流程会保留这些盘，才执行该流程。若流程会清除保留盘或行为无法确认，先停在释放步骤。释放后按原磁盘 ID 复查，并在回执中记录保留盘。

```bash
cloud dev-close --task "$task" --evidence-root "$evidence"
```

任务完成后核对 `close.json` 或命令返回的 `compute=released` 和各轮归档状态。独立盘还要核对 `disk.state=retained`、原盘 ID 与保留属性，留盘继续计费。删盘需要用户逐 ID 确认。普通关闭返回 `busy` 时用原请求继续观察，待工作和清理完成后再关闭。决定中止仍在运行的任务时使用 `dev-close --cancel`。若返回 `awaiting_writer_exit` 或 `archive_unconfirmed`，先查原任务再继续收尾。开发机释放后，机外归档和 OSS 中的数据各按其原任务前缀管理。
