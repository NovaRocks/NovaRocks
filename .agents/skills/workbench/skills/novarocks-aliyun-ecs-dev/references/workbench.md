# 在已有 ECS 上开发

## 找到正确的机器

托管任务先用 `dev-status --task` 找回原实例和轮次。用户手动创建的 ECS 按创建回执取 `region`、`instance_id`、`login_user` 和 `login_home`。如果本次只需要独立 shell，也可以在已授权额度内从控制台按获准的模板 ID 和数字版本申请一台，选择本地域的镜像、空工作盘与 `novarocks-ecs` 角色，设置自动释放时间并保存实际模板版本和创建回执。手动实例没有 `dev-run` 任务记录；再次发起一个新任务会分配另一台机。

在本机 Bash 中将 `wb_profile` 设为部署选择的 Workbench profile，例如 `novarocks-ci-audit`。首次使用先按[控制端认证](controller.md)配置 `ALIBABA_CLOUD_PROFILE`。使用创建回执中的实例 ID 核对账号、实际规格、ImageId、状态和 `AutoReleaseTime`。Workbench 接入单实例，ECS API 负责资源生命周期。[官方 Workbench CLI](https://help.aliyun.com/zh/ecs/user-guide/connect-to-an-instance-through-workbench-cli/)

```bash
ids=$(printf '["%s"]' "$instance_id")
aliyun ecs DescribeInstances --RegionId "$region" --InstanceIds "$ids" --profile "$ALIBABA_CLOUD_PROFILE"
wb=(--profile "$wb_profile" --region "$region" --instance-id "$instance_id" --user-name "$login_user")
workbench exec "${wb[@]}" --output json --command 'id -un && hostname && uname -m && cat /etc/os-release'
workbench connect "${wb[@]}"
```

每次 `workbench exec` 启动独立 shell。把依赖同一工作目录或环境变量的命令放在同一次调用，或进入 `connect` 会话。免密连接返回 `ClientNotRunning` 时，先查原 ECS 的运行状态和云助手状态。可从已授权的控制台会话登录时，用 `systemctl status aliyun.service` 查看来宾代理。重启后核验工作盘挂载及原轮次，再判断编译是否还在运行。

## 手动实例续期

仅用于已核实由用户或本任务手动申请、没有托管记录的原机。托管机使用 [`cloud dev-extend`](../SKILL.md#原机续期)。先按上节核对实例 ID、地域、账号、`Running` 状态和原释放时间，确认未处于 `Recycling`。在原授权内按剩余工作和收尾时间选择更晚的 UTC 整分钟，遵守[阿里云的时间范围](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-modifyinstanceautoreleasetime)。不要省略 `AutoReleaseTime`，省略会取消自动释放。

```bash
aliyun ecs ModifyInstanceAutoReleaseTime --RegionId "$region" --InstanceId "$instance_id" \
  --AutoReleaseTime "${new_release_utc:?set the new UTC release time}" --profile "$ALIBABA_CLOUD_PROFILE"
aliyun ecs DescribeInstances --RegionId "$region" --InstanceIds "$ids" --profile "$ALIBABA_CLOUD_PROFILE"
```

回查同一个 ID 的 `AutoReleaseTime`，按 UTC 时刻比较，保存原值、目标值和回查结果。响应丢失先查询，未确认时不要换机。实例延期不会改变已经启动的命令自身的超时。

## 在手动实例交付代码

另一任务留下的托管工作盘须先走[按 ID 交接工作盘](controller.md#按-id-交接工作盘)。仅挂载和手动切换工作树都不会触发托管改名。遇到用户修改或冲突，保留现场并报告，不运行 `reset`、`clean` 或自动暂存。

独立盘任务在 `$HOME/.novarocks-dev/build/checkout` 复用代码和 target，证据在 `$HOME/.novarocks-dev/<task>/<attempt>/rounds/<round>`。抢占后先在本地执行 `dev-resume` 并核对原盘、UUID、HEAD 和工作树。托管实例已自动交付源码，准确 checkout 和日志目录见该轮 `request.json` 的 `checkout`、`round_dir`。以下步骤用于手动实例。先用 `findmnt -T "$HOME/.novarocks-dev"` 与 `lsblk -o NAME,SIZE,SERIAL,FSTYPE,MOUNTPOINTS` 对照工作盘。标准布局把 `$HOME/.novarocks-dev` 绑定到 `/srv/novarocks-dev` 的工作盘，同时在系统盘保留 Rust 工具及 Docker 层。新申请的空盘尚未绑定时，按[手动实例的首次工作盘初始化](manual-disk.md)操作；已有挂载核对原文件系统和 UUID 后直接使用。

在 ECS 上设置和本机相同的 `task`，用开发账户创建 `mkdir -p "$HOME/.novarocks-dev/manual-$task/incoming"`。在本地干净的候选 worktree 打包并上传。这里的 `login_home` 是已核实的远端开发账户 home。

```bash
(
  set -eu
  repo=$(git rev-parse --show-toplevel)
  test -z "$(git -C "$repo" status --porcelain)"
  sha=$(git -C "$repo" rev-parse HEAD)
  evidence="$repo/logs/experiments/aliyun-ecs/$task"
  mkdir -p "$evidence"
  out=$(mktemp -d "$evidence/source-XXXXXXXX")
  git -C "$repo" bundle create "$out/$sha.bundle" HEAD
  workbench upload "$out/$sha.bundle" "$login_home/.novarocks-dev/manual-$task/incoming/" "${wb[@]}"
  printf '%s\n' "$sha"
)
```

在 ECS 的 Bash 中设置 `sha` 为上一步打印的完整 SHA。需要 `git` 的全新 Ubuntu 可从系统包管理器安装。首次导入和后续更新均使用同一目录，保留 `target/`。

```bash
checkout="$HOME/.novarocks-dev/build/checkout"
(
  set -eu
  exec 8<"$HOME"
  flock -nx 8
  bundle="$HOME/.novarocks-dev/manual-$task/incoming/$sha.bundle"
  if [ ! -d "$checkout/.git" ]; then
    mkdir -p "$checkout"
    git -C "$checkout" init -q
  fi
  test -z "$(git -C "$checkout" status --porcelain)"
  git -C "$checkout" bundle verify "$bundle"
  git -C "$checkout" fetch --no-tags "$bundle" HEAD
  test "$(git -C "$checkout" rev-parse 'FETCH_HEAD^{commit}')" = "$sha"
  git -C "$checkout" checkout --no-overwrite-ignore --detach "$sha"
  test "$(git -C "$checkout" rev-parse HEAD)" = "$sha"
)
```

确需在 Linux 上改代码时，从该候选建单独的 Git worktree 并提交。释放前在该 worktree 用 `git bundle create <新文件> HEAD`，经 `workbench download` 带回本机，`git fetch <bundle> HEAD` 后核对 `FETCH_HEAD` 与远端提交 SHA，将修改接回本地任务分支。

## 绑定 OSS 和运行测试

托管轮次已经完成绑定。手动实例首次准备时，把 `prep_root` 指向已核对的可信准备提交，把 `checkout` 指向已导入的候选。为本任务建立非秘密的绝对路径 `object_store_config`，包含 `kind=aliyun-oss`、`region`、`bucket`、`role_name`、`root_prefix` 五个 JSON 字段。其中 `root_prefix` 独占本任务及尝试，例如 `dev/tasks/fs-example/1/`。数据通过来宾的实例角色访问。以下两种启动方式按机器实际情况择一执行。

```bash
fixture=(--user "$(id -un)" --profile "$prep_root/tools/dev/profiles/aliyun-ubuntu24-amd64.json"
         --fixture iceberg-rest --object-store-config "$object_store_config" --worktree "$checkout")
```

- 新装系统首轮，在开发账户执行 `sudo "$prep_root/tools/dev/linux-env.sh" prepare "${fixture[@]}"`。若新增 Docker 组，重新登录。
- 已预制开发镜像或后续轮次，在开发账户执行 `"$prep_root/tools/dev/linux-env.sh" activate "${fixture[@]}"`。

在 ECS 的 Bash 中加载环境，检查发布的对象存储种类、bucket、角色和前缀，再运行所需测试。

```bash
(
  set -e
  cd "$checkout"
  source "$HOME/.config/novarocks/linux-env.sh"
  source docker/iceberg-rest/runtime/current/published/env.sh
  test "$NOVA_ENV_READY" = true
  test "$NOVA_ENV_OBJECT_STORE_KIND" = aliyun-oss
  PYTHONPATH=docker/iceberg-rest python3 - "$object_store_config" "$NOVA_ENV_OBJECT_STORE_CONFIG" <<'PY'
import json, sys
from pathlib import Path
from oss_ops import validate_config
requested, published = (validate_config(json.loads(Path(path).read_text())) for path in sys.argv[1:])
if requested != published:
    raise SystemExit("Published object store differs from the task configuration")
PY
  tools/ci/dev-test.sh test -E 'package(novarocks-fs)'
)
```

手动跑 OSS 冒烟时，使用 `tools/ci/dev-test.sh prepare` 生成本次候选的产物清单，按同一清单绑定 `novarocks` 与 `novarocks-sql-test`。原生 runner 的用例、`cross-process` 拓扑、SQL 结果与清理判定可直接参照仓库执行入口。[原生 OSS 验证入口](../../../../../../tools/ci/aliyun_ci/instance/dev_workload.py)

## 看压力并收尾

编译期间可从本机另开一个 Workbench 调用取样。`vmstat` 后续采样的 `id` 是 CPU 空闲百分比，`si/so` 是换页活动。`/proc/pressure/io` 的 `avg60` 是最近 60 秒 I/O 等待压力。结合 `free -h` 中的 available 和实际启用的 swap 判断编译是否受到内存或磁盘限制。

```bash
workbench exec "${wb[@]}" --output json --command '
  uptime
  free -h
  swapon --show
  vmstat 1 5
  cat /proc/pressure/io
  df -hT / "$HOME/.novarocks-dev"
'
```

手动实例的结果用 `workbench download <远端文件> <本机路径>` 加原连接参数取回，记录候选 SHA、退出码和原生日志。托管与手动清理均按[取回结果并释放](../SKILL.md#取回结果并释放)核对磁盘保留设置与授权。受托释放手动实例时，在 ECS 控制台或 API 按原实例 ID 操作，用 `DescribeInstances` 核实该 ID 已消失，再按原磁盘 ID 核对保留或释放结果。保留机外证据和任务前缀的清理回执。
