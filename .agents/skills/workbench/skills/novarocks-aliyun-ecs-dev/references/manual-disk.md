# 手动实例的首次工作盘初始化

独立保留盘由托管任务按机外记录初始化和恢复。接回原盘用 `dev-resume`，严禁重新格式化、先挂载再认盘或运行自动修复。

手动机发布前按[手动构建回执](workbench.md#手动构建回执)核实源码、target、Cargo registry 和 git 缓存都在同一块已识别的来源盘。整理盘、发布盘和试创盘由发布命令按原请求单独挂载。不得对派生盘、保留盘或这三种临时盘使用以下空盘初始化步骤。先查[发布资源清单](controller.md#镜像资格与编译快照)，逐盘核实归属和账单。

以下仅用于手动申请、采用 `system-tools` 布局、已明确准许初始化指定空数据盘的 ECS。托管任务会自动完成这一步。在已有机器上，先用 `findmnt --mountpoint "$HOME/.novarocks-dev"` 和 `/etc/novarocks-dev/storage.json` 核对原挂载；两者与原盘相符即可继续开发。

在本机从创建回执取 `instance_id`、`disk_id`、`disk_gib`、`region`，从部署取 `login_user`、`login_home`、`image_mode`（`cold` 或 `prebaked`）、`preparation_sha`。下面的步骤只读取 ECS 云盘信息，选择本实例唯一的、容量匹配且随实例删除的数据盘，并从可信 Git 提交导出仓库原有的初始化程序。

若指定盘设为保留，下面的初始化路径会拒绝该盘。保留用户的磁盘设置，并按[磁盘保留规则](../SKILL.md#取回结果并释放)处理，不得为通过初始化检查而改成随实例释放。

```bash
repo=$(git rev-parse --show-toplevel)
evidence="$repo/logs/experiments/aliyun-ecs/${task:?set the task name}"
mkdir -p "$evidence"
disk_stage=$(mktemp -d "$evidence/disk-XXXXXXXX")
(
  set -euo pipefail
  aliyun ecs DescribeDisks --RegionId "$region" --InstanceId "$instance_id" \
    --PageSize 100 --profile "$ALIBABA_CLOUD_PROFILE" > "$disk_stage/disks.json"
  jq -e --arg vm "$instance_id" --arg id "$disk_id" --argjson gib "$disk_gib" \
    --arg mode "$image_mode" --arg user "$login_user" --arg home_dir "$login_home" '
    select(.TotalCount == (.Disks.Disk | length)) |
    [.Disks.Disk[] | select(.Type == "data")] | select(length == 1) | .[0] |
    select(.DiskId == $id and .InstanceId == $vm and .Size == $gib and .DeleteWithInstance == true) |
    select(all((.SourceDiskId, .SourceSnapshotId, .SnapshotId, .ImageId); . == null or . == "")) |
    {layout:"system-tools", mode:$mode, user:$user, home:$home_dir, disk:.}
  ' "$disk_stage/disks.json" > "$disk_stage/request.json"
  git -C "$controller_repo" show "${preparation_sha}:tools/ci/aliyun_ci/image/dev-storage.py" \
    > "$disk_stage/dev-storage.py"
  cd "$disk_stage"
  shasum -a 256 dev-storage.py request.json > SHA256SUMS
)
```

这段命令成功后，在 ECS 的 Workbench 会话以开发用户执行 `guest_stage=$(mktemp -d)`，打印它的绝对路径，在本机也把 `guest_stage` 设为该值。用[原实例的 Workbench 参数](workbench.md)上传 `dev-storage.py`、`request.json` 和 `SHA256SUMS` 三个文件。

```bash
(
  set -e
  for name in dev-storage.py request.json SHA256SUMS; do
    workbench upload "$disk_stage/$name" "$guest_stage/" "${wb[@]}"
  done
)
```

在同一个 ECS 会话执行下列命令。仓库程序会核对来宾设备标识、容量、挂载、分区与文件系统签名，首次在准确的空盘上创建 ext4 并建立绑定挂载。遇到已有内容或身份不符时，保留报错和原盘，查清归属。

```bash
(
  set -eu
  cd "$guest_stage"
  sha256sum -c SHA256SUMS
  payload=$(base64 -w 0 request.json)
  sudo /usr/bin/python3 -I ./dev-storage.py "$payload"
  findmnt --mountpoint /srv/novarocks-dev
  findmnt --mountpoint "$HOME/.novarocks-dev"
)
```
