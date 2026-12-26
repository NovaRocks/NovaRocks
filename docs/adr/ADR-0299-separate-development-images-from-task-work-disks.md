---
id: ADR-0299
title: "Separate development images from task work disks"
domain: [test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0413
    scope: "Rule 3. Explicit qualification also identifies the trusted runtime revision."
    link: "ADR-0413-pin-development-runtime-scripts-independently-of-system-images.md"
  - id: ADR-0405
    scope: "Rules 2 and 3 for independent work disks. Retain the disk and launch the configured image without requiring a qualification report."
    link: "ADR-0405-retain-development-work-disks-and-publish-verified-builds.md"
date: 2026-12-04
provenance:
  - "discussion: 2026-12-04 task-scoped ECS development and reusable system images"
code-anchors:
  - "tools/ci/aliyun_ci/dev_cloud.py (open_attempt)"
  - "tools/ci/aliyun_ci/dev_image_binding.py (make_binding, verify_work_disk)"
  - "tools/ci/aliyun_ci/dev_storage.py (prepare_guest)"
  - "tools/ci/aliyun_ci/dev_image.py (qualify)"
---

## 问题

不同开发任务如何共用一份已经装好工具的 ECS 镜像，同时各自选择磁盘容量、保留增量编译结果并独立释放实例？

## 背景与执行事实

Rust 工具链、宿主 OSS SDK 和 Docker 运行镜像可以供多个任务复用。Cargo 安装目录和 Python 虚拟环境对账户及路径有要求。源码、编译产物、Cargo 依赖缓存、测试前缀及运行卷则随任务变化。同一任务可能多次提交候选 SHA，需要复用前一轮的编译目录。

ECS 自定义镜像记录被捕获云盘的快照映射。实例启动模板另行描述机型、网络和磁盘。一次任务申请还会产生具体的实例 ID 和云盘 ID。控制端在 OSS 保存申请、轮次和释放回执，实例消失后仍能找回原记录。

## 考虑过的选项

- **每次从空系统安装。** 可以验证安装器和新工具配方。作为日常默认路径属成本否决，每个子任务都会重复下载和构建相同输入。保留显式冷装入口。
- **把工具放入数据盘并一同捕获。** 工具能随镜像恢复，但恢复依赖原数据快照，工作盘的容量和初始内容也受这份快照约束。作为标准布局属设计否决，因为任务需要独立选择空工作盘。
- **把可复用工具装入系统盘，每次申请一块工作盘。** 保留工具的原路径，同一镜像可以配不同工作盘容量。首次启动须在挂载前核对云盘身份，并为新盘建立文件系统。

## 裁决

1. **系统盘封存。** 标准开发镜像只捕获系统盘，包含工具链、宿主 SDK 和 Docker 镜像层。任务源码、编译产物、凭据、运行卷和活动 swap 文件留在封存范围之外。新实例启动后创建自己的 swap。
2. **工作盘归任务。** 首次申请记录固定的模板版本、工作盘容量和随实例释放属性。控制端按实例及挂载关系确认准确云盘，来宾核对设备身份后才初始化空盘。后续轮次复用原文件系统和缓存。改变容量需另开一次申请。
3. **资格归镜像和模板版本。** 在该镜像及模板的新实例上验证工具、OSS 读写、原生 SQL、清理和实例释放后，控制端写入资格记录。单独检查云镜像可用、容器能启动或工作盘能挂载，各自只证明对应操作。资格允许任务改变空工作盘容量。

## 接受的妥协（诚实记录）

工具、容器层和新机的 swap 共同占用系统盘空间。每个新任务从空的依赖缓存和编译目录开始，首次编译仍有成本。同一任务在原实例上的后续轮次可以复用缓存。实例释放后需要重新取得源码和构建产物。

## 何时重新评估

当工具或容器镜像增长到系统盘无法同时容纳预装输入、swap 和运行写入时，重新评估系统盘预算和存放位置。若提供按候选输入隔离、可从机外恢复的编译缓存，再评估新工作盘的初始内容和实际节省的首次编译时间。变更工具配方时继续使用冷装验证，再为新镜像取得资格。
