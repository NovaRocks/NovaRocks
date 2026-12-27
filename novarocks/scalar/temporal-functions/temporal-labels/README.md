# Trino 484 的日期模板词表

`ExportPatternLabels.java` 直接读取锁定镜像中的 Joda-Time 和 Trino 公开接口。Rust 在编译时包含 `labels.rs`，查询时无需 JVM。旧的百分号模板继续使用原有英语规则。

## 数据来源

- Trino 484，提交 `e2d50bb733e193607c44be84ad80ce2430ba1d01`。地区编号与 [时间规则生成器](../../functions/temporal-rules/README.md) 相同。
- Linux arm64 镜像 `sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f`，Temurin 25.0.4+7、TZDB 2026b、Joda-Time 2.15.0。[Joda-Time 许可](https://github.com/JodaOrg/joda-time/blob/v2.15.0/LICENSE.txt) · [Unicode CLDR 许可](https://www.unicode.org/license.txt)
- 词表按 en-US、zh-CN、fr-FR 顺序生成。以 2024 年 1 月 1 日星期一为起点，分别取全部月份、星期、纪元与半日的模板输出。解析用的地区 ID 和短名分别来自 `DateTimeZone.getAvailableIDs()` 和 `DateTimeUtils.getDefaultTimeZoneNames()`。
- 对 UTC 和每个地区键，遍历带区时间戳的 52 位毫秒范围，包含向上舍入可能达到的下一个毫秒。按 Joda 转换点采样标准时状态、名称键、偏移和本地化文本。每个键和偏移只保留名称发生变化的时点。生成器核验 2400 年起同一偏移的名称不再变化。固定非零偏移的名称直接使用其 ID。
- Joda 时钟固定在 2026-12-19 UTC 零点。JDK 的部分 CLDR 名称仍使用首次查询时的系统时钟。仓库保留 2026-12-19 的快照，发布后各节点始终读取相同的词表。重建结果若变化，应复核镜像、时区数据、生成日期和历史别名的对照后再更新。模板两位年的窗口由原语句决定，独立于生成日期。

## 复现

从仓库根目录执行以下命令。用相同镜像启动两个独立 JVM，逐字节核对两次输出及仓库快照。

```bash
set -euo pipefail
output=$(mktemp -d)
docker/fixture-inputs/provision.sh --consumer image:trino --result "$output/input.json"
image=$(jq -er '.images.trino.image_id' "$output/input.json")
cd novarocks/scalar/temporal-functions/temporal-labels
for run in first second; do
  docker run --rm --pull never -e TZ=UTC -v "$PWD:/generator:ro" --entrypoint java "$image" \
    -Xmx512m -cp '/usr/lib/trino/lib/*' /generator/ExportPatternLabels.java > "$output/$run.rs"
done
cmp "$output/first.rs" "$output/second.rs"
cmp "$output/first.rs" labels.rs
```
