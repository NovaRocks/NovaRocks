# FORMAT 时间字段词表

`ExportFormatLabels.java` 使用 Trino 484 的 `TimeZoneKey` 和 JDK 的 `String.format`。时区偏移来自已有的 [JDK 时间规则](../../functions/temporal-rules/README.md)。`format_datetime` 使用 Joda 名称，不能替代这里的 JDK 短名。例如 1969 年 7 月的纽约是 EDT，UTC 区域是 UTC，而整数毫秒使用参照镜像的 GMT。

参照镜像为 Linux arm64 的 `sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f`，Temurin 25.0.4+7，TZDB 2026b。语言数据沿用 [CLDR 许可](https://www.unicode.org/license.txt)。Trino 时区编号与时间规则来自同一快照。

生成器按 en-US、zh-CN、fr-FR 取月份、星期和半日，并对每个已准入的同组标签核对文本。时区名称从带区时间戳最早的毫秒开始，逐个检查 JDK 偏移切换点。按时区编号和偏移只保留短名变化，检查 2400 至 2799 的完整重复周期。非零固定偏移直接使用编号对应的名称。

从本目录执行以下命令，使用已有镜像。两个独立进程均应与仓库快照一致。运行 NovaRocks 时无需 JVM。

```bash
set -euo pipefail
output=$(mktemp -d)
image=sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f
for run in first second; do
  head -17 ../src/format.rs > "$output/$run.rs"
  docker run --network none --rm --pull never -v "$PWD:/generator:ro" --entrypoint java "$image" \
    -Xmx512m -cp '/usr/lib/trino/lib/*' /generator/ExportFormatLabels.java >> "$output/$run.rs"
  cmp "$output/$run.rs" labels.rs
done
```
