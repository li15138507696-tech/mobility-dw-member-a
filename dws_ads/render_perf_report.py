"""由 evidence/perf/perf_metrics.json 渲染 docs/perf_tuning_report.md。

没有实测 JSON 时输出「待实测」模板，绝不填入示例数值。跑完 perf_tuning.py 后重新执行本脚本即可回填。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

SRC = ROOT / "evidence" / "perf" / "perf_metrics.json"
DST = ROOT / "docs" / "perf_tuning_report.md"
NA = "*待实测*"


def v(x, suffix="") -> str:
    return (str(x) + suffix) if x is not None else NA


def drop(a, b) -> str:
    """(优化前 - 优化后) / 优化前，仅对真实数值计算。"""
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)) or not a:
        return NA
    return f"{(a - b) / a * 100:.1f}%"


def shuffle_of(node: dict, kind: str):
    sh = node.get("shuffle") or {}
    return sh.get(kind)


def render(d: dict | None) -> str:
    e = (d or {}).get("experiments", {})
    b = e.get("broadcast_join", {})
    smj, bhj = b.get("smj", {}), b.get("bhj", {})
    f = e.get("small_files", {})
    before, after = f.get("before", {}), f.get("after", {})
    p = e.get("pruning", {})
    env = (f"Spark {v((d or {}).get('spark_version'))} · 后端 {v((d or {}).get('backend'))} · "
           f"业务日 {v((d or {}).get('dt'))} · 生成时间 {v((d or {}).get('generated_at'))}")
    return f"""# Spark 性能调优对比报告 · 成员 B

**所属项目**：第 81 题《出行主题数仓分层建设》
**运行环境**：{env}
**数据来源**：`evidence/perf/perf_metrics.json`（由 `dws_ads/perf_tuning.py` 在全量数据上实测生成）；执行计划原文见 `evidence/perf/plans/`。本文由 `dws_ads/render_perf_report.py` 自动渲染，未实测项统一标注“待实测”，不含示例或估算数值。

## 1. 广播 Join：SortMergeJoin → BroadcastHashJoin

**方法**：关联 `ods_driver` 日快照维表（每日 6,000 行）时，先设 `spark.sql.autoBroadcastJoinThreshold=-1` 并关闭 AQE 强制 SortMergeJoin，再显式 `F.broadcast(dim_df)` 运行 BroadcastHashJoin；两次对同一查询执行 `count()` 计时，并留存 `explain("formatted")` 全文。

| 对比项 | SortMergeJoin（优化前） | BroadcastHashJoin（优化后） | 降幅 |
| :--- | :--- | :--- | :--- |
| 执行计划算子 | {', '.join(smj.get('join_operators', [])) or NA} | {', '.join(bhj.get('join_operators', [])) or NA} | — |
| 耗时（秒） | {v(smj.get('elapsed_seconds'))} | {v(bhj.get('elapsed_seconds'))} | {drop(smj.get('elapsed_seconds'), bhj.get('elapsed_seconds'))} |
| Shuffle Read（字节） | {v(shuffle_of(smj, 'shuffle read bytes'))} | {v(shuffle_of(bhj, 'shuffle read bytes'))} | {drop(shuffle_of(smj, 'shuffle read bytes'), shuffle_of(bhj, 'shuffle read bytes'))} |
| Shuffle Write（字节） | {v(shuffle_of(smj, 'shuffle write bytes'))} | {v(shuffle_of(bhj, 'shuffle write bytes'))} | {drop(shuffle_of(smj, 'shuffle write bytes'), shuffle_of(bhj, 'shuffle write bytes'))} |
| Shuffle Exchange 算子数 | {v(smj.get('shuffle_exchanges'))} | {v(bhj.get('shuffle_exchanges'))} | {drop(smj.get('shuffle_exchanges'), bhj.get('shuffle_exchanges'))} |
| 返回行数 | {v(smj.get('rows'))} | {v(bhj.get('rows'))} | — |

执行计划证据：`{v(smj.get('plan_file'))}`、`{v(bhj.get('plan_file'))}`。
Shuffle 字节取自 Spark UI `/api/v1/applications/<id>/sql/<executionId>` 的 metrics（`shuffle bytes written`、`local/remote bytes read`），统计的是最近一次 SQL execution 的聚合侧 Exchange，因此两次数值接近；**广播优化消除的是 join 两侧的 Shuffle**，直接证据是上表「Shuffle Exchange 算子数」以及 SMJ 计划中的两个 `Exchange` 变为 BHJ 的 `BroadcastExchange`。未开启 `B_SPARK_UI=true` 时字节项为空，可用 Spark UI SQL 页截图补充。

## 2. 小文件合并治理：200 碎片 → AQE + coalesce(4)

**方法**：对 `dwd_order_detail` 的「dt × 小时 × 区域」聚合结果落盘。优化前 `spark.sql.shuffle.partitions=200`、关闭 AQE；优化后开启 `spark.sql.adaptive.coalescePartitions.enabled=true` 并在落盘前 `coalesce(4)`。分别统计目录内 `.parquet` 文件数、总/平均大小，并回读一次测量下游读取耗时。

| 对比项 | 优化前 | 优化后 | 变化 |
| :--- | :--- | :--- | :--- |
| shuffle.partitions | {v(before.get('shuffle_partitions'))} | {v(after.get('shuffle_partitions'))} | — |
| AQE 合并分区 | {v(before.get('aqe_coalesce'))} | {v(after.get('aqe_coalesce'))} | — |
| 落盘前 coalesce(n) | {v(before.get('coalesce_n'))} | {v(after.get('coalesce_n'))} | — |
| `.parquet` 文件数 | {v(before.get('file_count'))} | {v(after.get('file_count'))} | {drop(before.get('file_count'), after.get('file_count'))} |
| 总字节 | {v(before.get('total_bytes'))} | {v(after.get('total_bytes'))} | — |
| 单文件平均字节 | {v(before.get('avg_bytes'))} | {v(after.get('avg_bytes'))} | — |
| 下游回读耗时（秒） | {v(before.get('downstream_read_seconds'))} | {v(after.get('downstream_read_seconds'))} | {drop(before.get('downstream_read_seconds'), after.get('downstream_read_seconds'))} |

文件证据目录：`{v(before.get('dir'))}`、`{v(after.get('dir'))}`；截图建议对两个目录的 `.parquet` 数量与大小并排取图。

## 3. 分区裁剪与列裁剪验证

**方法**：计算单日指标时通过 `.filter(F.col("dt") == target_dt).select(...)` 后取 `explain("formatted")`，核对 `PartitionFilters`、`PushedFilters` 与 `ReadSchema`，确认未全表扫描。

| 验证项 | 结果 |
| :--- | :--- |
| 目标业务日 | {v((d or {}).get('dt'))} |
| 选择列 | {', '.join(p.get('selected_columns', [])) or NA} |
| 分区裁剪（PartitionFilters / Filter 条件） | {'; '.join(p.get('partition_filters') or p.get('filter_conditions', [])) or NA} |
| PushedFilters | {'; '.join(p.get('pushed_filters', [])) or ('不适用（Arrow 物理分区裁剪）' if p.get('filter_conditions') else NA)} |
| 列裁剪（ReadSchema / Project） | {'; '.join(p.get('read_schema') or p.get('project_output', [])) or NA} |
| 执行计划证据 | `{v(p.get('plan_file'))}` |

{v(p.get('note', ''))}

## 4. 答辩证据清单

- `evidence/perf/plans/broadcast_smj.txt`、`broadcast_bhj.txt`：算子变化原文。
- `evidence/perf/plans/pruning.txt`：分区/列裁剪执行计划。
- `evidence/perf/perf_metrics.json`：三项实验的耗时、Shuffle 量、文件数原始实测值。
- Spark UI SQL 页截图（需 `B_SPARK_UI=true`）：Shuffle Read/Write 与 stage 数量对比。
- `evidence/perf/small_files/before`、`after` 目录的 `.parquet` 文件数与大小截图。

## 5. 结论模板（数值由实测回填）

- 广播 Join 把司机维表的 Shuffle 消除，执行计划由 {', '.join(smj.get('join_operators', [])) or NA} 变为 {', '.join(bhj.get('join_operators', [])) or NA}，耗时降幅 {drop(smj.get('elapsed_seconds'), bhj.get('elapsed_seconds'))}。
- 小文件数由 {v(before.get('file_count'))} 降到 {v(after.get('file_count'))}，单文件平均大小由 {v(before.get('avg_bytes'))} 提升到 {v(after.get('avg_bytes'))} 字节，下游回读耗时降幅 {drop(before.get('downstream_read_seconds'), after.get('downstream_read_seconds'))}。
- 单日指标计算命中分区过滤与列裁剪，避免扫描 7 天全量明细。
"""


if __name__ == "__main__":
    data = json.loads(SRC.read_text(encoding="utf-8")) if SRC.exists() else None
    DST.parent.mkdir(parents=True, exist_ok=True)
    DST.write_text(render(data), encoding="utf-8")
    print("已生成", DST, "（实测数据）" if data else "（待实测模板）")
