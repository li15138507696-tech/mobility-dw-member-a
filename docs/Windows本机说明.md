# Windows 本机验收与使用

- 工作目录：`D:\daima\saprk`。部署之前已有的 `.pylibs`、`.tmp` 保持不动。
- `verify.cmd`：用本机 Python + DuckDB 对交付的 7 天数据执行独立校验，再比较三次 Spark 作业快照；不会重建仓库。
- `run.cmd`：真实本机 PySpark，从原始生成器建 1 天 1 万行样本。要生成或刷新全量，使用 README 的日期参数。
- `run.cmd etl --dt 2026-12-03`：仅刷新当天 DWD；不修改其他日期和 ODS。
- 默认仓库在 `data\warehouse`，样本在 `sample\data\warehouse`。本机验收额外写入 `.member-a-runtime\windows-full\data`，与交付数据分开，以便独立核对。提交给团队的轻量版本不带虚拟环境；迁移时依据 setup_windows.cmd 配置。
- `evidence\windows\` 为本机实际日志，`evidence\` 根目录为标准 Spark 动态覆写和独立回读证据。
- Windows 本机的系统 Hadoop 路径已失效。本项目不替换系统 DLL 或修改注册表。Windows 专用入口用 Arrow 作小批量本地文件传输层（本地执行、同一分区禁止并发写），全部规则仍由 Spark SQL 执行。Linux / 配置正常的 Hadoop 环境可运行原生分步入口。
- 与普通数据演示不同，这里同时核对行数、金额（按分）、两类整行指纹与未重跑日期的文件哈希。对于合成样本，Windows 和标准写入路径的明细/异常两张表应有相同逻辑内容；不同 Spark 版本/文件后端不要求 Parquet 文件名或压缩块相同。