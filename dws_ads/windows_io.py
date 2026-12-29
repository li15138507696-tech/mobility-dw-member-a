"""成员 B 的 Windows 本地 Arrow IO 后端（无 winutils 时可跑原生 Spark 分布式算子）。

沿用 ods_dwd/windows_io.py 的思路：DataFrame 计算全部由 Spark SQL 完成，
仅把「本地文件读写」换成按 2048 行小批量、按 dt 换入临时分区的 Arrow 传输层。
与 A 版的差别：load/put 的类型与表名不再绑定 ODS 冻结 SCHEMAS，可直接读写 DWS/ADS 表。
"""
from __future__ import annotations

import csv
import shutil
import tempfile
import uuid
from pathlib import Path

from pyspark.sql import types as T


def _spark_type(t) -> str:
    import pyarrow as pa
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "string"
    if pa.types.is_boolean(t):
        return "boolean"
    if pa.types.is_int32(t):
        return "int"
    if pa.types.is_int64(t):
        return "bigint"
    if pa.types.is_float64(t):
        return "double"
    if pa.types.is_float32(t):
        return "float"
    if pa.types.is_timestamp(t):
        return "timestamp"
    if pa.types.is_date32(t):
        return "date"
    raise ValueError("unsupported parquet type for portable load: %s" % t)


def _pa_type(name: str):
    import pyarrow as pa
    return {
        "string": pa.string(), "boolean": pa.bool_(), "int": pa.int32(),
        "bigint": pa.int64(), "long": pa.int64(), "double": pa.float64(),
        "float": pa.float32(), "timestamp": pa.timestamp("us"), "date": pa.date32(),
    }[name]


def load(s, base, ds):
    """按 dt 物理裁剪后，用 Arrow 分批喂给 Spark，构造保持冻结类型的 DataFrame。"""
    import pyarrow.parquet as pq
    from datetime import timezone

    base = Path(base)
    files = []
    for d in ds:
        parts = sorted((base / ("dt=" + d)).glob("*.parquet"))
        if not parts:
            raise ValueError("missing source partition: " + d)
        files.extend((d, str(p)) for p in parts)
    schema = pq.read_schema(files[0][1])
    keys = [f.name for f in schema]
    if "dt" not in keys:
        keys.append("dt")
    ddl = ", ".join(
        "%s %s" % (f.name, _spark_type(f.type)) for f in schema
    )
    if "dt" not in [f.name for f in schema]:
        ddl += ", dt string"
    data_keys = [k for k in keys if k != "dt"]
    ts_keys = [f.name for f in schema if _spark_type(f.type) == "timestamp"]

    def rows(item):
        import pyarrow.parquet as pq
        from datetime import timezone
        day, fn = item
        for batch in pq.ParquetFile(fn, coerce_int96_timestamp_unit="us").iter_batches(
            batch_size=2048, columns=data_keys
        ):
            for record in batch.to_pylist():
                for k in ts_keys:
                    v = record.get(k)
                    if v is not None and v.tzinfo is None:
                        record[k] = v.replace(tzinfo=timezone.utc)
                record["dt"] = day
                yield tuple(record[k] for k in keys)

    rdd = s.sparkContext.parallelize(files, min(4, len(files))).flatMap(rows)
    return s.createDataFrame(rdd, ddl)


def put(df, base, n=4):
    """按 dt 动态换入完成分区；落盘前 coalesce(n) 完成小文件合并。"""
    import datetime
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not df.sparkSession.sparkContext.master.startswith("local"):
        raise ValueError("Windows Arrow backend requires a local master")
    base = Path(base).resolve()
    base.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".staging-", dir=base))
    tmp = str(stage)
    types = dict(df.dtypes)
    keys = [k for k in df.columns if k != "dt"]
    sch = pa.schema([(k, _pa_type(types[k])) for k in keys])

    def write_partition(index, records):
        def writer(day):
            q = Path(tmp) / ("dt=" + day)
            q.mkdir(exist_ok=True)
            fn = q / ("part-%04d-%s.parquet" % (index, uuid.uuid4().hex))
            return pq.ParquetWriter(str(fn), sch, compression="snappy",
                                    use_deprecated_int96_timestamps=True)

        writers, buffers = {}, {}

        def flush(day):
            if buffers[day]:
                writers[day].write_table(pa.Table.from_pylist(buffers[day], schema=sch))
                buffers[day].clear()

        try:
            for row in records:
                day = row["dt"]
                assert datetime.date.fromisoformat(day).isoformat() == day
                if day not in writers:
                    writers[day] = writer(day)
                    buffers[day] = []
                r = row.asDict()
                r.pop("dt", None)
                for k in keys:
                    if types[k] == "timestamp" and r[k] is not None:
                        r[k] = r[k].astimezone(datetime.timezone.utc).replace(tzinfo=None)
                buffers[day].append(r)
                if len(buffers[day]) >= 2048:
                    flush(day)
            for d in writers:
                flush(d)
        finally:
            for f in writers.values():
                f.close()
        yield index

    try:
        df.coalesce(n).rdd.mapPartitionsWithIndex(write_partition).count()
        for d in sorted(stage.glob("dt=*")):
            dest = base / d.name
            old = stage / ("old-" + d.name)
            if dest.exists():
                dest.rename(old)
            try:
                d.rename(dest)
            except Exception:
                if old.exists():
                    old.rename(dest)
                raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)


def empty(s, df, base, ds, present):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from datetime import date

    sch = pa.schema([(k, _pa_type(v)) for k, v in df.dtypes if k != "dt"])
    for day in set(ds) - set(present):
        assert date.fromisoformat(day).isoformat() == day
        dest = Path(base) / ("dt=" + day)
        if dest.exists():
            shutil.rmtree(dest)
        dest.mkdir(parents=True, exist_ok=True)
        p = dest / ("empty-" + uuid.uuid4().hex + ".parquet")
        pq.write_table(pa.Table.from_batches([], schema=sch), p, compression="snappy")


def write_csv(df, target):
    """单文件 CSV：每分区 Arrow 之外的纯文本小批量写入，再合并为带 BOM 的表。"""
    target = Path(target).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".csv-", dir=target.parent))
    header = list(df.columns)

    def write_partition(index, records):
        p = stage / ("part-%04d.csv" % index)
        with open(p, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(header)
            for r in records:
                w.writerow(tuple("" if v is None else v for v in r))
        yield index

    try:
        df.coalesce(1).rdd.mapPartitionsWithIndex(write_partition).count()
        parts = sorted(stage.glob("part-*.csv"))
        with open(target, "w", newline="", encoding="utf-8-sig") as out:
            for i, p in enumerate(parts):
                lines = p.read_text(encoding="utf-8-sig").splitlines(keepends=True)
                if i:
                    lines = lines[1:]  # 只保留一份表头
                out.writelines(lines)
    finally:
        shutil.rmtree(stage, ignore_errors=True)
