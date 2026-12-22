"""Spark Structured Streaming job: dedupe, 5-minute event-time windows, watermark, per-batch health metrics."""
import os, shutil, json, time
from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA = T.StructType([T.StructField(n, t) for n, t in [("event_id", T.LongType()), ("event_time", T.TimestampType()), ("user_id", T.LongType()),
    ("event_type", T.StringType()), ("amount", T.DoubleType()), ("arrival_time", T.TimestampType()), ("amount_usd", T.DoubleType())]])

def spark():
    return (SparkSession.builder.master("local[2]").appName("streamlate").config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())

def write_micro_batches(df, d, batches=40):
    import time as _t, pandas as pd
    kw = dict(index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    step = -(-len(df) // batches)
    for i in range(batches): df.iloc[i * step:(i + 1) * step].to_parquet(f"{d}/part-{i:04d}.parquet", **kw)
    # Final "flush" batch: one sentinel event far in the future. Append mode only emits a window once the watermark passes it,
    # so without it the last windows never get written when the job stops. Spark's file source reads oldest-first, so it is written last.
    _t.sleep(1.1)
    s = df.iloc[:1].copy(); s["event_id"] = -1; s["event_time"] = df.event_time.max() + pd.Timedelta(days=1); s["arrival_time"] = df.arrival_time.max() + pd.Timedelta(seconds=1)
    s.to_parquet(f"{d}/part-9999.parquet", **kw)

def run(src, out, watermark="10 minutes", window="5 minutes", ckpt=None, resume=False, stop_after_batches=None):
    """resume=True keeps `out` and the checkpoint so a second call continues where the first stopped.
    stop_after_batches=N stops the query (a clean stop, not a kill) once batch N-1 has finished, to test restart."""
    sp = spark(); ckpt = ckpt or out + "_ckpt"
    if not resume: shutil.rmtree(out, ignore_errors=True); shutil.rmtree(ckpt, ignore_errors=True)
    s = sp.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).parquet(src)
    s = s.withColumn("amount", F.coalesce("amount", "amount_usd")).drop("amount_usd")          # tolerate the renamed column
    s = s.withWatermark("event_time", watermark).dropDuplicates(["event_id", "event_time"])  # event_time in the key lets Spark evict old dedup state; with event_id alone state grew forever
    agg = s.groupBy(F.window("event_time", window).alias("w"), "event_type").agg(F.count("*").alias("events"), F.round(F.sum("amount"), 2).alias("revenue"))
    flat = agg.select(F.col("w.start").alias("window_start"), "event_type", "events", "revenue")
    q = flat.writeStream.outputMode("append").format("parquet").option("path", out).option("checkpointLocation", ckpt)
    q = (q.trigger(processingTime="0 seconds") if stop_after_batches else q.trigger(availableNow=True)).start()
    if stop_after_batches:
        while q.isActive and (q.lastProgress is None or q.lastProgress["batchId"] < stop_after_batches - 1): time.sleep(0.2)
        q.stop()
    else: q.awaitTermination()
    prog = q.recentProgress
    return sp, [dict(batch=p["batchId"], rows=p["numInputRows"], watermark=p["eventTime"].get("watermark"), state_rows=sum(o.get("numRowsTotal", 0) for o in p["stateOperators"]) if p.get("stateOperators") else 0) for p in prog]

def truth(df, window="5min"):
    d = df.drop_duplicates("event_id").copy(); d["amount"] = d.amount.fillna(d.amount_usd)
    d["window_start"] = d.event_time.dt.floor(window)
    return d.groupby(["window_start", "event_type"]).agg(events=("event_id", "size"), revenue=("amount", "sum")).reset_index()
