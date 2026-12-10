"""Sweep watermark delay: more patience = less data dropped, but results are emitted later and state is bigger."""
import json, sys, time, pandas as pd, numpy as np
from streamlate.gen import make_events
from streamlate.stream import write_micro_batches, run, truth
df = make_events(); write_micro_batches(df, "data/in"); T = truth(df)
print(f"events {len(df):,} (dupes {df.event_id.duplicated().sum():,}); lateness p50/p99/p99.9 (s):", [round(float(x), 1) for x in (df.arrival_time - df.event_time).dt.total_seconds().quantile([.5, .99, .999])])
rows = []
for wm in ["1 minutes", "5 minutes", "10 minutes", "30 minutes", "2 hours"]:
    t = time.time(); sp, prog = run("data/in", f"data/out_{wm.replace(' ','_')}", watermark=wm)
    o = sp.read.parquet(f"data/out_{wm.replace(' ','_')}").toPandas(); o["window_start"] = pd.to_datetime(o.window_start)
    m = T.merge(o, on=["window_start", "event_type"], how="left", suffixes=("", "_s")).fillna({"events_s": 0, "revenue_s": 0})
    lost = 1 - m.events_s.sum() / m.events.sum(); revlost = 1 - m.revenue_s.sum() / m.revenue.sum()
    exact = float((m.events_s == m.events).mean())
    rows.append(dict(watermark=wm, events_lost_pct=round(float(100 * lost), 3), revenue_lost_pct=round(float(100 * revlost), 3), windows_exact_pct=round(100 * exact, 1), wait_before_result_min=int(wm.split()[0]) * (60 if "hour" in wm else 1) + 5, runtime_s=round(time.time() - t)))
    print(rows[-1], flush=True)
pd.DataFrame(rows).to_csv("results/watermark_sweep.csv", index=False); json.dump(rows, open("results/watermark_sweep.json", "w"), indent=1)
