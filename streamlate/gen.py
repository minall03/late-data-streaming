"""Synthetic clickstream with realistic lateness: most events arrive within seconds, a heavy tail arrives minutes-hours late,
plus duplicates and a schema-drift episode. Deterministic (seeded)."""
import numpy as np, pandas as pd

def make_events(n=300_000, hours=4, seed=7, dup_rate=0.01):
    r = np.random.default_rng(seed)
    t0 = pd.Timestamp("2024-03-01 00:00:00")
    et = t0 + pd.to_timedelta(np.sort(r.uniform(0, hours * 3600, n)), unit="s")
    # lateness: 92% ~ exp(mean 3s), 7% ~ exp(mean 90s), 1% ~ exp(mean 25min)
    u = r.random(n)
    late = np.where(u < .92, r.exponential(3, n), np.where(u < .99, r.exponential(90, n), r.exponential(1500, n)))
    df = pd.DataFrame({"event_id": np.arange(n), "event_time": et, "user_id": r.integers(0, 20000, n),
                       "event_type": r.choice(["view", "click", "add_to_cart", "purchase"], n, p=[.7, .2, .07, .03]),
                       "amount": np.where(r.random(n) < .03, np.round(r.gamma(3, 30, n), 2), 0.0)})
    df["arrival_time"] = df.event_time + pd.to_timedelta(late, unit="s")
    d = df.sample(frac=dup_rate, random_state=seed).copy(); d["arrival_time"] += pd.to_timedelta(r.exponential(5, len(d)), unit="s")
    df = pd.concat([df, d]).sort_values("arrival_time").reset_index(drop=True)
    # schema drift: from 70% of the stream, upstream renames amount -> amount_usd on some producers
    cut = int(len(df) * .7); df["amount_usd"] = np.nan
    m = (df.index >= cut) & (r.random(len(df)) < .5); df.loc[m, "amount_usd"] = df.loc[m, "amount"]; df.loc[m, "amount"] = np.nan
    return df
