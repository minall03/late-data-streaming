"""Restart and state-eviction tests. These run REAL Spark Structured Streaming (local[2], file source and sink), so they need Java.
What they do not cover: a hard kill (the query is stopped cleanly with q.stop(), then restarted from the same checkpoint),
Kafka, or a cluster."""
import pandas as pd, pytest
from streamlate.gen import make_events
from streamlate.stream import write_micro_batches, run

@pytest.fixture(scope="module")
def data(tmp_path_factory):
    d = tmp_path_factory.mktemp("in")
    df = make_events(n=30_000, hours=2, dup_rate=0.02)
    write_micro_batches(df, str(d / "in"), batches=12)
    return df, str(d / "in")

def _read(sp, path):
    o = sp.read.parquet(path).toPandas(); o["window_start"] = pd.to_datetime(o.window_start)
    return o.sort_values(["window_start", "event_type"]).reset_index(drop=True)

def test_restart_from_checkpoint_matches_an_uninterrupted_run(data, tmp_path):
    _, src = data
    sp, _ = run(src, str(tmp_path / "full"), watermark="5 minutes")
    full = _read(sp, str(tmp_path / "full"))
    out = str(tmp_path / "restarted")
    run(src, out, watermark="5 minutes", stop_after_batches=4)                  # stop part-way through the input
    partial = _read(sp, out) if any(True for _ in __import__("os").scandir(out)) else full.iloc[0:0]
    sp, prog = run(src, out, watermark="5 minutes", resume=True)                 # restart with the same checkpoint
    again = _read(sp, out)
    assert len(again) == len(full)
    pd.testing.assert_frame_equal(again, full)                                  # nothing lost, nothing counted twice
    assert again.duplicated(["window_start", "event_type"]).sum() == 0          # no window emitted twice
    assert prog[0]["batch"] > 0                                                 # resumed at a later batch id, did not start over

def test_old_dedup_and_window_state_is_evicted(data, tmp_path):
    df, src = data
    sp, prog = run(src, str(tmp_path / "o"), watermark="1 minutes")
    peak = max(p["state_rows"] for p in prog)
    assert peak > 0
    assert peak < 0.5 * df.event_id.nunique()        # state follows the watermark, not the whole history
    assert prog[-1]["state_rows"] < peak             # and shrinks once the sentinel pushes the watermark past everything

def test_bigger_watermark_keeps_more_state(data, tmp_path):
    _, src = data
    _, small = run(src, str(tmp_path / "s"), watermark="1 minutes")
    _, big = run(src, str(tmp_path / "b"), watermark="30 minutes")
    assert max(p["state_rows"] for p in big) > max(p["state_rows"] for p in small)
