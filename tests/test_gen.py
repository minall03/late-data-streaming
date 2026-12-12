from streamlate.gen import make_events
from streamlate.stream import truth
def test_deterministic_and_late():
    a, b = make_events(5000), make_events(5000); assert a.equals(b)
    assert ((a.arrival_time - a.event_time).dt.total_seconds() >= 0).all() and a.arrival_time.is_monotonic_increasing
def test_truth_dedupes_and_handles_drift():
    d = make_events(5000); t = truth(d); assert t.events.sum() == d.event_id.nunique()
    assert abs(t.revenue.sum() - d.drop_duplicates("event_id").eval("amount.fillna(amount_usd)").sum()) < 1e-6
def test_duplicates_are_later_redeliveries_of_the_same_event():
    d = make_events(20000, dup_rate=0.05); dup = d[d.event_id.duplicated(keep=False)]
    assert d.event_id.duplicated().sum() == 1000 and d.event_id.nunique() == 20000
    g = dup.groupby("event_id")
    assert (g.size() == 2).all()
    assert (g[["event_time", "user_id", "event_type"]].nunique() == 1).all().all()   # same payload
    assert (g.arrival_time.max() > g.arrival_time.min()).all()                        # redelivered later
