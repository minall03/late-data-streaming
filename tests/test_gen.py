from streamlate.gen import make_events
from streamlate.stream import truth
def test_deterministic_and_late():
    a, b = make_events(5000), make_events(5000); assert a.equals(b)
    assert ((a.arrival_time - a.event_time).dt.total_seconds() >= 0).all() and a.arrival_time.is_monotonic_increasing
def test_truth_dedupes_and_handles_drift():
    d = make_events(5000); t = truth(d); assert t.events.sum() == d.event_id.nunique()
    assert abs(t.revenue.sum() - d.drop_duplicates("event_id").eval("amount.fillna(amount_usd)").sum()) < 1e-6
