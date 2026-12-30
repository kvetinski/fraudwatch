from io import BytesIO
import os

import psycopg
import pytest

from services.monitor import monitor


def test_scoring_identity_fails_closed_on_missing_or_ambiguous_metrics(monkeypatch):
    digest = "sha256:" + "a" * 64
    metric = ('fraudwatch_scoring_model_info{model_reference="v1",'
              f'model_digest="{digest}",feature_schema_version="1"}} 1\n').encode()
    for raw, expected in ((metric, ("v1", digest, "1")), (b"", None), (metric * 2, None)):
        monkeypatch.setattr(monitor, "urlopen", lambda *a, **kw: BytesIO(raw))
        assert monitor.scoring_identity() == expected


def test_snapshot_matches_loaded_model_and_ages_old_recomputations():
    if not os.getenv("TEST_DATABASE_URL"):
        pytest.skip("TEST_DATABASE_URL not configured")
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        conn.execute("CREATE TEMP TABLE model_monitor_snapshots AS "
                     "SELECT * FROM public.model_monitor_snapshots WITH NO DATA")
        conn.execute("""
            INSERT INTO model_monitor_snapshots
            (model_reference, model_digest, feature_schema_version,
             sample_count, window_end, evaluated_at)
            VALUES ('m', 'a', '1', 1, now() - interval '10 days', now()),
                   ('m', 'b', '1', 2, now() - interval '7 days', now()),
                   ('m', 'b', '1', 3, now() - interval '9 days', now()),
                   ('m', 'b', '1', 4, now() + interval '1 day', now())
        """)
        assert monitor.latest_snapshot(conn, None) is None
        assert monitor.latest_snapshot(conn, ("m", "b", "2")) is None
        assert monitor.latest_snapshot(conn, ("m", "b", "1"))[:2] == (0, 2)
        assert monitor.latest_snapshot(conn, ("m", "a", "1"))[:2] == (259200, 1)


@pytest.mark.parametrize("outcome,ready,interval", [("empty", True, 3600), ("failed", False, 60)])
def test_scheduler_distinguishes_empty_windows_from_evaluation_errors(monkeypatch, outcome, ready, interval):
    from types import SimpleNamespace
    from scripts import model_monitor

    snapshots = []

    def evaluate(*args, **kwargs):
        if outcome == "empty":
            raise model_monitor.EmptyWindow()
        raise RuntimeError("database unavailable")

    def serve(port, health, bind):
        snapshots.append(health)

    def stop(delay):
        assert delay == interval
        raise StopIteration

    monkeypatch.setattr(model_monitor, "evaluate", evaluate)
    monkeypatch.setattr(model_monitor, "start_worker_metrics", serve)
    monkeypatch.setattr(model_monitor.time, "sleep", stop)
    options = SimpleNamespace(interval_seconds=3600, health_port=9104, label_lag_days=7,
                              database_url="", baseline="")
    with pytest.raises(StopIteration):
        model_monitor.schedule(options)
    assert snapshots[0].snapshot()["ready"] is ready
