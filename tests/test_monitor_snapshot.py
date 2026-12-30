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
