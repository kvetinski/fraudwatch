import json
import urllib.parse

from scripts import smoke_k8s


def test_loki_transaction_query_uses_bounded_application_log_selector(monkeypatch):
    requested_url = ""

    def fake_get(url: str, *, timeout: float = 3) -> str:
        nonlocal requested_url
        requested_url = url
        return json.dumps(
            {
                "status": "success",
                "data": {
                    "resultType": "streams",
                    "result": [{"stream": {}, "values": [["1", "line"]]}],
                },
            }
        )

    monkeypatch.setattr(smoke_k8s, "get", fake_get)
    monkeypatch.setattr(smoke_k8s.time, "time_ns", lambda: 600_000_000_000)

    assert smoke_k8s.loki_has_transaction_log("http://loki", "k8s-smoke-123")

    parsed = urllib.parse.urlparse(requested_url)
    params = urllib.parse.parse_qs(parsed.query)
    assert parsed.path == "/loki/api/v1/query_range"
    assert params["query"] == [
        '{namespace="fraudwatch", service_name="ingestion"} |= "k8s-smoke-123"'
    ]
    assert params["start"] == ["300000000000"]
    assert params["end"] == ["600000000000"]
    assert params["limit"] == ["20"]


def test_loki_transaction_query_reports_no_matching_streams(monkeypatch):
    monkeypatch.setattr(
        smoke_k8s,
        "get",
        lambda *_args, **_kwargs: json.dumps(
            {
                "status": "success",
                "data": {"resultType": "streams", "result": []},
            }
        ),
    )

    assert not smoke_k8s.loki_has_transaction_log("http://loki", "missing")


def test_label_recovery_is_exclusive_to_ephemeral_kind(monkeypatch):
    calls = []
    monkeypatch.setattr(smoke_k8s.subprocess, "run", lambda *args, **kwargs: calls.append((args, kwargs)))
    smoke_k8s.check_ci_labels("fraudwatch", "local", 60)
    assert not calls
    smoke_k8s.check_ci_labels("kind-fraudwatch-ci", "synthetic", 60)
    (cmd,), options = calls.pop()
    assert cmd[-5:] == ["deployment/labels", "--", "python", "-", "synthetic"]
    assert options["check"] and options["timeout"] == 60
    assert b"label_recovery" in options["input"]
