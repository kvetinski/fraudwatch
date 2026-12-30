import socket

import pytest

from scripts import demo


def test_busy_port_is_reported():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        port = sock.getsockname()[1]
        with pytest.raises(SystemExit, match=str(port)):
            demo.check_ports([port])


def test_demo_refuses_to_target_an_existing_compose_project(tmp_path, monkeypatch):
    marker = tmp_path / "project"
    monkeypatch.setattr(demo, "STATE", tmp_path)
    monkeypatch.setattr(demo, "MARKER", marker)
    with pytest.raises(SystemExit, match="Missing demo marker"):
        demo.project_name()
    marker.write_text("infra")
    with pytest.raises(SystemExit, match="Invalid demo marker"):
        demo.project_name()
    marker.write_text("fwdemo-1234567890abcdef\n")
    assert demo.project_name() == "fwdemo-1234567890abcdef"


def test_redelivery_waits_for_last_outbox_batch(monkeypatch):
    monkeypatch.syspath_prepend(str(demo.ROOT / "scripts"))
    import demo_redelivery

    offsets = iter([{0: 10}, {0: 12}, {0: 13}])
    monkeypatch.setattr(demo_redelivery, "offsets", lambda: next(offsets))
    monkeypatch.setattr(demo_redelivery.time, "sleep", lambda _: None)
    demo_redelivery.wait_drained(12)
    with pytest.raises(RuntimeError, match="saw 13"):
        demo_redelivery.wait_drained(12)
