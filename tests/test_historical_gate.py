from contextlib import contextmanager
import sys

import pytest

from scripts import historical_gate


def test_gate_restarts_workers_between_runs_and_evaluates_live_full_topology(monkeypatch, tmp_path):
    commands = []
    active = []

    @contextmanager
    def workers(n):
        assert not active
        active.extend(f"http://scorer-{i}/metrics" for i in range(n))
        yield active
        active.clear()

    def run(command, check):
        assert check and active
        commands.append((command, active.copy()))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["gate", "--prefix", "test"])
    monkeypatch.setattr(historical_gate, "workers", workers)
    monkeypatch.setattr(historical_gate.subprocess, "run", run)
    historical_gate.main()
    assert [len(urls) for _, urls in commands] == [1, 2, 3, 3, 3]
    for i, (command, urls) in enumerate(commands[:4]):
        assert command.count("--scoring-metrics-url") == len(urls)
        assert command[command.index("--days") + 1] == ("9" if i < 3 else "183")
        assert command[command.index("--per-day") + 1] == ("1000" if i < 3 else "0")
    evaluation = commands[-1][0]
    assert evaluation.count("--metrics-url") == evaluation.count("--scaling-manifest") == 3
    assert not active
    (tmp_path / "artifacts/replays/test-scale-1").mkdir(parents=True)
    with pytest.raises(SystemExit):
        historical_gate.main()


def test_samples_only_verifies_results_without_starting_full_replay(monkeypatch, tmp_path):
    from contextlib import nullcontext

    paths = []
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["gate", "--prefix", "sample", "--samples-only"])
    monkeypatch.setattr(historical_gate, "workers", lambda n: nullcontext([]))
    monkeypatch.setattr(historical_gate, "replay", lambda name, *args, **kwargs: name)
    monkeypatch.setattr(historical_gate, "compare_samples", paths.extend)
    historical_gate.main()
    assert paths == ["sample-scale-1", "sample-scale-2", "sample-scale-3"]
