import json
import subprocess

import pytest

from observatory import activity


def test_read_only_and_outages(tmp_path, monkeypatch):
    cfg = dict(LETTA_AGENT_ID="agent-demo", LETTA_PSQL="fake", LETTA_PG_ARGS="-h localhost")
    calls = []
    def fake(cmd, **kw):
        calls.append(cmd)
        assert kw["timeout"] and kw["stderr"] == subprocess.DEVNULL
        if cmd[0] == "fake":
            assert "default_transaction_read_only=on" in kw["env"]["PGOPTIONS"]
            assert "agent-demo" not in str(cmd)
            assert kw["input"].count(b"agent_id = 'agent-demo'") == 3
            return b"1|2|3\n"
        assert cmd[1:4] == ["-j", "list", "counter"]
        return b'{"nftables":[{"counter":{"packets":17}}]}'
    monkeypatch.setattr(subprocess, "check_output", fake)
    assert activity.sample(cfg, tmp_path, False)["status"] == "baseline"
    assert activity.sample(cfg, tmp_path, False)["status"] == "quiet"
    def down(*args, **kw):
        raise subprocess.TimeoutExpired("private", 1)
    monkeypatch.setattr(subprocess, "check_output", down)
    report = activity.sample(cfg, tmp_path, False)
    assert report["status"] == "unknown" and report["current"]["runs"] is None
    assert report["last"]["runs"] == 2
    assert "private" not in (tmp_path / "activity.json").read_text()
    assert (tmp_path / "activity.json").stat().st_mode & 0o777 == 0o600
    monkeypatch.setattr(subprocess, "check_output", fake)
    assert activity.sample(cfg, tmp_path, False)["status"] == "quiet"
    with pytest.raises(ValueError):
        activity.query(dict(cfg, LETTA_AGENT_ID="'bad"))


def test_signals_are_independent(tmp_path, monkeypatch):
    monkeypatch.setattr(activity, "query", lambda _: (1, 2, 3))
    monkeypatch.setattr(activity, "attempts", lambda: 10)
    cfg = {"LETTA_AGENT_ID": "agent-demo"}
    activity.sample(cfg, tmp_path, False)
    monkeypatch.setattr(activity, "query", lambda _: (2, 3, 4))
    assert activity.sample(cfg, tmp_path, False)["alerts"] == ["conversations", "runs", "steps"]
    monkeypatch.setattr(activity, "query", lambda _: pytest.fail("PG disabled"))
    monkeypatch.setattr(activity, "attempts", lambda: 11)
    assert activity.sample(cfg, tmp_path, True)["alerts"] == ["syn"]
    monkeypatch.setattr(activity, "attempts", lambda: 0)
    assert activity.sample(cfg, tmp_path, True)["status"] == "reset"
    assert activity.sample(cfg, tmp_path, True)["status"] == "quiet"
    assert json.loads((tmp_path / "activity.json").read_text())["last"]["steps"] == 4


def test_stopped_keeps_syn_baseline_after_credential_removal(tmp_path, monkeypatch):
    monkeypatch.setattr(activity, "query", lambda _: (0, 0, 0))
    monkeypatch.setattr(activity, "attempts", lambda: 12)
    activity.sample({"LETTA_AGENT_ID": "agent-demo"}, tmp_path, False)
    monkeypatch.setattr(activity, "attempts", lambda: 13)
    assert activity.sample({}, tmp_path, True)["alerts"] == ["syn"]


def test_unconfigured_gap_and_invalid_state(tmp_path, monkeypatch):
    cfg = {"LETTA_AGENT_ID": "agent-demo"}
    monkeypatch.setattr(activity, "attempts", lambda: 10)
    def query(config):
        if not config:
            raise KeyError()
        return (1, 2, 3)
    monkeypatch.setattr(activity, "query", query)
    activity.sample(cfg, tmp_path, False)
    assert activity.sample({}, tmp_path, False)["status"] == "unknown"
    monkeypatch.setattr(activity, "query", lambda _: (1, 3, 3))
    assert activity.sample(cfg, tmp_path, False)["alerts"] == ["runs"]
    path = tmp_path / "activity.json"
    path.write_text("{}")
    with pytest.raises(ValueError):
        activity.sample(cfg, tmp_path, False)
    assert path.read_text() == "{}"
