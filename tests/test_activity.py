import json
import subprocess

import pytest

from observatory import activity


def firewall():
    table = {"family": "inet", "table": "subcon_watch"}
    return [
        {"table": {"family": "inet", "name": "subcon_watch"}},
        {"counter": {**table, "name": "letta_syn", "packets": 17}},
        {"chain": {**table, "name": "watch", "type": "filter", "hook": "output", "prio": -150, "policy": "accept"}},
        {"rule": {**table, "chain": "watch", "expr": [
            {"match": {"op": "==", "left": {"payload": {"protocol": "tcp", "field": "dport"}}, "right": 8283}},
            {"match": {"op": "==", "left": {"&": [{"payload": {"protocol": "tcp", "field": "flags"}}, 18]}, "right": 2}},
            {"counter": "letta_syn"},
        ]}},
    ]


@pytest.mark.parametrize("fault", ["missing", "input", "port", "counter", "flags", "dormant", "shadowed"])
def test_flat_detached_counter_is_unknown_even_after_stop(tmp_path, monkeypatch, fault):
    rules = firewall()
    monkeypatch.setattr(activity, "read", lambda *a, **kw: json.dumps({"nftables": rules}).encode())
    assert activity.sample({}, tmp_path, True)["status"] == "baseline"
    assert activity.sample({}, tmp_path, True)["status"] == "quiet"
    expr = rules[3]["rule"]["expr"]
    if fault == "missing":
        rules.pop()
    elif fault == "input":
        rules[2]["chain"]["hook"] = "input"
    elif fault == "port":
        expr[0]["match"]["right"] = 8284
    elif fault == "counter":
        expr[2]["counter"] = "another"
    elif fault == "flags":
        expr[1]["match"]["right"] = 16
    elif fault == "dormant":
        rules[0]["table"]["flags"] = ["dormant"]
    else:
        rules.insert(3, {"rule": {**rules[3]["rule"], "expr": [{"accept": None}]}})
    monkeypatch.setattr("sys.argv", ["activity", "--stopped", "--directory", str(tmp_path)])
    assert activity.main() == 3
    report = json.loads((tmp_path / "activity.json").read_text())
    assert report["status"] == "unknown" and report["current"]["syn"] is None
    assert report["last"]["syn"] == 17


# The SYN selector as nftables 1.0.9 prints it on the host (`nft -j -n`): the mask as a list of numbers.
HOST_SELECTOR = {"match": {"op": "==", "left": {"&": [{"payload": {"protocol": "tcp", "field": "flags"}}, [2, 16]]}, "right": 2}}


@pytest.mark.parametrize("mask", [18, "0x12", ["syn", "ack"], ["ack", "syn"], [2, 16], [16, 2], ["syn", 16]])
@pytest.mark.parametrize("right", [2, "syn", "0x02"])
def test_syn_ack_mask_in_every_spelling_is_accepted(monkeypatch, mask, right):
    rules = firewall()
    rules[3]["rule"]["expr"][1] = {"match": {"op": "==", "left": {"&": [{"payload": {"protocol": "tcp", "field": "flags"}}, mask]}, "right": right}}
    monkeypatch.setattr(activity, "read", lambda *a, **kw: json.dumps({"nftables": rules}).encode())
    assert activity.attempts() == 17


def test_the_host_dump_is_accepted(monkeypatch):
    rules = firewall()
    rules[3]["rule"]["expr"][1] = HOST_SELECTOR
    monkeypatch.setattr(activity, "read", lambda *a, **kw: json.dumps({"nftables": rules}).encode())
    assert activity.attempts() == 17


@pytest.mark.parametrize("mask, right", [
    ([2], 2), ([2, 4], 2), ([2, 16, 4], 2), ([2, 2, 16], 2), ([8, 8, 2], 2), ([1, 1, 16], 2), ([18], 2), ([], 2), ([2, "bogus"], 2), ([True, 16], 2),
    (16, 2), (22, 2), ("0x16", 2), ("syn", 2), ("0x012", 2), (True, 2),
    ([2, 16], 16), ([2, 16], 18), ([2, 16], [2, 16]), ([2, 16], "ack"), ([2, 16], None),
])
def test_any_other_selector_is_refused(monkeypatch, mask, right):
    rules = firewall()
    rules[3]["rule"]["expr"][1] = {"match": {"op": "==", "left": {"&": [{"payload": {"protocol": "tcp", "field": "flags"}}, mask]}, "right": right}}
    monkeypatch.setattr(activity, "read", lambda *a, **kw: json.dumps({"nftables": rules}).encode())
    with pytest.raises(ValueError, match="unexpected SYN selector"):
        activity.attempts()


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
        assert cmd[1:] == ["-j", "-n", "list", "table", "inet", "subcon_watch"]
        return json.dumps({"nftables": firewall()}).encode()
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
