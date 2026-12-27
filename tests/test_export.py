"""End-to-end: run every exporter locally against a fake deployment full of secret text,
then check that none of the secrets reach the snapshot and that structure survives."""
import csv, json, os, pathlib, subprocess

import pytest

import hashlib

from observatory.export import EXPORTERS, default_exporters, export

h = lambda value: hashlib.sha256(value.encode()).hexdigest()[:12]

FAKE_PSQL = pathlib.Path(__file__).parent / "fake_psql.py"  # used by the trace archive tests
ALL = list(EXPORTERS)

SECRET = "SECRET-いちご-text"
SECRETS = [SECRET, "Kohaku said hello", "my private feeling", "/root/private-dir-name", "Very Secret Commit"]


def write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\nnot json at all\n")


@pytest.fixture
def deployment(tmp_path):
    store = tmp_path / "store"
    write_jsonl(store / "memories.jsonl", [{"memory_id": "m1", "kind": "preference", "status": "active", "created_at": "2026-10-01T00:00:00Z",
                                            "summary": SECRET, "payload": {"text": SECRET, "Kohaku said hello": 1}, "participants": ["a", "b"]}])
    write_jsonl(store / "batches.jsonl", [{"batch_id": "batch_abc", "attempt_id": "at1", "status": "retryable_failure",
                                           "created_at": "2026-10-15T00:00:00Z", "finalized_at": "2026-10-15T00:01:00Z",
                                           "retry_reasons": ["turn_failed"]}])
    write_jsonl(store / "outcomes.jsonl", [{"memory_id": "m1", "batch_id": "batch_abc", "outcome": "rejected",
                                            "rejection_code": "Kohaku said hello", "reason": SECRET, "recorded_at": "2026-10-15T00:00:30Z"}])
    write_jsonl(store / "evidence.jsonl", [
        {"memory_id": "m1", "role": "user", "quote": SECRET, "captured_at": "2026-10-01T00:00:00Z", "tool_name": "Bash"},
        {"memory_id": "m1", "role": "assistant", "tool_name": "mcp__kohaku-relationship-memory__memory_remember_with_feeling_v2"},
        {"memory_id": "m1", "role": "assistant", "tool_name": "Kohaku said hello"},
    ])
    write_jsonl(store / "assistant-intents.jsonl", [{"intent_id": "i1", "session_id": "s1", "tool_name": "memory_remember",
                                                     "memory": {"text": SECRET}, "feel": {"text": "my private feeling"}, "captured_at": SECRET}])
    write_jsonl(store / "assistant-intent-outcomes.jsonl", [{"intent_id": "i1", "batch_id": "batch_abc", "outcome": "deferred",
                                                             "reason": SECRET, "recorded_at": "2026-10-15T00:01:00Z"}])
    whispers = tmp_path / "whispers"
    (whispers / "s1").mkdir(parents=True)
    (whispers / "s1" / "w1.json.delivered").write_text(json.dumps({"text": SECRET, "source": "sync", "ready_latency_ms": 33000}))
    home = tmp_path / "home"
    write_jsonl(home / ".claude" / "projects" / "p" / "s1.jsonl", [{"message": SECRET}] * 5)
    (home / ".letta" / "claude").mkdir(parents=True)
    (home / ".letta" / "claude" / "session-s1.json").write_text(json.dumps({"sessionId": "s1", "lastProcessedIndex": 2, "note": SECRET}))
    log = tmp_path / "recall" / "recall_runtime.log"
    log.parent.mkdir()
    log.write_text(f"[2026-10-15T00:00:00Z] Starting recall r1 in isolated conversation\n"
                   f"[2026-10-15T00:00:01Z] Recall r1 query: {SECRET}\n"
                   f"[2026-10-15T00:00:02Z] Recall r1 prefetched evidence: relationship=3, transcript_hits=7\n")
    repo = tmp_path / "checkouts" / "claude-subconscious"
    repo.mkdir(parents=True)
    env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}
    git = lambda *a: subprocess.run(["git", "-C", str(repo), *a], check=True, capture_output=True, env=env)
    git("init", "-q")
    git("commit", "-q", "--allow-empty", "-m", "Very Secret Commit")

    downloads = tmp_path / "downloads"
    downloads.mkdir()
    header = ["id", "requestID", "startedAt", "finishedAt", "durationMs", "outcome", "category", "protocol", "product", "stream",
              "sessionID", "userAgent", "serviceAPIKeyID", "requestedModel", "model", "provider", "statusCode", "errorCode",
              "errorMessage", "finish", "timeToFirstTokenMs", "inputTokens", "outputTokens", "reasoningEffort", "reasoningTokens",
              "cacheReadTokens", "cacheWriteTokens", "cacheWrite1hTokens", "cost", "providerCost", "city", "requestHeaders",
              "metadata", "attemptCount"]
    ok = ["req-1", "req-1", "1792069307706", "1792069319066", "11360", "succeeded", "inference", "openai-chat", "go", "false",
          "conv-1", SECRET, "key_" + SECRET, "deepseek-v4.1-flash", "deepseek-v4.1-flash", "opencode", "200", "", "", "", "9558",
          "10803", "399", "", "316", "230784", "0", "", "0.0025522", "", "Kohaku said hello",
          json.dumps({"x-opencode-session": SECRET, "messages": [SECRET]}), json.dumps({"note": "my private feeling"}), "1"]
    failed = ["req-2", "req-2", "1792069400000", "1792069401000", "1000", "failed", "inference", "openai-chat", "go", "false",
              "conv-1", "", "", "deepseek-v4.1-flash", "deepseek-v4.1-flash", "opencode", "400", "inference_failed",
              f"upstream said: {SECRET}", "", "", "0", "0", "", "", "0", "0", "", "0", "", "", "", "", "1"]
    for name, rows in (("request-logs-a.csv", [ok, failed]), ("request-logs-b.csv", [failed])):  # overlapping downloads
        with open(downloads / name, "w", newline="") as f:
            csv.writer(f, quoting=csv.QUOTE_ALL).writerows([header, *rows])
    return {
        "STORE_DIR": str(store), "WHISPER_DIRS": str(whispers), "CLAUDE_HOME": str(home),
        "RECALL_LOG_GLOBS": str(log.parent / "*.log"), "DEPLOY_GIT_GLOBS": str(tmp_path / "checkouts" / "*"),
        "OPENCODE_CSV_GLOBS": str(downloads / "request-logs-*.csv"),
    }


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def test_no_secret_leaves_the_exporters(deployment, tmp_path):
    snap = export(deployment, ALL, local=True, snapshot_dir=tmp_path / "snap")
    files = [p for p in snap.rglob("*") if p.is_file()]
    assert {p.parent.name for p in files if p.name == "manifest.json"} == set(EXPORTERS)
    for p in files:
        text = p.read_text()
        for secret in SECRETS:
            assert secret not in text, f"{secret!r} leaked into {p.relative_to(snap)}"


def test_structure_survives_sanitizing(deployment, tmp_path):
    snap = export(deployment, ALL, local=True, snapshot_dir=tmp_path / "snap")
    mem = read(snap / "store" / "memories.csv")[0]
    assert mem["kind"] == "preference" and mem["summary_chars"] == str(len(SECRET)) and mem["n_participants"] == "2"
    assert mem["payload_lens"] == "<redacted>"  # a key that isn't an identifier is itself treated as content
    batch = read(snap / "store" / "batches.csv")[0]
    assert batch["batch_prefix"] == "batch" and batch["status"] == "retryable_failure" and len(batch["attempt"]) == 12
    assert batch["retry_reasons"] == "turn_failed"
    assert read(snap / "store" / "outcomes.csv")[0]["rejection_code"] == "<redacted>"
    assert [e["tool_name"] for e in read(snap / "store" / "evidence.csv")] == [
        "Bash", "mcp__kohaku-relationship-memory__memory_remember_with_feeling_v2", "<redacted>"]
    assert read(snap / "store" / "intent_outcomes.csv")[0]["outcome"] == "deferred"
    assert read(snap / "store" / "intents.csv")[0]["captured_at"] == "<redacted>"
    assert read(snap / "whispers" / "whispers.csv")[0]["ready_latency_ms"] == "33000"
    backlog = read(snap / "backlog" / "backlog.csv")[0]
    assert backlog["transcript_msgs"] == "5" and backlog["last_processed_index"] == "2"
    assert [e["event"] for e in read(snap / "recall_log" / "recall_events.csv")] == ["start", "prefetch"]
    assert read(snap / "deploy" / "reflog.csv")[0]["action"] == "commit"
    manifest = json.loads((snap / "store" / "manifest.json").read_text())
    assert manifest["tables"]["outcomes"]["redacted_cells"] == 1
    assert json.loads((snap / "snapshot.json").read_text())["exporters"]["store"]["memories"]["rows"] == 1


def test_opencode_structure(deployment, tmp_path):
    snap = export({**deployment, "SSH_HOST": "unreachable.invalid"}, ["opencode"], snapshot_dir=tmp_path / "snap")  # local despite SSH
    ok, failed = read(snap / "opencode" / "requests.csv")  # the duplicate row from the second download is gone
    assert (ok["model"], ok["outcome"], ok["stream"]) == ("deepseek-v4.1-flash", "succeeded", "0")
    assert (ok["input_tokens"], ok["cache_read_tokens"], ok["ttft_ms"], ok["cost"]) == ("10803", "230784", "9558", "0.0025522")
    assert ok["started_at"] == "2026-10-15T13:01:47.706000+00:00" and ok["conversation"] == h("conv-1")
    assert (failed["status_code"], failed["error_code"]) == ("400", "inference_failed")
    manifest = json.loads((snap / "opencode" / "manifest.json").read_text())
    assert manifest["tables"]["requests"] == {"rows": 2, "redacted_cells": 0} and manifest["notes"]["files"] == 2


def test_opencode_runs_by_default_only_when_configured():
    assert "opencode" in default_exporters({"OPENCODE_CSV_GLOBS": "x"})
    assert "opencode" not in default_exporters({})
    assert not any("letta" in name for name in EXPORTERS)
