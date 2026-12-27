"""Collector end to end against the fake deployment from test_export: ingest, idempotence, rollup, health, no leaks."""
import csv, datetime, json, sqlite3, sys, zoneinfo

from observatory import collect, health, rollup, telemetry
from tests.test_export import SECRETS, deployment  # noqa: F401  (fixture)

NOW = datetime.datetime(2026, 10, 15, 12, 0, tzinfo=datetime.timezone.utc)


def config_for(deployment, tmp_path):
    return {**deployment, "TELEMETRY_DIR": str(tmp_path / "telemetry"), "TELEMETRY_TZ": "Asia/Tokyo", "DISK_PATHS": str(tmp_path)}


def count(db, table):
    return db.execute(f'select count(*) from "{table}"').fetchone()[0]


def test_collect_end_to_end(deployment, tmp_path):
    config = config_for(deployment, tmp_path)
    ok, counts, errors = collect.run(config, since="2026-10-01", now=NOW)
    assert ok and not errors, errors
    assert counts["store/batches"] == 1 and not any(k.startswith("letta") for k in counts)
    tdir = tmp_path / "telemetry"
    db = sqlite3.connect(tdir / "telemetry.db")
    assert db.execute("select retry_reasons from batches").fetchone()[0] == "turn_failed"

    rollup = dict(db.execute("select metric, value from daily_rollup where day = '2026-10-15' and scope = 'all'").fetchall())
    assert (rollup["attempts"], rollup["retryable"], rollup["retry_reason:turn_failed"]) == (1, 1, 1)
    assert rollup["retryable_share"] == 1.0
    assert rollup["backlog_lines"] == 2 and rollup["backlog_sessions"] == 0  # 5 transcript lines, cursor at index 2

    report = json.loads((tdir / "health.json").read_text())
    levels = {c["name"]: c["level"] for c in report["checks"]}
    assert report["schema"] == "subcon_health_v1" and report["overall"] == "alert"
    assert levels["batch_retryable_share_24h"] == "alert" and not any("letta" in n for n in levels)
    assert levels["stuck_active_sessions"] == "ok"
    digest = json.loads((tdir / "digest.json").read_text())
    assert digest["day"] == "2026-10-14" and digest["overall"] == "alert"  # digest = yesterday

    # A second run is idempotent for upsert/log tables and adds one backlog sample
    ok, _, _ = collect.run(config, now=NOW + datetime.timedelta(hours=1))
    assert ok
    assert count(db, "batches") == 1 and count(db, "outcomes") == 1
    assert count(db, "backlog_samples") == 2 and count(db, "collect_runs") == 2
    assert not (tdir / "work").exists()

    for path in tdir.iterdir():
        if path.is_file():
            data = path.read_bytes()
            for secret in SECRETS:
                assert secret.encode() not in data, f"{secret!r} leaked into {path.name}"


def test_plan_lists_only_current_sources(deployment, tmp_path):
    config = config_for(deployment, tmp_path)
    assert collect.plan(config, None) == ["store", "whispers", "backlog", "recall_log", "deploy", "opencode"]
    assert collect.plan({k: v for k, v in config.items() if k != "OPENCODE_CSV_GLOBS"}) == collect.ALWAYS
    assert not any("letta" in name for name in collect.plan(config, "2026-08-01"))


def write_csv(path, rows):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def test_log_identity_survives_a_new_exporter_column(tmp_path):
    db = telemetry.connect(tmp_path / "t.db")
    row = {"batch_prefix": "batch", "bid": "012345678901", "status": "completed", "finalized_at": "2026-10-15T00:00:00Z"}
    write_csv(tmp_path / "a.csv", [row])
    write_csv(tmp_path / "b.csv", [{**row, "retry_reasons": ""}])
    telemetry.ingest_csv(db, "store/batches", tmp_path / "a.csv", "s1")
    telemetry.ingest_csv(db, "store/batches", tmp_path / "b.csv", "s2")
    assert count(db, "batches") == 1
    assert db.execute("select bid from batches").fetchone()[0] == "012345678901"  # hashed ids keep leading zeros


def test_stuck_session_needs_an_hour_over_the_gap(tmp_path):
    db = telemetry.connect(tmp_path / "t.db")
    sample = {"session": "abc", "last_processed_index": 9, "transcript_found": 1, "transcript_msgs": 100,
              "transcript_mtime": "2026-10-15T11:00:00+00:00"}
    write_csv(tmp_path / "s.csv", [sample])
    telemetry.ingest_csv(db, "backlog/backlog", tmp_path / "s.csv", "2026-10-15T11:30:00+00:00")
    stuck = lambda: health.values(db, NOW, [])["stuck_active_sessions"]
    assert stuck() == 0  # only 30 min of history
    telemetry.ingest_csv(db, "backlog/backlog", tmp_path / "s.csv", "2026-10-15T10:00:00+00:00")
    assert stuck() == 1


def test_threshold_overrides_and_levels():
    assert health.level(None, 1, 2) == "ok" and health.level(1.5, 1, 2) == "warn" and health.level(2, 1, 2) == "alert"
    assert health.thresholds({"HEALTH_DISK_USED_SHARE_ALERT": "0.95"})["disk_used_share"] == (0.80, 0.95)


def test_rollup_survives_a_column_an_older_snapshot_lacks(tmp_path):
    from observatory import rollup
    import zoneinfo
    db = telemetry.connect(tmp_path / "t.db")
    write_csv(tmp_path / "b.csv", [{"batch_prefix": "batch", "bid": "b1", "status": "retryable_failure", "finalized_at": "2026-10-15T00:00:00Z"}])
    telemetry.ingest_csv(db, "store/batches", tmp_path / "b.csv", "s1")  # no retry_reasons column at all
    metrics = rollup.compute(db, zoneinfo.ZoneInfo("Asia/Tokyo"), ["2026-10-15"])
    assert metrics[("2026-10-15", "all")]["retryable"] == 1


def failing_export(config, only, local=False, snapshot_dir=None):
    snapshot_dir.mkdir(parents=True)
    (snapshot_dir / "snapshot.json").write_text(json.dumps({"exporters": {only[0]: {"error": "exporter boom"}}}))
    return snapshot_dir


def test_failed_exporters_never_publish_green_health(deployment, tmp_path, monkeypatch):
    config = config_for(deployment, tmp_path)
    monkeypatch.setattr(collect, "export", failing_export)
    ok, _, errors = collect.run(config, now=NOW)
    assert not ok and set(errors) >= {"store", "whispers"}
    report = json.loads((tmp_path / "telemetry" / "health.json").read_text())
    levels = {c["name"]: c["level"] for c in report["checks"]}
    assert report["overall"] == "alert" and report["last_success_at"] is None
    assert levels["collector_failed_exporters"] == "alert" and levels["collector_last_success_age_h"] == "alert"


def test_partial_failures_age_out_the_last_success(deployment, tmp_path, monkeypatch):
    config = config_for(deployment, tmp_path)
    assert collect.run(config, since="2026-10-01", now=NOW)[0]
    monkeypatch.setattr(collect, "export", failing_export)
    collect.run(config, now=NOW + datetime.timedelta(hours=3))
    report = json.loads((tmp_path / "telemetry" / "health.json").read_text())
    age = next(c for c in report["checks"] if c["name"] == "collector_last_success_age_h")
    assert report["last_success_at"] == NOW.isoformat() and age["level"] == "warn" and age["value"] == 3.0


def test_backfill_recomputes_historical_days(deployment, tmp_path):
    config = config_for(deployment, tmp_path)
    later = NOW + datetime.timedelta(days=5)  # the fixture's 10-15 rows are now outside the default 3-day window
    assert collect.run(config, since="2026-10-01", now=later)[0]
    db = sqlite3.connect(tmp_path / "telemetry" / "telemetry.db")
    day = dict(db.execute("select metric, value from daily_rollup where day = '2026-10-15' and scope = 'all'").fetchall())
    assert day["attempts"] == 1 and not any(m.startswith(("steps", "failed_steps")) for m in day)


OLD_ROWS = [  # made-up values of metrics an older version computed; no current code makes them
    ("2026-10-13", "all", "steps", 40.0), ("2026-10-14", "all", "failed_steps", 2.0),
    ("2026-10-15", "all", "failed_step_share", 0.05), ("2026-10-15", "model:made-up", "prompt_tokens", 1234.0),
    ("2026-10-15", "model:made-up", "cache_hit_share", 0.5), ("2026-10-15", "all", "pg_bytes:_database", 8192.0),
    ("2026-10-02", "all", "pg_bytes:provider_traces", 1024.0)]


def rollup_rows(db, where=""):
    return db.execute(f"select day, scope, metric, value, typeof(value) from daily_rollup {where} order by 1, 2, 3").fetchall()


def test_a_recomputation_replaces_only_the_metrics_it_owns(deployment, tmp_path):
    config = config_for(deployment, tmp_path)
    assert collect.run(config, since="2026-10-01", now=NOW)[0]
    db = sqlite3.connect(tmp_path / "telemetry" / "telemetry.db")
    db.executemany("insert into daily_rollup values (?, ?, ?, ?)", OLD_ROWS)
    # owned metrics with a stale value: refreshed from the sources, or gone when the source has nothing that day
    db.execute("update daily_rollup set value = 7 where day = '2026-10-15' and scope = 'all' and metric = 'attempts'")
    db.execute("insert into daily_rollup values ('2026-10-15', 'all', 'whispers', 99)")  # no whisper in the sources
    db.execute("insert into daily_rollup values ('2026-10-14', 'all', 'retry_reason:made_up', 3)")
    db.commit()
    old = rollup_rows(db, "where metric in ('steps', 'failed_steps', 'failed_step_share', 'prompt_tokens', "
                          "'cache_hit_share') or metric like 'pg_bytes%'")
    assert len(old) == len(OLD_ROWS)

    for since in (None, "2026-10-01"):  # a normal collection (the last days), then a backfill from before every row
        assert collect.run(config, since=since, now=NOW + datetime.timedelta(hours=1))[0]
        assert rollup_rows(db, "where metric in ('steps', 'failed_steps', 'failed_step_share', 'prompt_tokens', "
                               "'cache_hit_share') or metric like 'pg_bytes%'") == old
        day = dict(db.execute("select metric, value from daily_rollup where day = '2026-10-15' and scope = 'all'").fetchall())
        assert day["attempts"] == 1 and day["recall_calls"] >= 1 and "whispers" not in day
        assert not db.execute("select 1 from daily_rollup where metric = 'retry_reason:made_up'").fetchall()


def test_every_metric_compute_makes_is_owned():
    db = sqlite3.connect(":memory:")
    at = "2026-10-15T03:00:00Z"
    db.execute("create table batches (status, finalized_at, batch_prefix, retry_reasons)")
    db.executemany("insert into batches values (?, ?, 'made-up', ?)", [("completed", at, ""), ("retryable", at, "a>b")])
    db.execute("create table whispers (created_at, source, ready_latency_ms)")
    db.executemany("insert into whispers values (?, ?, 120)", [(at, None), (at, "sync")])
    db.execute("create table intents (captured_at)")
    db.execute("insert into intents values (?)", (at,))
    db.execute("create table intent_outcomes (recorded_at, outcome)")
    db.execute("insert into intent_outcomes values (?, 'accepted')", (at,))
    db.execute("create table recall_events (ts, event)")
    db.executemany("insert into recall_events values (?, ?)", [(at, "start"), (at, "failure")])
    db.execute("create table opencode_requests (started_at, input_tokens, cache_read_tokens, cost, outcome, status_code)")
    db.executemany("insert into opencode_requests values (?, ?, ?, 0.1, ?, 400)", [(at, 900, 100, "failed"), (at, 10, 90, "ok")])
    db.execute("create table backlog_samples (sampled_at, transcript_found, transcript_msgs, last_processed_index)")
    db.execute("insert into backlog_samples values (?, 1, 10, 2)", (at,))
    made = {m for metrics in rollup.compute(db, zoneinfo.ZoneInfo("Asia/Tokyo"), ["2026-10-15"]).values() for m in metrics}
    assert made >= rollup.OWNED_METRICS  # every source filled: each exact name is made at least once
    assert {m for m in made if m.startswith(rollup.OWNED_PREFIXES)} == {"retry_reason:a", "retry_reason:b", "opencode_failed:400"}
    assert all(rollup.owned(m) for m in made)


def test_plan_does_not_touch_an_existing_database(deployment, tmp_path, monkeypatch):
    config = config_for(deployment, tmp_path)
    env = tmp_path / "collect.env"
    env.write_text("".join(f"{k}={v}\n" for k, v in config.items()))
    assert collect.run(config, since="2026-10-01", now=NOW)[0]
    tdir = tmp_path / "telemetry"
    # Keep the collector's normal WAL mode: even a read-only open would add -wal / -shm sidecars here
    assert sqlite3.connect(tdir / "telemetry.db").execute("pragma journal_mode").fetchone()[0] == "wal"
    snapshot = lambda: {str(p.relative_to(tdir)): p.read_bytes() for p in tdir.rglob("*") if p.is_file()}
    before = snapshot()
    monkeypatch.setattr(sys, "argv", ["collect", "--config", str(env), "--plan"])
    collect.main()
    after = snapshot()
    assert after == before


def test_no_letta_configuration_is_a_clean_run(deployment, tmp_path):
    """Letta is retired: a run with no Letta settings at all has no Letta source, check, warning or failure."""
    cfg = config_for(deployment, tmp_path)
    assert not any(k.startswith(("LETTA", "COLLECT_LETTA")) for k in cfg)
    for since in ("2026-10-01", None):
        ok, counts, errors = collect.run(cfg, since=since, now=NOW)
        assert ok and not errors
        assert counts["store/batches"] and not any("letta" in k for k in counts)
    tdir = tmp_path / "telemetry"
    report = json.loads((tdir / "health.json").read_text())
    assert report["collector"]["errors"] == []
    assert not any("letta" in c["name"] or c["name"] == "blocks_over_limit" for c in report["checks"])
    assert "letta" not in report["info"]
    assert all(c["level"] == "ok" or c["name"] == "batch_retryable_share_24h" for c in report["checks"]), report["checks"]
    assert "trace_retention_last_ok_age_h" in {c["name"] for c in report["checks"]}
    assert all(c["level"] == "ok" for c in report["checks"] if c["name"].startswith(("trace_retention", "collector_")))
    digest = json.loads((tdir / "digest.json").read_text())
    assert "letta" not in digest and not {"steps", "failed_steps", "cache_hit_share"} & set(digest["metrics"])
    assert "Letta" not in (tdir / "charts/latest/report.html").read_text()
    assert "letta" not in json.loads((tdir / "charts/latest/metrics.json").read_text())
    # a pre-existing database that still holds old Letta tables is left alone and does not change the result
    db = sqlite3.connect(tdir / "telemetry.db")
    db.execute("create table letta_steps (step text, status text, created_at text)")
    db.execute("insert into letta_steps values ('s', 'FAILED', '2026-10-15T00:00:00+00:00')")
    db.commit()
    db.close()
    assert collect.run(cfg, now=NOW)[0]
    assert not any("letta" in c["name"] for c in json.loads((tdir / "health.json").read_text())["checks"])


def test_retention_suspended_drops_only_its_own_check(deployment, tmp_path):
    cfg = dict(config_for(deployment, tmp_path), TRACE_RETENTION_SUSPENDED="1")
    assert collect.run(cfg, now=NOW)[0]
    names = {c["name"] for c in json.loads((tmp_path / "telemetry/health.json").read_text())["checks"]}
    assert "trace_retention_last_ok_age_h" not in names and "collector_failed_exporters" in names


def test_empty_mount_is_not_a_healthy_store(deployment, tmp_path):
    root = tmp_path / "mount"
    root.mkdir()
    cfg = dict(config_for(deployment, tmp_path), STORE_DIR=str(root))
    ok, counts, errors = collect.run(cfg, now=NOW)
    assert not ok and "store" in errors
    report = json.loads((tmp_path / "telemetry/health.json").read_text())
    assert "store" in report["collector"]["errors"] and report["overall"] != "ok"
    assert any(k.startswith("backlog/") for k in counts)
    (root / "memories.jsonl").touch()
    assert collect.run(cfg, now=NOW)[0]
