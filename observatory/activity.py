"""Independent one-shot monitor. No HTTP, message reads or telemetry database."""
import argparse
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile

from observatory.export import load_config

TABLES = ("conversations", "runs", "steps")


def read(cmd, **kwargs):
    return subprocess.check_output(cmd, timeout=10, stderr=subprocess.DEVNULL,
                                   **kwargs)


def query(config):
    agent = config["LETTA_AGENT_ID"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", agent):
        raise ValueError("invalid agent")
    sql = "SELECT " + ", ".join(
        f"(SELECT count(*) FROM {table} WHERE agent_id = '{agent}')" for table in TABLES)
    env = dict(os.environ, PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=5000")
    if config.get("LETTA_PG_LIBDIR"):
        env["LD_LIBRARY_PATH"] = config["LETTA_PG_LIBDIR"]
    result = read([config["LETTA_PSQL"], *shlex.split(config["LETTA_PG_ARGS"]),
                   "-XAtw", "-v", "ON_ERROR_STOP=1", "-f", "-"], env=env, input=(sql + ";\n").encode())
    counts = tuple(map(int, result.strip().split(b"|")))
    if len(counts) != len(TABLES) or min(counts) < 0:
        raise ValueError("invalid counts")
    return counts


def attempts():
    raw = read(["/usr/sbin/nft", "-j", "list", "counter", "inet", "subcon_watch", "letta_syn"], stdin=subprocess.DEVNULL)
    for item in json.loads(raw)["nftables"]:
        if "counter" in item:
            count = item["counter"]["packets"]
            if type(count) is int and count >= 0:
                return count
    raise ValueError("counter unavailable")


def sample(config, directory, stopped):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / "activity.json"
    scope = hashlib.sha256(config.get("LETTA_AGENT_ID", "").encode()).hexdigest()
    with (directory / "activity.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = {}
        if path.exists():
            previous = json.loads(path.read_bytes())
            if (not isinstance(previous, dict)
                    or not isinstance(previous.get("scope"), str)
                    or not re.fullmatch("[a-f0-9]{64}", previous["scope"])
                    or not isinstance(previous.get("last"), dict)
                    or any(k not in (*TABLES, "syn") or type(v) is not int or v < 0
                           for k, v in previous["last"].items())
                    or len(set(previous["last"]).intersection(TABLES)) not in (0, len(TABLES))):
                raise ValueError("invalid activity baseline")
        last = previous.get("last", {})
        current = dict.fromkeys((*TABLES, "syn"))
        errors = (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError)
        if not stopped:
            try:
                current.update(zip(TABLES, query(config)))
            except errors:
                pass
        # Change agent scope only when a new SQL sample actually succeeded.
        if current["runs"] is None:
            scope = previous.get("scope", scope)
        elif previous.get("scope") != scope:
            last = {k: v for k, v in last.items() if k == "syn"}
        try:
            current["syn"] = attempts()
        except errors:
            pass
        observed = {k: v for k, v in current.items() if v is not None}
        delta = {k: v - last[k] for k, v in observed.items() if k in last}
        alerts = [k for k, v in delta.items() if v > 0]
        missing = [k for k in (("syn",) if stopped else current) if k not in observed]
        status = "quiet"
        if len(delta) < len(observed):
            status = "baseline"
        if missing:
            status = "unknown"
        if any(v < 0 for v in delta.values()):
            status = "reset"
        if alerts:
            status = "alert"
        report = dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(), scope=scope,
                      stopped=stopped, current=current, last={**last, **observed},
                      missing=missing, delta=delta, alerts=alerts, status=status)
        with tempfile.NamedTemporaryFile(dir=directory, delete=False, mode="w") as tmp:
            json.dump(report, tmp)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp.name, path)
        return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config")
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--stopped", action="store_true")
    args = parser.parse_args()
    try:
        config = {} if args.stopped or not args.config else load_config(args.config)
    except (OSError, ValueError):
        config = {}
    report = sample(config, args.directory, args.stopped)
    print(json.dumps(report), flush=True)
    return {"quiet": 0, "baseline": 0, "alert": 2}.get(report["status"], 3)


if __name__ == "__main__":
    raise SystemExit(main())
