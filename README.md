# subcon-observatory

Read-only, sanitized observability for a [Subcon](https://github.com/kannch8765/claude-subconscious-wip) / Letta deployment.

It answers ops questions like "are batches failing?", "how long do whispers take?", and "did that deploy help?" without ever reading memory or chat content.

## Safety rules

- **Read-only.** Exporters only read files on the server. Nothing is installed or written there: each exporter streams over `ssh host python3 -` and returns a tar stream.
- **Typed columns only.** Every exported column has a type (`hash`, `int`, `ts`, `enum`, `ident`, `len`, `shape`, `bool`). A value that doesn't fit its type becomes `<redacted>`, and redactions are counted in each `manifest.json`. Free text has no column type, so it can't leave the server.
- **Hashed ids.** Memory, session, batch and attempt ids are exported as 12-hex sha256 prefixes.
- **No data or deployment details in git.** Snapshots live outside the repo. Real hosts and paths go in `config.local.env` (gitignored).
- **Tested.** `tests/test_export.py` runs every exporter against a fake deployment full of secret text and fails if any of it reaches the snapshot.

## Exporters

| exporter | source | tables |
|---|---|---|
| `store` | relationship-memory JSONL store | memories, batches, outcomes, entity_outcomes, evidence, reinforcements, intents, intent_outcomes |
| `whispers` | whisper queue files | whispers (latency, size, delivery) |
| `backlog` | Claude-P session state + transcripts | backlog (cursor vs. transcript length per session) |
| `recall_log` | recall runtime logs | recall_events (whitelisted event templates) |
| `deploy` | Subcon git checkouts | heads, reflog (sha, time, action verb) |
| `letta` | Letta Postgres (read-only transactions) | steps (+ metrics), runs (+ metrics), messages (role, tool, sizes, ids-per-tool-return), blocks, block_history |
| `letta_traces` | Letta `provider_traces` (opt-in, can be GBs) | traces (usage, finish reason, message mix per LLM call), tool_calls (argument shapes + whitelisted enum options) |
| `opencode` | opencode gateway request-log CSVs downloaded from the console (read locally; there is no request-log API) | requests (timing, status/error code, tokens incl. cache read/write, cost; `conversation` joins to letta runs) |

## Usage

```sh
cp config.example.env config.local.env   # fill in host and paths
uv sync
uv run pytest                              # secret-leak tests
uv run python -m observatory.export        # -> $SNAPSHOT_ROOT/<UTC timestamp>/<exporter>/*.csv
uv run python -m observatory.export --only store,backlog
uv run python -m observatory.export --only letta_traces --since 2026-10-01   # bound the big one
uv run python -m observatory.export --only opencode    # after downloading request logs from the opencode console
```

### On the server: telemetry store + health

`observatory.collect` runs the same exporters locally on the server (no SSH), merges their sanitized CSVs into a SQLite
`telemetry.db`, recomputes a long-format `daily_rollup`, and writes `health.json` (ok / warn / alert per check) and
`digest.json`. It writes only `TELEMETRY_DIR`. Design and unit hardening: [docs/TELEMETRY-SLICE-1.md](docs/TELEMETRY-SLICE-1.md).

```
python3 -E -s -m observatory.collect --config <file> --plan                 # what it would do; writes nothing
python3 -E -s -m observatory.collect --config <file> --since 2026-08-01     # first run / backfill (incl. letta_traces)
python3 -E -s -m observatory.collect --config <file>                        # hourly, incremental
```

### Daily chart report

Once a day (first collect run at or after `CHARTS_AFTER_HOUR`, default 06:00 local) the collector writes
`TELEMETRY_DIR/charts/<yesterday>/report.html` (self-contained page: inline SVG, 30/90-day windows, healthcheck zones,
deploy markers, a table per chart) and `metrics.json` (the numbers behind it). `charts/latest` points at the newest day;
`CHARTS_KEEP_DAYS` (default 60) are kept. It reads only `daily_rollup` and deploy shas. A chart failure is logged in
`collect_runs` but never fails the run. To render from a copy of the database:

```
uv run python -m observatory.charts --db telemetry.db --out out/charts --day 2026-10-18
```

### Trace archive and retention

`observatory.trace_archive --plan` checks, read-only, how much of `provider_traces` could move into a lossless,
deduplicated archive (each distinct message stored once) and whether every old row rebuilds exactly. `--archive` writes
that archive to a root-only SQLite file, re-reads every row from disk and marks it verified only if it rebuilds the
Postgres row; `--restore-day` writes verified rows back out as CSV for psql. `--delete` removes old rows that are
verified in the archive and analysed by telemetry. `observatory.trace_retention` runs archive + delete nightly for the
day that left the 30-day window and ends with an age-encrypted snapshot of the archive for its off-site copy. See
[docs/TRACE-ARCHIVE.md](docs/TRACE-ARCHIVE.md) for the rules.

Each snapshot has a `snapshot.json` (row and redaction counts per table, plus the observatory commit) and one directory per exporter.

## Roadmap

- Weekly report delivery through the Subcon review bot
- Swap the SSH export for a dedicated telemetry store once it exists

### Detach the general collector

Set `COLLECT_LETTA=0` in the collector config to exclude both PostgreSQL exporters, including
backfills and explicit exports. Omission retains the legacy behavior. Check the read-only
`observatory.collect --config FILE --plan` output before switching. Existing SQLite history
and historical charts remain intact. Treat their Letta series as historical only.
health.json marks Letta unavailable and skips its step and block checks. Store, backlog,
whisper, deploy, recall log and configured offline CSV exports continue.

Retention is an independent database writer. The switch does not stop it or suppress its
age warning. Only after a verified final encrypted archive and an approved timer suspension
also set `TRACE_RETENTION_SUSPENDED=1`. Remove that flag before resuming retention. Restore
the previous collector settings only with a readable PG source. No schema migration.

The store exporter requires a regular `memories.jsonl` ledger, including a valid
zero-byte ledger. A missing ledger fails that exporter and flags collection health.
Other exporters continue. Never create a ledger to bypass an unmounted store.

Before exports, the collector annotates the currently published report when its
generation mode differs from the configured mode. This also runs before the daily
cutoff and on unsuccessful collections. The original day, timestamp and measurements
stay unchanged. A mode annotation is not evidence of a successful collection.
