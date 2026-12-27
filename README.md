# subcon-observatory

Read-only, sanitized observability for a [Subcon](https://github.com/kannch8765/claude-subconscious-wip) deployment.

Letta has been retired: nothing here collects from it any more. Its past telemetry rows and the trace archives stay readable (see Trace archive below).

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
| `opencode` | opencode gateway request-log CSVs downloaded from the console (read locally; there is no request-log API) | requests (timing, status/error code, tokens incl. cache read/write, cost) |

## Usage

```sh
cp config.example.env config.local.env   # fill in host and paths
uv sync
uv run pytest                              # secret-leak tests
uv run python -m observatory.export        # -> $SNAPSHOT_ROOT/<UTC timestamp>/<exporter>/*.csv
uv run python -m observatory.export --only store,backlog
uv run python -m observatory.export --only opencode    # after downloading request logs from the opencode console
```

### On the server: telemetry store + health

`observatory.collect` runs the same exporters locally on the server (no SSH), merges their sanitized CSVs into a SQLite
`telemetry.db`, recomputes a long-format `daily_rollup`, and writes `health.json` (ok / warn / alert per check) and
`digest.json`. It writes only `TELEMETRY_DIR`. Design and unit hardening: [docs/TELEMETRY-SLICE-1.md](docs/TELEMETRY-SLICE-1.md).

```
python3 -E -s -m observatory.collect --config <file> --plan                 # what it would do; writes nothing
python3 -E -s -m observatory.collect --config <file> --since 2026-08-01     # first run / backfill of the rollup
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

The Letta database is gone, so `--plan`, `--archive`, `--delete` and the nightly `observatory.trace_retention` have no
source any more; `--restore-day` still reads existing archives. For reference, `observatory.trace_archive --plan` checked, read-only, how much of `provider_traces` could move into a lossless,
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

### Store exporter

The store exporter requires a regular `memories.jsonl` ledger, including a valid
zero-byte ledger. A missing ledger fails that exporter and flags collection health.
Other exporters continue. Never create a ledger to bypass an unmounted store.

### Trace retention after Letta

With no Letta database, trace retention has nothing to run against. Once its timer is stopped, set
`TRACE_RETENTION_SUSPENDED=1` in the collector config so the health check stops waiting for its nightly run. Without
that flag, a leftover `trace_retention.json` makes the check warn after 48 hours. No `trace_retention.json` at all means
no retention check.
