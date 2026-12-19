# Temporary Letta activity watch

Independent of general collection and admin refresh. No Letta API request, listener probe,
provider trace, memory read or DB write. Run once per minute on the DB host via a separate
oneshot timer after approval. Use a private 0700 state directory and a trusted restricted
config with LETTA_AGENT_ID, LETTA_PSQL, LETTA_PG_ARGS and optional LETTA_PG_LIBDIR.
Use a SELECT-only role with a protected passfile. No credentials in command arguments.
Run in the host network namespace. Reading nft counters requires appropriate privileges.

    python3 -E -s -m observatory.activity --config FILE --directory /var/lib/subcon-activity

Separate prerequisite requiring owner approval, never installed by this program. Provision
a dedicated inet table subcon_watch, named counter letta_syn and output base chain
(type filter hook output priority -150, policy accept). Attach this count-only rule:

    tcp dport 8283 tcp flags & (syn | ack) == syn counter name letta_syn

Verify the rule is attached, persistent across reloads, and covers the consumers' namespace.
It counts outbound SYN packets including retries to any destination on that port, even with
no listener. No packet payloads or IPs. It cannot see existing connections or other namespaces.
Each sample reads the dedicated table via nft -j -n list table inet subcon_watch.
Require exactly one counter, one output base chain and one matching rule as above.
A detached rule, additional rule, unexpected selector or unsupported JSON representation
makes SYN observation unknown. Keep the last good baseline. Verify the actual host format
before relying on quiet samples. A snapshot cannot establish continuous attachment between
polls. Recheck after reloads and investigate coverage gaps separately.
Do not flush or replace the host ruleset.

The first sample establishes counts for one agent in one SQL statement and the host counter.
Compare them with independent preflight counts. Positive changes alert, decreases indicate
reset. Net counts cannot detect equal additions and removals between samples. Missing inputs
are null, with prior successful values retained. API downtime does not affect sampling.
An atomic 0600 activity.json holds the latest report. Keep stdout in the unit journal for
history. Route nonzero unit outcomes through the approved operations alert channel and watch
for a stale file (>3 minutes). Exit 2 means increased activity, 3 means missing source/reset.
Inspect missing and delta together even for exit 2. Investigate unexpected baseline events.
A corrupt state file fails the unit. Preserve it for inspection before rebaselining.

After the final SQL sample and approved PG stop use the same directory with --stopped
and no config. This only checks the SYN counter. Require continuing quiet samples through
the observation window. Roll back by removing --stopped once the DB is available and restoring
the config. After retirement disable the timer and retire only the dedicated counter/table
under separate approval. Preserve the journal and last report.
