# Bounded shadow comparison for HTTP reads

Mirror.get reads the primary on the caller path, returns its response and a future for the candidate comparison, and uses an independent bounded worker pool for the candidate GET. The future reports match, status difference, body difference, candidate I/O failure or skipped work. Candidate output never becomes the caller response. Only trusted idempotent HTTP GET endpoints should be supplied. The same path and query go to both endpoints with no caller headers. Each read has a 64 KiB body limit and a socket timeout. Mirror.close waits for accepted shadow tasks.

## Release mode

Constructing `Mirror(primary, None, slots=2, state_dir=directory)` (slots 2–32) enables release mode for a single instance owning `directory` (an exclusive lock rejects a second instance). The first open starts from `primary`; reopening restores the committed primary, any staged candidate and all settled evidence from the atomic state file.

- `stage(revision, endpoint, paths)` registers a candidate. `revision` is a strictly increasing positive 63-bit integer and `paths` holds 1–16 distinct absolute request paths (each up to 1024 characters, including the query string). Invalid arguments raise `ValueError` and leave the prior state untouched. The registration is durable and takes effect immediately, while in-flight shadows keep their snapshotted endpoint.
- `get` selects the primary and candidate up front, returns the primary reply and a shadow future without waiting, and never routes a user request to the candidate. With no candidate the future is `skipped: no candidate`. For a registered path one conclusion per round is retained, comparing status code and full response bytes; the first difference permanently fails that path for the round. Capacity skips, read failures and revoked shadows are never evidence.
- `promote(revision)` is synchronous and serializes overlapping callers with `busy`. It returns `mismatch` when the round already differs, otherwise fills missing registered paths with primary and candidate GETs (`incomplete` on read failure), re-checking the current round before every write and at commit so a replaced candidate yields `stale`. With matching evidence for every path it durably commits the candidate as primary and removes the candidate (`promoted`); a persistence failure returns `incomplete` and parks the instance until a new round is staged. User requests already in flight keep the primary they selected.
- Candidate HTTP connections used by ordinary shadows, old rounds and promotion checks share one bounded pool capped at `slots`. When no check runs, at least one ordinary shadow slot stays available. A promotion may revoke an in-flight shadow (`skipped: preempted`) only when it needs the slot; ordinary capacity saturation otherwise reports `skipped: capacity`.
- A process killed during a promotion reopens serving the committed primary; completed evidence is already on disk and only unfinished paths need re-checking.

## Run locally

Python 3.9+ and the standard library. The demo uses two loopback servers and controls candidate progress with a synchronization event.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
served=primary candidate=body_differs saturated_shadow=skipped
```
