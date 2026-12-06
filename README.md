# Bounded shadow comparison for HTTP reads

Mirror.get reads the primary on the caller path, returns its response and a future for the candidate comparison, and uses an independent bounded worker pool for the candidate GET. The future reports match, status difference, body difference, candidate I/O failure or skipped work. Candidate output never becomes the caller response. Only trusted idempotent HTTP GET endpoints should be supplied. The same path and query go to both endpoints with no caller headers. Each read has a 64 KiB body limit and a socket timeout. Mirror.close waits for accepted shadow tasks.

## Release mode

Constructing `Mirror(primary, None, slots=2, state_dir=directory)` (slots 2–32) enables release mode for a single instance owning `directory` (an exclusive lock rejects a second instance). The first open starts from `primary`; reopening restores the committed primary, any staged candidate and all settled evidence from the atomic state file.

- `stage(revision, endpoint, paths)` registers a candidate. `revision` is a strictly increasing positive 63-bit integer and `paths` holds 1–16 distinct absolute request paths (each up to 1024 characters, including the query string). Invalid arguments raise `ValueError` and leave the prior state untouched. The registration is durable and takes effect immediately, while in-flight shadows keep their snapshotted endpoint.
- `get` selects the primary and candidate up front, returns the primary reply and a shadow future without waiting, and never routes a user request to the candidate. With no candidate the future is `skipped: no candidate`. For a registered path one conclusion per round is retained, comparing status code and full response bytes; the first difference permanently fails that path for the round. Capacity skips, read failures and revoked shadows are never evidence.
- `promote(revision)` is synchronous and serializes overlapping callers with `busy`. It returns `mismatch` when the round already differs, otherwise fills missing registered paths with primary and candidate GETs (`incomplete` on read failure), re-checking the current round before every write and at commit so a replaced candidate yields `stale`. With matching evidence for every path it durably commits the candidate as primary and removes the candidate (`promoted`); a persistence failure returns `incomplete` and parks the instance until a new round is staged. User requests already in flight keep the primary they selected.
- Candidate HTTP connections used by ordinary shadows, old rounds and promotion checks share one bounded pool capped at `slots`. When no check runs, at least one ordinary shadow slot stays available. A promotion may revoke an in-flight shadow (`skipped: preempted`) only when it needs the slot; ordinary capacity saturation otherwise reports `skipped: capacity`.
- A process killed during a promotion reopens serving the committed primary; completed evidence is already on disk and only unfinished paths need re-checking.

## Large artifact delivery

Configure three trusted read-only replicas with `artifact_replicas=(r1, r2, r3)`; each is an `(host, port)` tuple, all three must be distinct and must not equal the primary or the release candidate. Invalid configuration (wrong count, bad endpoints, duplicate or overlapping addresses) raises `ValueError`, as does calling `get_artifact` when replicas were not configured.

- `get_artifact(path, target, *, sha256)` validates the request path and the 64-character lowercase hexadecimal SHA-256 digest from the deployment manifest and immediately returns a standard `concurrent.futures.Future`. Each source issues at most one GET with no `Range` header and no second read, using the same socket timeout as the rest of the client.
- A call is bound to the approved primary revision and the full request path including the query string. Calls sharing revision and path join one source-reading round; each caller keeps its own digest, target and cancellation, and callers in the same round use distinct target files. After a successful `promote`, new calls open reads from the new primary even when both approvals used the same address.
- A complete, compliant primary response (HTTP 200 with an explicit `Content-Length`, body at most 8 MiB, fully read) is selected directly. Replica fallback happens only when the primary transport is interrupted, times out, returns an incomplete body, an invalid or oversized length, or an HTTP 5xx; any other primary HTTP status settles the calls with `http error` and never contacts a replica.
- When fallback runs, all three replicas issue their single GET at once; one slow replica never delays the others. Only complete, compliant responses vote, and two replicas whose length and SHA-256 match deliver that body as soon as both finish — the third may still be blocked. If two matching votes cannot form, the round settles with `unavailable` and releases the remaining reads.
- After a body is selected, each call independently verifies its own digest: a mismatch settles with `digest mismatch` without touching the target. A verified body is written to a temporary file and atomically replaces the target, settling with `delivered`; a local write or replacement failure returns `write failed` and keeps the original target. `Future.cancel()` works only while a call is still awaiting the source, preserves the target, and never undoes reads other calls rely on; once a round has no waiters left its in-flight reads stop and source spools are cleaned.
- Source body bytes held in process memory (including blocks awaiting a write) never exceed 256 KiB per round, and the combined logical length of source spool files never exceeds 16 MiB, measured as simultaneous occupancy. Kernel socket buffers and the temporary target files used for the verified atomic replacement do not count against the source budgets. `artifact_peaks()` returns the instance's lifetime `(source body memory peak, source spool peak)` in bytes. `close()` waits for accepted work to finish and reclaims the instance's resources.

## Atomic deployment store

`DeploymentStore(root, max_bytes)` is a local, content-addressed directory that publishes a whole manifest as one generation, so a deployer replacing artifacts one by one can never leave a running process reading half old and half new configuration. The deployer and any number of runner processes may open the same `root` from different processes; every opener must pass the same positive integer `max_bytes` (it is recorded in `store.json` and a mismatch raises `ValueError`).

- `store.install(mirror, manifest)` is synchronous. `manifest` is a list of 1–8 distinct `(name, path, size, sha256)` tuples. Names are at most 64 ASCII letters/digits/`.`/`-`/`_`, start with a letter or digit; `size` is an exact length from 1 byte to 8 MiB; `path` and the lowercase hex `sha256` use the same validators as `Mirror.get_artifact`; one digest must always declare one length. Invalid arguments raise `ValueError`.
- Only one install runs at a time across processes (an `flock` on `install.lock`); an overlapping install returns `busy`.
- Every artifact that is not reused is bound, once at install start, to the Mirror's currently approved primary endpoint and `primary_revision`. It is fetched in manifest order, one artifact at a time, through the unchanged `get_artifact` source selection (primary first, three-replica quorum fallback), single-GET and digest rules. A concurrent `promote` may commit a new primary/revision without changing that binding.
- A verified body already present in the content store with the same digest **and** length is reused without a request, even when the manifest changes its name or request path.
- Only after every length and digest checks out does the generation become current (atomic `current.json` pointer switch); the return is `installed`. Source/read errors and digest failures propagate the artifact result string (`digest mismatch`, `http error`, `unavailable`, …); a delivered length differing from `size` returns `size mismatch`; a local write failure returns `write failed`. Any failure, or the installing process being killed mid-download, leaves the published generation untouched.
- `with store.open_view() as view:` returns the complete generation published at call time; before the first publish it raises `FileNotFoundError`. `view.read(name)` returns that generation's body `bytes` and raises `KeyError` for an unknown name. A view snapshots its name mapping and keeps private hard links to its bodies plus a locked `views/<id>/marker.json` pin: installs can publish new generations while the view stays open, and the view keeps reading its selected generation even after later publishes or the installing process exits, until `view.close()` or the holder process exits.
- `store.payload_bytes()` is the current logical payload occupancy: the current generation, generations pinned by live views (including bodies no current manifest name maps to) and install staging, with each shared body counted once (inode deduplication across content blobs, view links and staging). Metadata, the Mirror's own source spools and bytes returned to callers are excluded. Before fetching, an install reaps markers whose flock was released by a dead process, removes crashed staging and deletes unreferenced blobs; if the retained current generation and live views plus all missing bodies would exceed `max_bytes`, it returns `no space` without issuing any source request. After a view-holding process is killed, the next install reclaims its pins and can fit the replacement within the same budget.
- The legacy `Mirror.get`, `get_artifact`, `stage` and `promote` APIs remain usable independently of `DeploymentStore`.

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
