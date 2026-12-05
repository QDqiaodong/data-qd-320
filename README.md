# Bounded shadow comparison for HTTP reads

Mirror.get reads the primary on the caller path, returns its response and a future for the candidate comparison, and uses an independent bounded worker pool for the candidate GET. The future reports match, status difference, body difference, candidate I/O failure or skipped work. Candidate output never becomes the caller response. Only trusted idempotent HTTP GET endpoints should be supplied. The same path and query go to both endpoints with no caller headers. Each read has a 64 KiB body limit and a socket timeout. Mirror.close waits for accepted shadow tasks.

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
