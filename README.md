# Conditional HTTP configuration writes

Configuration editors use `GET /config/<key>` to read the bytes and current strong ETag. A `PUT` with `If-None-Match: *` creates a document, and a `PUT` with a single server-issued `If-Match` tag can replace it. A missing condition returns 428. A stale writer gets 412 and the current ETag if one exists. The condition check and update use one SQLite write transaction, so only one concurrent update can use a given tag.

Run the reference handler on a trusted loopback endpoint. It accepts fixed-length bodies up to 64 KiB and a restricted tag syntax for conditional writes. It supports GET and PUT with no deletion or multi-document commit. Tags are scoped to one document in one persistent database. Clients should reread the document before resolving a conflict.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demo uses synthetic configuration bytes and two synchronized HTTP clients.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
created=201 concurrent_put=200,412 final_etag="2" bytes=winning_edit
```
