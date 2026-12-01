# Changelog

## 0.1.0 (2026-12-01)

- `Client`: the partners feed (the caller keeps its ETag), events queued and sent in batches of 500 by one goroutine,
  retried with the same ids, a `Store` hook for batches the retries gave up on; `Player`, `Claim` (the welcome gift),
  `Import` (history).
