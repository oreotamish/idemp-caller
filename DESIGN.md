# Design

Single-node in-memory idempotency middleware, Go stdlib only. Basically translated the coalesce-in-flight-map pattern I already use in NestJS (`Map<string, Promise>`) into Go, just using channels instead of promises since that's how Go does it.

## 1. Retry while first one still running

**Chosen:** Block it. Store a channel per key; retry waits on it till original closes it, then gets the same response. Same idea as my `coalesce()` at work, just promise → channel.

**Rejected:** Just return 409 straight away. Easier, but caller still doesn't know if it worked — defeats the point of retrying at all.

## 2. Same key, different body

**Chosen:** Hash method + path + body, save with the key, compare every time. Mismatch = 422, don't even run it.

**Rejected:** Just let it run as a new request. Bad — could serve wrong cached response to wrong request. Real bug, not just messy.

## 3. Which failures get cached

**Chosen:** Only cache if it actually finished OK (status < 500). 5xx not cached; free the key so next retry actually tries again.

**Rejected:** Cache failures too. Bad because then one DB hiccup gets stuck as the answer forever for that key — retries can't fix it.

## 4. Memory bound

**Chosen:** TTL per key. Cleaned up two ways — lazy (check expiry when key looked up again) and a background sweep every `ttl/2` for keys nobody ever checks again.

**Rejected:** LRU with fixed size. Doesn't fit here — people retry within minutes then never touch the key again. TTL matches that better than recency-based eviction.

## 5. No key sent

**Chosen:** Just pass through — no dedup, no cache. Idempotency is opt-in, not forced.

**Rejected:** Force the header always. That's an API policy call, not something the middleware should decide for you.

## Concurrency note

Entry fields are only written once by whoever claimed the key, then I close the channel. Closing a channel happens-before the receive sees it (Go memory model), so waiters can read the entry fields with no extra lock needed — just the map itself needs the mutex briefly.

## If this had to go multi-node

Map becomes Redis/Dynamo with atomic claim (`SETNX` style). Can't block on a local channel across processes, so you'd poll or use pub/sub, or switch to 202 + poll endpoint. TTL becomes native Redis `EX` instead of my sweep.
