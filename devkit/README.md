# devkit

Development tools. Nothing in `src/dispatcher/` imports this folder.

## Fake provider

```
python -m devkit.fake_provider [--host 127.0.0.1] [--port 8080]      # PORT and HOST also work
```

In-memory, resets on restart. Endpoints: `POST /send`, `GET /sent?since=`, `GET /stats`, and
devkit-only `GET /__sends`, `POST /__reset` (clears state and restores the start settings) and
`POST /__config` (changes settings at runtime, reseeds the fault sequence; used by the contract
tests to force a fault). `/__config` accepts the `Settings` fields in `fake_provider/server.py`
(`rate_429`, `rate_500`, `rate_hang`, `rate_drop`, `seed`, `retry_after_min_s`, `retry_after_max_s`,
`hang_s`, `page_size`, `faults_on_sent`, `faults`); the four rates must add up to at most 1.

Environment variables (defaults): `FAULTS` (`on`; `off` disables everything), `FAULT_SEED` (0),
`FAULT_RATE_429` (0.10), `FAULT_RATE_500` (0.10), `FAULT_RATE_HANG` (0.03), `FAULT_RATE_DROP`
(0.03), `FAULTS_ON_SENT` (`true`), `RETRY_AFTER_MIN_S` (1), `RETRY_AFTER_MAX_S` (2), `HANG_S` (60),
`PAGE_SIZE` (50).

Choices the brief leaves open: a request inside an open window gets `429` with the remaining
`Retry-After` and still consumes its random draw; the request that opens a window is not counted
as inside it; with `FAULTS_ON_SENT=false`, `/sent` requests are counted in `total_requests` but are
never faulted and never counted inside a window; an invalid `/send` body gets `400` without a fault
draw.

## Local verify

```
python -m devkit.verify_local --seed-file seed/actions.json --provider $PROVIDER_URL
```

Prints a summary and the three warnings of requirements.md section 4. Exit 0 = no warnings,
1 = warnings, 2 = could not run. It reads `/stats` first and `/sent` after (retrying through
injected faults), so its own requests never appear in the statistics it reports.

## Contract suite

`make test-contract` runs `tests/contract/` against `PROVIDER_URL`. If nothing listens there and
the URL is local, the suite starts the fake itself. Tests that need a forced fault skip when the
provider has no `/__config`.

## Hand-run fault demonstration

Fake started with all rates 0 and `HANG_S=3`; each fault forced in turn through `/__config`;
every `curl` has `-m 1`:

```
--- 429 with Retry-After
Retry-After: 1.00  curl_exit=0 http=429
--- 500
curl_exit=0 http=500
--- hang (curl gives up after 1 s: exit 28 = timeout)
curl_exit=28 http=000
--- drop (curl exit 52 = empty reply)
curl_exit=52 http=000
--- faults off; /sent shows the hang and the drop were recorded, the 429 and 500 were not
['ahang', 'adrop', 'aok']
```
