# Run the Data Collector

The [collection scope](COLLECTION_SCOPE.md) records a [shared minute grid](#shared-minute-grid) and three [continuous event streams](#continuous-event-streams).

## Shared minute grid

Use a fresh data root dedicated to minute capture. A bounded run counts scheduled
slots, including explicit gaps. Omit `--minutes` to keep the grid running.

```sh
.venv/bin/python -m data_collector minute-capture --data-root data/minute-grid --minutes 1
.venv/bin/python -m data_collector minute-read --data-root data/minute-grid --slot 2026-11-08T07:21:00Z
```

For readback, use the UTC minute of your run. The grid dispatches the profile at
:00 UTC, with the REST transport pacing individual sends. The first run starts
at the next boundary. A wakeup one second or more after a boundary records a
gap. On restart the same root resumes its grid and indexes any elapsed slots
without reissuing old requests. `--request-window` sets the request deadline in
seconds after the boundary and defaults to 20.

Each slot has one `index.jsonl` line under `minutes/YYYY/MM/DD/HHMM/`. The
index lists the expected requests and distinguishes `ok`, `error`, `timeout`
and `missed`. In version 2 of the index, a slot without a native REST body or
ticker body is a gap even when requests were attempted. The index still lists
those request outcomes and identifies unavailable Bybit depth selections.
Readers preserve version 1 indexes as recorded.
Readback verifies the index against the response archive, which retains raw
bytes and local send and receive times. Deribit `usOut` is stored as
`venue_server_epoch_us` and Bybit `time` as `venue_server_epoch_ms` when
available. Binance depth `E` and open-interest `time` are stored as
`venue_event_epoch_ms` when available. Native market timestamps remain in the
raw body.

The profile uses `public/get_index_price` for the live BTC and ETH DVOL indexes,
`btcdvol_usdc` and `ethdvol_usdc`.

The CLI enables the Deribit `ticker.<name>.agg2` sampler by default. Add
`--rest-only` to run just the REST profile. At each cutoff, `minute-read`
returns the last ticker per BTC/ETH inverse option or dated future in
`deribit_tickers`. Each entry contains its native frame, venue and local
receipt timestamps, and connection ID. The snapshot also carries the current
connection and each instrument's subscription ACK time when available.
A frame from an earlier connection or one received before its ACK is
`stale`. An instrument without a frame is `missing`.

Discovery runs at startup and once per captured minute. The snapshot names
the most recent valid metadata version and reports the last discovery
outcome. Changed replies are kept as native response envelopes under
`deribit-metadata/`. Failed discovery attempts retain their native bytes and
available timestamps under `deribit-metadata-failures/`. Use
`read_deribit_metadata_failures(root, slot)` in `data_collector.minute_tickers`
to read them by UTC Unix slot. The sampler reconciles new listings on the current
connection and retires listings at their native expiry, including options
expiring at 08:00 UTC. `minute-read` returns retirement requests and native outcomes in `deribit_retirements` for the minute in which the requests began.

The Bybit profile requests BTC and ETH option ticker lists, BTCUSDT and ETHUSDT
perp tickers, and option depth at 25 levels. Use `--deribit-only` to skip
Bybit and Binance. Depth defaults to 50 options per base from the two nearest active
expiries. Adjust the defaults with `--bybit-depth-btc`,
`--bybit-depth-eth` and `--bybit-expiries`.

The first successful selection in each UTC hour uses the median available
option ticker index for that base. It ranks strikes by distance to that index
and breaks ties by expiry then symbol. When a selection is due, its ticker and
metadata must arrive before depth requests can start. The minute index lists
the selected symbols for each base with a selection. The hourly evidence under
`bybit/selection/` records the index, expiries, selected symbols, and source
checksums.

Hourly reference checks preserve changed option and hedge-perp instruments
and risk tiers under `bybit/reference/`. Failed checks keep their outcomes and
available native bytes in `bybit/reference-failures/`. The first successful daily settlement
read at or after 08:02 UTC keeps each BTC and ETH USDT and USDC reply as returned.
`read_bybit_selection(root, slot, base)` and
`read_bybit_reference(root, name, slot)` in `data_collector.minute_bybit`
read the stored evidence by UTC Unix slot. Pass `failed=True` to read a failed
reference check.

Binance requests USDⓈ-M depth at 20 levels and current open interest for each
configured symbol. The packaged [ranked universe](../../data_collector/binance-top-100.json)
preserves the build-time top 100 USDT perpetuals, ranking rule, retrieval time,
and source checksums. Use `--binance-symbols BTCUSDT,ETHUSDT` to override the
list or `--no-binance` to skip the profile.

The guard defaults to an IP limit of 2,400 weight per minute and reserves 300
for the trading bot. At each boundary it sends one weight-1 open-interest
probe. Further admissions use the highest observed `x-mbx-used-weight-1m`
value and reserve weight for requests still in flight or without a confirmed
header. A missing probe header blocks the rest of that minute. The index lists
guard skips as `missed` and records their reasons under `binance_weight`.
Use `--binance-ip-limit`, `--binance-bot-reserve`, and `--binance-rate` to
configure the budget and request pace.

Hourly `exchangeInfo` checks share the same weight guard. Changed native
responses and failed checks are stored under `binance/reference/` and
`binance/reference-failures/`. Use
`read_binance_reference(root, slot, failed=False)` in
`data_collector.minute_binance` to read them by UTC Unix slot.

### Daily archive and retention

Install the `zstd` command on the capture host. Each committed minute is
appended and synced to `hourly/YYYY-MM-DD/HH.jsonl` before the grid advances.
The collector seals closed UTC days in the background when the grid moves to
the next date. If a bounded run ends on the last slot of a day, use
`minute-seal` to seal it explicitly. The seal is one
`daily/YYYY-MM-DD.jsonl.zst` file and a manifest with the compressed and decoded
SHA-256 checksums, minute range and counts, and hourly checksums.
The seal includes Deribit retirement outcomes and failed discovery replies that
arrive after the last journal append. Their checksum is recorded separately so
the original hourly journals can still be verified byte for byte.
When recovering an archive published by an older sealer that stopped before
writing its manifest, the manifest carries those references with their checksum.

```sh
.venv/bin/python -m data_collector minute-seal --data-root data/minute-grid --day 2026-11-08
.venv/bin/python -m data_collector minute-verify-day --data-root data/minute-grid --day 2026-11-08
```

Sealing keeps the hourly journals and per-minute WAL. To prune, stop the
writer and run `minute-prune` for a sealed day. Pruning verifies the full
compressed and decoded archive and checks the local minute files, journals and
WAL against it before removing those redundant copies. `minute-read` can read
minutes, Bybit selections and Deribit retirements from the verified seal and
manifest in a fresh root. The prior two completed UTC days
require a matching offsite checksum before pruning. Older sealed days are
eligible after local verification. Reference revisions remain available
through their dedicated readers.

```sh
.venv/bin/python -m data_collector minute-confirm-offsite --data-root data/minute-grid --day 2026-11-08 --sha256 "$OFFSITE_ARCHIVE_SHA256"
.venv/bin/python -m data_collector minute-prune --data-root data/minute-grid --day 2026-11-08
```

Copy both the zstd file and its manifest to the offsite destination. Supply the
SHA-256 calculated from the copied zstd file. The confirmation records that
digest against the local manifest.
The pilot provides the verification and retention commands. An operator
provides the offsite copy and its digest.

## Continuous event streams

Two shipped configs record the event streams. Each runs as its own collector
process with its own data root.

| Config | Route | Topics | Default data root |
|---|---|---|---|
| `config/binance-events.toml` | `/market/stream` | `!forceOrder@arr` | `data/events/binance` |
| `config/bybit-events.toml` | `/v5/public/linear` and `/v5/public/option` | `allLiquidation.<symbol>`, `publicTrade.BTC` and `publicTrade.ETH` | `data/events/bybit` |

### Requirements

Use Python 3.12 and the pinned requirements on Linux with a configured local
chrony daemon and `chronyc` on PATH. The command only reads chrony; it does not
install software or change the system clock. Allow about a minute for measured
clock alignment. `config-check` and `verify-run` also work on macOS.
Keep at least 5 GiB and 10% free disk space. No API key is required.

### Capture

Copy a shipped config and set a fresh writable Linux `data_root`. Relative paths
resolve against the configuration file. In Lima use its Python 3.12 venv and a
data root inside the VM; the macOS repository mount and `.venv` are not writable
Linux runtime roots. The command rejects an environment mismatch, an unbound
nonempty directory and a second owner of the same root.

```sh
.venv/bin/python -m data_collector config-check --config my-events.toml
.venv/bin/python -m data_collector capture --config my-events.toml
.venv/bin/python -m data_collector verify-run RUN_ROOT
```

Both commands that read a config accept only `event_streams = true`. The
duration starts after every route acknowledges its subscriptions. Zero
`duration_seconds`, `max_frames` and `max_bytes` mean unbounded. Ctrl-C stops
ingress, drains admitted writes and prints the archive root.

All native Binance liquidation rows stay in the raw archive, including rows
outside the minute-grid symbols and any COIN-M rows from the shared stream. The
native `st` and `ps` fields are retained. Binance sends at most one liquidation
per symbol per second. Set `bybit_liquidation_symbols` to the native linear
symbols of the hedge perps. The default is `BTCUSDT` and `ETHUSDT`. The shipped
Bybit config uses `stream.bytick.com`, Bybit's alternative public host; without
`bybit_ws_host` the collector connects to `stream.bybit.com`.

Each run records subscription requests, ACKs, exact inbound messages and
transport gaps. Receive bursts are bounded by 512 frames, 1 MiB of native bytes
plus at most one message, or 50 ms. Raw segments target a configurable 8 MiB
(`raw_segment_bytes`). Connection loss opens a recorded gap, and the route
reconnects with 1/2/4…60-second backoff and jitter and repeats its subscription.
The event streams make no REST requests, so no backfill repairs a gap.

A rejected subscription or a writer failure stops the run and keeps its durable
raw prefix; inspect the error before using the data. Each command starts a new
capture identity, so separate runs do not claim uninterrupted coverage. A writer
session allows 10,000 segments, about 7 days at one a minute, and a run 128
connections; reaching either stops the run with its evidence kept.

### Read back

Keep the entire printed root, including its source and config bundles, WAL and
immutable segments. `verify-run` rereads the native bodies, checks source and
config hashes and receipt ordering, checks the stored plan and ACKs against the
raw archive, and reports the observed push topics in `topics_seen`. A quiet topic
can be subscribed successfully without appearing in that list. A failed prefix
may pass integrity verification while reporting
`feed_plan_initialization_verified` as false; that does not pass capture acceptance.

`verify-run` also reads runs of the Binance top-20 profile
(`dc.binance-selected/1`), which is no longer captured. It refuses every other
run kind with a message naming the tag `pre-cleanup-2026-11`; verify those from
a checkout of that tag.

### Recover a killed run

A run ended by SIGKILL, lack of memory or power loss has no `result.json`, so
`verify-run` cannot read it. Its synced records are safe in the write-ahead log
under `wal/`. Keep the whole run directory and seal those records into its
archive:

```sh
.venv/bin/python - RUN_ROOT <<'PY'
import sys
from pathlib import Path
from data_collector.writer import recover_session

run = Path(sys.argv[1])
for session in (run / "wal").iterdir():
    print(*recover_session(session, run / "archive"), sep="\n")
PY
```

It prints the segment directories; `iter_segment_records` in
`data_collector.segments` reads each one. Repeating the command is safe.
`verify-run` still cannot read the run afterwards, and no command does this
recovery yet. A new `capture` starts a separate run.

### Export for other repositories

`python -m data_collector verify-run RUN_ROOT --export FILE` is the interface
other repositories use to read an event capture. It verifies the run as above
and writes the raw envelopes losslessly as JSONL to `FILE`, which must not
already exist. It prints the result JSON on stdout, which includes
`archive_verified`, and exits nonzero when verification fails.
trading-bot's `bot.convert` calls it for Deribit option-book captures, which need
a checkout of the tag `pre-cleanup-2026-11`. The minute grid will need its own
reader, which trading-bot builds.

Observed acceptance runs and their evidence locations are recorded in
[PLANS.md](../../PLANS.md).
