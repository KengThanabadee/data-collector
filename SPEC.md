# Data Collector: specification

Data Collector (DC) records public crypto market data that cannot be downloaded later. This document says what the two live paths write and what you can rely on. The words *minute slot*, *gap* and *event stream* are defined in the [glossary](GLOSSARY.md).

| Question | Document |
|---|---|
| What is recorded, and why? | [Collection scope](docs/COLLECTION_SCOPE.md) |
| Where does each feed come from, and what was left out? | [Feeds](docs/FEEDS.md) |
| How do I run it and read the data back? | [Running](docs/RUNNING.md) |
| What must pass before it runs unattended? | [Acceptance](docs/ACCEPTANCE.md) |
| What has been observed so far? | [Plans](PLANS.md) |
| Why a minute grid and not full order books? | [ADR 0001](docs/adr/0001-minute-grid-instead-of-continuous-books.md) |

## 1. Rules for all data

- **Keep the venue's exact bytes.** Each reply or message is stored as it arrived, next to its receive time. Prices keep the venue's own digits.
- **Save first, then count.** Data counts as recorded only after the operating system confirms that it is on the disk (`fsync`).
- **Write every gap down.** A missed minute or a lost connection is recorded with its reason. It is never filled in later, not even when the venue offers the data. A program that is killed cannot write its own end; [Gaps](#gaps) says how to read that.
- **Never change a finished file.** Files are published once, with checksums. A second write with different bytes is an error.
- **Never invent a quote.** A missing quote stays missing. A mark price or a last trade does not replace it.
- **Keep secrets out.** Every feed is public. No key or token is needed or stored.

## 2. Minute grid

`minute-capture` works through the UTC minutes one after another. Each minute is one slot, and every slot gets an index, also when nothing was recorded.

### One slot

1. At :00 the grid stores the last Deribit ticker of every BTC and ETH inverse option and dated future. A WebSocket connection keeps these up to date between the minutes.
2. It sends about 315 requests to the three venues. Each request is tried once. The deadline is 20 seconds after :00.
3. It writes the slot's files and then adds them to the journal of that hour. Only then does it move on to the next slot.

A slot that starts 1 second or more late is a gap with reason `missed_boundary`. After a restart, every minute that passed in the meantime becomes such a gap. A slot that was cut off by a crash keeps what was saved. Its `manifest.json` has the status `interrupted`, and its index shows the lost requests as `missed` or `error`. If nothing was saved, it is a gap with reason `interrupted`.

### The index

`index.jsonl` holds one line with every request the slot should have made and its outcome:

| Outcome | Meaning |
|---|---|
| `ok` | a complete and valid reply |
| `error` | a reply that is not usable, or a failed connection |
| `timeout` | no complete reply in time |
| `missed` | the request was never sent |

`gap` is true when the slot holds no reply body and no ticker. `gap_reason` says why. The index also lists the Bybit options chosen for order books, coins for which no choice was possible, the Binance symbols, and the Binance request budget used. Version 2 of the index is written today. Version 1 is still read.

### Deribit tickers

Every instrument in the sampler has a status:

| Status | Meaning |
|---|---|
| `ok` | the last ticker came over the current connection, after its subscription was confirmed |
| `stale` | the last ticker came from an earlier connection or before the confirmation |
| `missing` | no ticker yet since the grid started or the instrument was listed |

The instrument list is read at the start and then every minute. New listings are subscribed on the open connection. Expired ones are unsubscribed at their own expiry time, and both the request and the answer are stored. A new version of the list is stored only when it changes.

### Bybit options with order books

The first good reply in each UTC hour fixes the choice for that hour. For each coin, the grid takes the two nearest expiries and picks the 50 options with strikes nearest to the index price. The choice is stored with the index price and checksums of its sources.

Bybit instruments and risk limits are checked every hour and stored when they change. Option settlement prices are read once a day, from 08:02 UTC, for USDT and USDC options.

### Binance request budget

Binance counts requests per IP address, and the trading bot will share that address. The grid sends one small request first, reads the used budget from the reply (`x-mbx-used-weight-1m`), and stops at 2,400 minus the 300 kept for the bot. If that first reply does not show the budget, the rest of the minute's Binance requests are held back. A request held back for this reason is `missed`, with its reason in `binance_weight`. The instrument list is checked every hour and stored when it changes.

### Files

```text
<data root>/
  minute-grid.json          next slot to record
  minutes/YYYY/MM/DD/HHMM/  one slot: index, request context, replies, manifest, Deribit tickers
  work/                     log of each slot while it is being recorded
  hourly/YYYY-MM-DD/HH.jsonl  journal: all files of each finished slot
  daily/YYYY-MM-DD.jsonl.zst  the sealed day, with .manifest.json and .offsite.json beside it
  deribit-metadata/  deribit-metadata-failures/  deribit-retirements/
  bybit/  binance/          hourly choices, instrument lists, risk limits, settlement
  state/                    lock file and rate-limit pauses
```

### Sealing and deleting

A day can be sealed once the grid has passed its last minute. The seal holds the 24 hourly journals and any Deribit list failure or unsubscription that arrived late. The new file is read back and compared before its manifest is written.

`minute-prune` deletes minute files, work logs and hourly journals of a sealed day. It first compares each of them with the sealed file. For today and the two days before it, it also needs the checksum of an offsite copy. Instrument lists, choices and settlement files are never deleted.

One process owns a data root. Recording, sealing, confirming a copy and deleting all take the same lock, so the last three need the recorder stopped.

## 3. Event streams

`capture` records the feeds of one config. Each start makes a new folder, `runs/<id>/`. A run is never resumed.

### From message to file

1. Each connection gets a new ID, and its records are numbered from 0.
2. Up to 512 messages, 1 MiB or 50 ms of traffic are taken together and written to the write-ahead log with one `fsync`. A write-ahead log is a file that only grows, so a crash can damage nothing but its end.
3. After 60 seconds or 8 MiB (`raw_segment_bytes`) the log is packed into a compressed segment. The segment's manifest is written last, so a segment without a manifest is unfinished.

A record (`dc.raw/2`) holds the message bytes, receive time, connection, number, clock state, and checksums of the config and the collector's source code.

### Gaps

A connection starts and ends with a `gap_start` record. `gap_end` follows once the venue has confirmed the subscription, so the feed counts as live only between `gap_end` and the next `gap_start`. After a lost connection, the collector waits 1, 2, 4 and at most 60 seconds, connects again and subscribes again. Bybit connections send a ping every 20 seconds and reconnect after 30 seconds of silence. Binance connections are kept alive by WebSocket pings.

**A run that was killed has no closing `gap_start`**, and neither has a run whose log could no longer be written. Its coverage ends at its last record. No record describes the time between two runs either: that gap lasts until `gap_end` of the next run.

A quiet feed is normal: liquidations can be absent for minutes. The confirmation shows that the subscription was accepted. It does not show that data will arrive.

### Clock

The collector reads chrony every 30 seconds and stores the answer. The clock is *aligned* after two good readings at least 60 seconds apart with an error of at most 100 ms. A run starts only when the clock is aligned. If alignment is lost later, for example after a clock jump, recording goes on and the records carry that clock state. Receive times are never corrected.

### When a run stops

A run stops by itself after 10,000 segments, which is about 7 days, or after 127 connection attempts. It also stops at a limit in its config, when the disk is nearly full, and after faults that would make the data doubtful. [Running](docs/RUNNING.md#how-a-run-ends) lists these cases. `verify-run` reads the run after each of them.

If the main log cannot be written, the reason goes to a second log, `emergency.wal`. On a disk that is completely full, that can fail too.

### Files

```text
<data root>/
  dc-root.json  owner.lock
  runs/<id>/
    config.json  source/      the exact settings and collector code of this run
    ready.json                written when every connection is confirmed
    result.json               written at the end; missing after a kill
    wal/  emergency.wal       write-ahead logs
    archive/v2/<venue>/production/<date>/<session>/segments/   finished segments
```

`pending-universe.json` and `budget.json` hold bookkeeping that the format requires.

### Verification

`verify-run` reads a run again from its files and finds out how it ended: cleanly, failed, killed or still recording. It checks the checksums of the segments, the settings, the collector's code and the log that is in no segment yet, the numbering of the records, the subscriptions against the config, and the counts in `result.json`.

- **The data comes from the disk.** Each finished segment has an entry in `wal/<session>/committed/`. `result.json` is only compared with these entries, because a failed run can list fewer segments and count fewer messages than it saved. Such a difference is reported. More messages in `result.json` than on the disk is damage.
- **Records that are only in the log become a segment first.** The recorder locks the log of its run for as long as it records. The reader writes only after it got this lock itself, so it never writes into a run that is still recording.
- **Damage is an error that names the file.** The answer is never shorter instead. A kill can only leave the first part of one record at the very end of the log. A power cut can leave zeros there, which hold no record. The reader keeps these bytes as a `.tail-` file and reports them. Anything else in the log that does not match its checksum is damage, and the log is then left as it is.

## 4. Stable formats

Old data must stay readable, so these stay as they are. `tests/test_golden.py` compares new output with archives written before the cleanup of December 2026.

- The schema names inside the files, such as `dc.config/2`, `dc.raw/2` and `dc.event-streams/1`, and the folder name `archive/v2`. The number is the version of a file format, not of the product.
- Every field of `config.json`, also the settings that only removed captures used, and the retired fields of the clock status.
- `verify-run` reads `dc.event-streams/1` and the older `dc.binance-selected/1`. Every other kind of run needs a checkout of the tag `pre-cleanup-2026-11`.

The program name is `data-collector`, the Python package is `data_collector`, and requests carry the User-Agent `data-collector/<version>`. The version comes from `data_collector.__version__`.

## 5. What it does not do

- It does not restart itself, send alarms or copy data to another machine.
- It does not delete event runs.
- The minute grid does not check the clock or the free disk space.
- It does not rebuild order books, fill gaps or produce tables for research. Those are for the programs that read the data.
