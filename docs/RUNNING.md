# Run the Data Collector

The Data Collector has two live paths. They are separate programs with separate data folders, and you can run them side by side.

| Path | What it does | Command |
|---|---|---|
| [Minute grid](#minute-grid) | asks Deribit, Bybit and Binance for the market state at every UTC minute | `minute-capture` |
| [Event streams](#event-streams) | keeps a connection open and records each liquidation and option trade as it arrives | `capture` |

What is recorded and why is in the [collection scope](COLLECTION_SCOPE.md). What each file means is in the [specification](../SPEC.md). What has been tried on live markets is in [PLANS.md](../PLANS.md).

No command starts itself again after it stops, and there is no alarm. Someone has to look.

## Install

Use Python 3.12 from the repository folder. Every feed is public, so no API key is needed.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock
```

The minute grid also needs the `zstd` command, which compresses each finished day. The event streams need Linux with chrony; see [their section](#what-you-need).

## Minute grid

### Start

Give the grid a new, empty folder of its own. This folder is the *data root*.

```sh
.venv/bin/python -m data_collector minute-capture --data-root data/minute-grid --minutes 1
```

The first minute recorded is the next full UTC minute. `--minutes` stops the grid after that many minutes, gaps included. Leave it out to keep recording.

| Option | Default | Meaning |
|---|---|---|
| `--request-window` | 20 | seconds after :00 in which requests may be sent and answered |
| `--rest-only` | off | skip the Deribit WebSocket sampler, which keeps the last ticker of every option and dated future |
| `--deribit-only` | off | skip Bybit and Binance |
| `--no-binance` | off | skip Binance |
| `--bybit-depth-btc`, `--bybit-depth-eth` | 50, 50 | options per coin whose order book is read |
| `--bybit-expiries` | 2 | nearest expiries those options come from |
| `--binance-symbols` | packaged list of 100 | comma-separated symbols, such as `BTCUSDT,ETHUSDT` |
| `--binance-ip-limit`, `--binance-bot-reserve` | 2400, 300 | Binance request budget per minute, and the part left for the trading bot |
| `--binance-rate` | 25 | Binance requests per second |
| `--environment` | `production` | `testnet` uses the venues' test servers |

The [packaged Binance list](../data_collector/binance-top-100.json) holds the top 100 USDT perpetuals by 24-hour volume on 8 November 2026. It does not update itself.

The grid uses the computer's clock and does not check it. Keep the clock synchronised, for example with chrony. The grid does not check free disk space either, and it stops with an error when a write fails. Watch the disk yourself.

### Stop and restart

Press Ctrl-C to stop. Start again with the same command and the same data root. The grid then writes every minute that passed as a gap. After the program was killed, this restart is enough too: the grid needs no recovery step. Tests cover a killed program, not a power cut. It never asks a venue for a minute that is over.

### Read a minute

```sh
.venv/bin/python -m data_collector minute-read --data-root data/minute-grid --slot 2026-11-08T07:21:00Z
```

The command checks the stored checksums first and then prints the minute. A checksum is a fingerprint of a file: if one byte changes, it no longer matches. You can run this command while the grid is recording.

These Python functions read the data that is stored apart from the minutes. `slot` is a minute as Unix seconds.

| Data | Function |
|---|---|
| Deribit instrument list | `read_deribit_metadata(root, version)` in `data_collector.minute_tickers` |
| Failed Deribit list checks | `read_deribit_metadata_failures(root, slot)` in `data_collector.minute_tickers` |
| Bybit options chosen for order books | `read_bybit_selection(root, slot, base)` in `data_collector.minute_bybit` |
| Bybit instruments, risk limits, settlement | `read_bybit_reference(root, name, slot)` in `data_collector.minute_bybit` |
| Binance instrument list | `read_binance_reference(root, slot)` in `data_collector.minute_binance` |

- `version` is the `metadata_version` that `minute-read` prints with the Deribit tickers.
- `read_bybit_selection` accepts every minute of the hour, from the minute of the choice on.
- **The last two functions need the exact minute in which the file was stored.** Any other minute raises `FileNotFoundError`; that does not mean that data was lost. The file name is that minute: `bybit/reference/options-BTC/001794182280.json.gz` is slot `1794182280`. For the list that was valid at some minute, take the latest file at or before it, in `bybit/reference/<name>/` or `binance/reference/`. Settlement files are stored once a day, at 08:02 UTC or later.
- A Bybit `name` is for example `options-BTC`, `risk-ETH` or `settlement-BTC-USDT`. With `failed=True`, the last two functions read a failed check from `reference-failures/` instead.

### Finished days

When a UTC day ends, the running grid packs it into one compressed file with a manifest, which is a small file listing sizes and checksums. This is called *sealing* the day. If sealing fails, the grid prints `Could not seal UTC minute day` and keeps recording. It tries again at the next midnight or restart. Check a sealed day at any time:

```sh
.venv/bin/python -m data_collector minute-verify-day --data-root data/minute-grid --day 2026-11-08
```

Sealing keeps the original minute files, so the disk keeps filling until you delete them. **The next three commands need the recorder stopped.** While it runs, they fail with `collector lock is busy`. The minutes you miss meanwhile become gaps.

1. Seal the day, if the grid has not done it. When the grid starts, it writes the minutes it missed as gaps and seals every finished day by itself, so this command is rarely needed. It fails with `UTC day is still open` until the grid has passed midnight UTC.

   ```sh
   .venv/bin/python -m data_collector minute-seal --data-root data/minute-grid --day 2026-11-08
   ```

2. Copy `daily/2026-11-08.jsonl.zst` and `daily/2026-11-08.manifest.json` to another machine, and with them the current folders `deribit-metadata/`, `bybit/` and `binance/`. No command does this copy.

   The two daily files are enough for `minute-read`, `minute-verify-day` and `read_bybit_selection`. The functions for instrument lists, risk limits and settlement read only the three folders. The sealed file holds these lists too, but only in the day on which they changed, and no command takes them out.

   Compute the SHA-256 checksum of the copied `.zst` file on the other machine, and record it here:

   ```sh
   .venv/bin/python -m data_collector minute-confirm-offsite --data-root data/minute-grid --day 2026-11-08 --sha256 "$OFFSITE_SHA256"
   ```

3. Delete the original minute files of that day:

   ```sh
   .venv/bin/python -m data_collector minute-prune --data-root data/minute-grid --day 2026-11-08
   ```

`minute-prune` first reads the whole sealed day back and compares it with the files it will delete. It refuses today and the two days before it unless step 2 is done. For older days it does not ask for an offsite copy, so make one anyway. `minute-read` still works after pruning, because it reads from the sealed file.

## Event streams

Each venue has its own config file, process and data root.

| Config | Records | Default data root |
|---|---|---|
| `config/binance-events.toml` | liquidations of all Binance futures symbols | `data/events/binance` |
| `config/bybit-events.toml` | liquidations of BTCUSDT and ETHUSDT, trades of BTC and ETH options | `data/events/bybit` |

### What you need

- Linux with chrony running and the `chronyc` command on the PATH. Chrony keeps the computer's clock right. The collector asks it how far off the clock is and never changes the clock itself.
- At least 5 GiB and at least 10% of the disk free. The run stops below either limit.
- A data root that is empty or already belongs to this path. In a VM, use a folder on the VM's own disk.

`config-check` and `verify-run` also work on macOS.

### Start

Copy a shipped config and set `data_root`. A relative path starts from the config file's folder.

```sh
.venv/bin/python -m data_collector config-check --config my-events.toml
.venv/bin/python -m data_collector capture --config my-events.toml
```

`capture` first waits until the clock is confirmed, which takes about a minute. It then connects and subscribes. When it ends, it prints a JSON result. `root` in that result is the run folder, called `RUN_ROOT` below.

| Setting | Meaning |
|---|---|
| `duration_seconds`, `max_frames`, `max_bytes` | stop after this much time or data; 0 means no limit |
| `bybit_liquidation_symbols` | Bybit perpetuals whose liquidations are recorded |
| `bybit_ws_host` | Bybit server. The shipped config uses `stream.bytick.com`, because `stream.bybit.com` could not be reached from Keng's network |

### How a run ends

A run does not last forever, even without a limit in the config. Every start makes a new run, and the time between two runs is not recorded.

One command reads a run after each of these endings: [`verify-run RUN_ROOT`](#check-a-run).

| What happened | What you see |
|---|---|
| Ctrl-C, or a limit in the config | `status` is `raw_capture_complete`. In the first minute, before every feed is confirmed, it is `failed`, `stopped before initialization` |
| The clock is not confirmed within 3 minutes of the start | `failed`, `clock warmup timeout`. No market data was recorded; fix chrony and start again |
| The venue cannot be reached at the start, for 3 minutes (Bybit) or 10 (Binance) | `failed`, `initialization deadline`. No market data was recorded; start again |
| The disk is nearly full, or the venue rejects a subscription | `failed`, and `error` says why. If the disk was too full at the start, nothing was recorded; free some space and start again |
| 127 connection attempts in one run, or one write took over 5 seconds | `failed`, `venue archive ingress stopped` |
| The venue sent a message of an unknown kind | `failed`, and `error` says what was wrong with it, for example `unplanned ...` |
| 10,000 segments, which is about 7 days, or a disk write failed | `failed`, `archive writer failed` |
| Killed: `kill` or out of memory | no result, and no `result.json` in the run folder |

A power cut leaves no `result.json` either. What it does to the end of the log was not tested. `verify-run` reads the run as after a kill when the last record is only cut off, or when only zeros follow the last complete record, and `notes` says so. The first part of a record with zeros behind it can also read as cut off. No complete record is lost by that, and `verify-run` reports other bytes as damage.

A *segment* is one finished piece of the archive. The run closes one every minute, or sooner when 8 MiB is full.

**Stop a long run yourself before day 7**, with Ctrl-C or with `duration_seconds = 518400` (6 days). It then ends cleanly, and you choose when the pause before the next run falls. At the limit itself, the last messages find no room and are lost. We tried this with a fake connection and 8,800 segments in one minute, not with a real 6-day run.

**A long network outage also ends a run.** Failed attempts count toward the 127, and the wait between attempts grows only to 60 seconds. If every attempt fails at once, a Bybit run gives up after about 50 minutes, because its two connections share the count. A Binance run gives up after about 1 hour 50 minutes. These times come from a simulation, not from a real outage.

### Check a run

Every run is a folder `runs/<id>` in the data root. A killed run did not print its name: take the folder that was created last. Keep the whole run folder. `verify-run` reads every stored message again, compares it with the checksums, and checks the subscriptions against the config. It finds out by itself how the run ended.

```sh
.venv/bin/python -m data_collector verify-run RUN_ROOT
```

| `capture_status` | Meaning | Exit code |
|---|---|---|
| `raw_capture_complete` | the run ended cleanly | 0 |
| `failed` | the run stopped because of a fault; `capture_error` says which | 0 |
| `killed` | the program ended without writing a result | 0 |
| `recording` | the run is still going on; only its finished segments were read | 1 |

Exit code 0 means that the run is over and everything it saved is intact. **Look at `capture_status` to see whether the run also ended well.** The exit code is 1, with an `error` and nothing else, when the run recorded nothing, and when a file that holds records, settings or the collector's code is damaged or missing, or when `result.json` is damaged. The error names the damaged file. Two kinds of files are not checked: the logs of finished segments, which are second copies, and small files without data, such as `ready.json`.

You can still read each segment that is intact, with `iter_segment_records(folder)` in `data_collector.segments`. The segment folders are in `archive/v2/.../segments/`. Their names are checksums; the numbered files in `wal/<session>/committed/` give their order.

- `archive_verified` means the stored data is intact.
- `feed_plan_initialization_verified` is true only when the run also started and ended cleanly. A failed run can have intact data and still show false here.
- `ws_messages` counts the messages from the venue. 0 means that the run holds no market data.
- `topics_seen` lists the feeds that sent something. A quiet feed can be missing from the list without a fault.

A run that did not end cleanly shows four more fields:

- `capture_error` is the fault that ended a failed run.
- `last_record_utc` is the time of the last record. The data of a killed run ends there.
- `intervals` says for each connection when it recorded and when it had a gap. A gap can hold messages; it means that some may be missing. `end_utc` is `null` when no record marks the end, as after a kill. The time from `last_record_utc` until `gap_end` of the next run is then a gap that no record describes.
- `notes` names what else you should know, for example a last write that the kill cut off. Its bytes are no complete record, and they are kept beside the data.

Each record is first written to a *write-ahead log*, a file that only grows, under `wal/`. After a kill or a failed write, the newest records are only there. `verify-run` then packs them into a normal segment before it reads the run. It does this once, and it needs to write into the run folder for it. A run that is still recording is never written to, and reading it does not disturb it.

**Run `verify-run` on the machine that records, or on a copy.** Through a shared folder the lock of the recorder may not be visible. The reader would then take the run for a killed one and write into it, which can end the recording. A killed run also cannot be packed on an exFAT disk, which has no hard links (second names for one file); copy it to another disk first.

To keep a copy on another machine, copy the whole folder of a finished run and run `verify-run` on the copy. The lock that marks a recording is not copied, so a copy taken too early reads as `killed` or as damaged.

`verify-run` also reads old runs of the Binance top-20 capture (`dc.binance-selected/1`), which is no longer recorded. It refuses the other old kinds and names the tag `pre-cleanup-2026-11`. Check out that tag to verify those. One exception: a killed Binance `discover` run left the same settings as a top-20 run, so it is read like one.

### Export for other repositories

```sh
.venv/bin/python -m data_collector verify-run RUN_ROOT --export events.jsonl
```

This checks the run and writes its records to a new file, one JSON object per line, with nothing lost. It works for every run that is over, however it ended. It never overwrites a file, and it leaves no file behind when the check fails. Other repositories read event captures only through this command.

`bot.convert` in trading-bot uses it for old Deribit order-book captures, which need a checkout of the tag `pre-cleanup-2026-11`. The minute grid has no reader in trading-bot yet.

## The Lima test machine

The one-hour tests and all live event runs used the Lima virtual machine `dc-acceptance` (6 CPU, 6 GiB memory, 100 GiB disk) on Keng's Mac. Shorter runs of the minute grid ran directly on the Mac.

- The Mac's folders are read-only inside the VM. Make the Python environment and the data root on the VM's own disk.
- Only chrony may set the VM's clock. Lima's guest agent also tried to, so its right to do so was removed with a systemd drop-in file, `chrony-clock-owner.conf`.
- Chrony must ask its time servers often enough: `maxpoll 7` (every 128 seconds) in `chrony.conf`. The collector rejects a clock reading older than 300 seconds.
- Stop the VM after use with `limactl stop dc-acceptance`. Its disk is kept.
