# Cryptofeed: looked at, not adopted

Decided on 24 October 2026. [Cryptofeed](https://github.com/bmoscon/cryptofeed) is an open-source Python library that connects to many exchanges. We asked whether it could replace our own connection code.

**Decision: keep our own collector, and do not add Cryptofeed as a dependency.** The test was offline only. It does not show that our connections work better than Cryptofeed's.

## Why

- **It does not make sure data is on the disk.** In our test, a program was killed right after its recorder reported success. The file it left was empty. We would have kept our own write-ahead log anyway.
- **Feeds were missing.** At the tested version it had no Binance options and no Bybit options, and it skipped Deribit combos.
- **It needs Python 3.13 or newer.** This project uses 3.12.
- **Its license is AGPL-3.0 or later with an extra attribution term.** Using it would need a check of those terms.

Its connections, subscriptions and record-and-replay tools are useful. To reuse one of them later, name the code it replaces, test that feed on live data, and check the license first.

## What was tested

Version 3.0.2, commit `f2daed5c75f4514669e2da54a4cbb8d1f5037a47`, with made-up messages and no network. Six messages over two connections came back byte for byte, a missing sequence number was noticed, and the recorder never called `fsync`. The library's own 12 unit tests passed.

`experiments/cryptofeed_probe.py` repeats the test. It needs its own Python environment with Cryptofeed installed and a clone of that commit:

```sh
<cryptofeed-python> -B experiments/cryptofeed_probe.py --source <cryptofeed-clone> --output data/cryptofeed-evaluation/<new-folder>
```
