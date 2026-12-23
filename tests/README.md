# Tests

Fixtures are synthetic or recorded venue replies. HTTP and WebSocket tests bind `127.0.0.1` on an ephemeral port and never contact an exchange. Run them with Python 3.12 from the repository root:

```sh
.venv/bin/python -X dev -W default -m unittest discover -s tests
```

`test_golden.py` proves that the on-disk formats stay the same; see [the golden fixtures](fixtures/golden/README.md). `helpers.py` holds the shared fakes. The probes under `experiments/` have their own `test_*.py` files.
