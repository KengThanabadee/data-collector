"""Strict configuration of the event streams.

Loading validates configuration only: it does not bind a data root, start chrony
or contact an exchange.
"""
from dataclasses import asdict, dataclass, fields
from pathlib import Path
import re
import tomllib

from .contracts import canonical, digest, integer, text

SCHEMA = "dc.config/2"
MAX_CONFIG_BYTES = 64 * 1024
# The last commit that captures and verifies the retired run kinds.
RETIRED_TAG = "pre-cleanup-2026-11"


@dataclass(frozen=True)
class DiscoveryConfig:
    """Every field is written to config.json, also the settings that only retired captures read."""

    data_root: Path
    environment: str
    schema: str = SCHEMA
    venue: str = "deribit"
    max_response_bytes: int = 8 * 1024 * 1024
    max_instruments: int = 10000
    timeout_seconds: int = 30
    warmup_timeout_seconds: int = 180
    chronyc: str = "chronyc"
    symbols: tuple[str, ...] = ()
    duration_seconds: int = 0
    max_frames: int = 0
    max_bytes: int = 0
    capture_mode: str = "raw"
    rediscover_options: bool = False
    all_options: bool = False
    all_futures: bool = False
    raw_processes: int = 4
    raw_segment_bytes: int = 8 * 1024 * 1024
    supervisor_pid: int | None = None
    raw_feeds: tuple[str, ...] = ('book',)
    source_discovery_root: Path | None = None
    subscription_budget_file: Path | None = None
    subscription_batch_size: int = 500
    bootstrap_timeout_seconds: int = 180
    bybit_rest_host: str | None = None
    bybit_ws_host: str | None = None
    option_partition_count: int = 1
    option_partition_index: int = 0
    binance_symbols: tuple[str, ...] = ('BTCUSDT','ETHUSDT')
    discovery_interval_seconds: int = 60
    shard_arg_chars: int = 14000
    shard_max_args: int = 1000
    event_streams: bool = False
    bybit_liquidation_symbols: tuple[str, ...] = ('BTCUSDT', 'ETHUSDT')

    def __post_init__(self):
        if self.schema != SCHEMA:
            raise ValueError("config schema must be " + SCHEMA)
        if (self.event_streams is not True or self.venue not in ("binance", "bybit")
                or self.environment != "production" or self.capture_mode != "raw" or self.raw_processes != 1
                or self.symbols or self.all_options or self.all_futures or self.rediscover_options
                or self.supervisor_pid is not None):
            raise ValueError("event_streams = true with production single-process Binance or Bybit raw capture required; "
                             "run retired captures from a checkout of tag " + RETIRED_TAG)
        if self.venue == "bybit":
            for name, default in (("bybit_rest_host", "api.bybit.com"), ("bybit_ws_host", "stream.bybit.com")):
                if getattr(self, name) is None:
                    object.__setattr__(self, name, default)
        for name in ("bybit_rest_host", "bybit_ws_host"):
            host = getattr(self, name)
            if host is not None and (not isinstance(host, str) or len(host) > 253 or any(
                    re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label) is None
                    for label in host.split("."))):
                raise ValueError("plain DNS hostname required: " + name)
        symbols = self.bybit_liquidation_symbols
        if (type(symbols) is not tuple or not 1 <= len(symbols) <= 100 or len(set(symbols)) != len(symbols)
                or any(not isinstance(v, str) or re.fullmatch(r"[A-Z0-9]{1,40}", v) is None for v in symbols)):
            raise ValueError("one to 100 distinct native Bybit linear symbols required")
        if not isinstance(self.data_root, Path) or not self.data_root.is_absolute():
            raise ValueError("absolute data_root required")
        for name, minimum, maximum in (
                ("timeout_seconds", 1, 60), ("warmup_timeout_seconds", 1, 600), ("bootstrap_timeout_seconds", 1, 600),
                ("raw_segment_bytes", 1024 * 1024, 64 * 1024 * 1024),
                ("duration_seconds", 0, None), ("max_frames", 0, None), ("max_bytes", 0, None)):
            value = getattr(self, name)
            integer(value, name, minimum)
            if maximum is not None and value > maximum:
                raise ValueError(f"{name} must be at most {maximum}")
        text(self.chronyc, "chronyc executable")
        # An executable name/path, never a shell command or argument list.
        if self.chronyc.startswith("-") or "\x7f" in self.chronyc:
            raise ValueError("chronyc executable name/path required")

    def to_bytes(self):
        """Normalized effective values, including defaults and resolved root."""
        value = asdict(self)
        value["data_root"] = str(self.data_root)
        return canonical(value)

    @property
    def config_sha256(self):
        return digest(self.to_bytes())


def load(path):
    """Resolve paths relative to TOML, reject unknown fields, perform no writes."""
    path = Path(path).expanduser().resolve()
    with path.open("rb") as source:
        encoded = source.read(MAX_CONFIG_BYTES + 1)
    if len(encoded) > MAX_CONFIG_BYTES:
        raise ValueError("configuration exceeds byte bound")
    value = tomllib.loads(encoded.decode("utf-8"))
    if set(value) != {"data_collector"} or not isinstance(value["data_collector"], dict):
        raise ValueError("exactly one [data_collector] table required")
    values = value["data_collector"]
    allowed = {field.name for field in fields(DiscoveryConfig)}
    if values.keys() - allowed:
        raise ValueError("unknown configuration field")
    if not {"schema", "environment", "data_root"} <= values.keys():
        raise ValueError("explicit schema, environment and data_root required")
    root = values["data_root"]
    text(root, "data_root")
    root = Path(root).expanduser()
    values["data_root"] = (path.parent / root).resolve()
    return DiscoveryConfig(**{name: tuple(value) if isinstance(value, list) else value
                              for name, value in values.items()})
