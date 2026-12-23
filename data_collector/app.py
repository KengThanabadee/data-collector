"""Run and verify event-stream captures, and own their data roots."""
import asyncio
import os
from pathlib import Path
import time

from .contracts import canonical, digest
from .journal import _publish_bytes
from .segments import _mkdir
from .writer import _lock


def observe():
    # Capture targets Linux with local chrony. A boot identity is required for
    # measured clock epochs; a wall-clock-only fallback would make a false claim.
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    return time.time_ns(), time.monotonic_ns(), boot


async def _drain(future):
    """Do not interrupt already admitted disk work during cancellation cleanup."""
    while True:
        try:return await asyncio.shield(future)
        except asyncio.CancelledError:
            if future.done():return future.result()


def _bind_root(config):
    root = config.data_root.resolve()
    owner = _lock(root)
    try:
        marker = root/'dc-root.json'
        if not marker.exists() and set(p.name for p in root.iterdir()) != {'owner.lock'}:
            raise ValueError('nonempty unbound data root; choose a separate data_root')
        _publish_bytes(marker, canonical(dict(schema='dc.root/2', environment=config.environment)))
    except BaseException:
        os.close(owner)
        raise
    return owner


def _freeze_source(root):
    package = Path(__file__).parent
    contents = {p.name:p.read_bytes() for p in sorted(package.glob('*.py'))}
    manifest = canonical(dict(schema='dc.collector-source/1',
        files={name:digest(body) for name,body in contents.items()},
        scope='collector-python-only; vendor-schema release gate pending'))
    identity = digest(manifest)
    target = root/'source'/identity
    _mkdir(target)
    for name,body in contents.items():_publish_bytes(target/name, body)
    _publish_bytes(target/'manifest.json', manifest)
    return identity


def verify_run(root, *, export=None):
    """Read an event run afresh, however it ended, and optionally export its raw records."""
    from .binance_capture import verify
    from .runreader import read_run
    return verify(read_run(root), export=export)


async def run(config, *, session_factory=None, observer=observe, clock_read=None, clock_wait=None):
    """Capture event streams. The transport and clock arguments are for fixtures."""
    from .binance_capture import capture, event_session
    return await capture(config, session_factory=session_factory or event_session, observer=observer,
        clock_read=clock_read, clock_wait=clock_wait)
