"""Spacing between Binance WebSocket connections of one run."""
import asyncio
import json
import time

from .contracts import canonical
from .journal import _publish_bytes


class Budget:
    """At most one connection attempt every five seconds, recorded in the run's budget.json."""

    def __init__(self,path,boot):
        self.path=path
        _publish_bytes(path,canonical(dict(boot=boot,events={},remote={},next_http=0,next_connect=0)))

    def connect(self):
        state=json.loads(self.path.read_bytes());now=time.monotonic_ns()
        if now<state['next_connect']:return False
        self.path.write_bytes(canonical(dict(state,next_connect=now+5_000_000_000)))
        return True

    async def connection(self,stopped):
        while not stopped():
            if self.connect():return True
            await asyncio.sleep(.1)
        return False
