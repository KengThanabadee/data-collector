"""Byte-bounded volatile ingress queues; dequeue does not acknowledge durability.

Single event-loop API. Queued and leased payloads remain charged until ack after
successful durable writing. Overflow/backlog errors must trigger scoped loss
controls in the capture supervisor; these primitives never discard old payloads.
"""
import asyncio
from collections import deque
from dataclasses import dataclass
import time

from .contracts import integer


class QueueCapacity(ValueError):
    pass


class QueueBacklog(ValueError):
    pass


class QueueClosed(ValueError):
    pass


@dataclass(frozen=True)
class QueueLimits:
    max_bytes: int = 64 * 1024 * 1024
    max_items: int = 4096
    max_item_bytes: int = 32 * 1024 * 1024
    max_age_ns: int = 5_000_000_000

    def __post_init__(self):
        for name, value in vars(self).items():
            integer(value, name, 1)
        if self.max_item_bytes + 512 > self.max_bytes:
            raise ValueError('queue must accommodate one maximum item and its overhead')


@dataclass(frozen=True, slots=True)
class QueueLease:
    payload: bytes
    ordinal: int
    enqueued_ns: int
    late: bool
    clock_valid: bool = True


@dataclass(frozen=True, slots=True)
class _Entry:
    payload: bytes
    ordinal: int
    enqueued_ns: int
    charge: int


class ByteQueue:
    def __init__(self, limits=QueueLimits(), *, now_ns=time.monotonic_ns):
        if not isinstance(limits, QueueLimits):
            raise ValueError('typed queue limits required')
        self.limits = limits
        self.now_ns = now_ns
        self._pending = deque()
        self._leased = self._entry = None
        self._batch_extra = ()
        self._expanded_leases = None
        self._used = self._ordinal = 0
        self._open, self._waiting = True, False
        self._last_now = None
        self._clock_failed = False
        self._event = asyncio.Event()

    def _now(self):
        try:
            now = self.now_ns()
            integer(now, 'queue monotonic observation')
            if self._last_now is not None and now < self._last_now:
                raise ValueError('queue monotonic clock regressed; stop this ingress epoch')
        except Exception:
            self._clock_failed = True
            self.close()
            raise
        self._last_now = now
        return now

    def _oldest_age(self, now):
        entry = self._entry if self._entry is not None else self._pending[0] if self._pending else None
        return 0 if entry is None else now - entry.enqueued_ns

    @property
    def queued_count(self):
        return len(self._pending)

    def offer(self, payload, *, extra_bytes=0):
        if not self._open:
            raise QueueClosed('ingress queue closed')
        if type(payload) is not bytes:
            raise ValueError('immutable serialized payload bytes required')
        integer(extra_bytes, 'associated queued metadata bytes')
        if len(payload) > self.limits.max_item_bytes:
            raise QueueCapacity('application/expanded record exceeds item cap')
        now = self._now()
        if self._oldest_age(now) >= self.limits.max_age_ns:
            raise QueueBacklog('ingress persist backlog reached hard deadline')
        cost = len(payload) + 512 + extra_bytes
        if self._used + cost > self.limits.max_bytes or len(self._pending) + int(self._leased is not None) + len(self._batch_extra) >= self.limits.max_items:
            raise QueueCapacity('venue ingress queue cap')
        entry = _Entry(payload, self._ordinal, now, cost)
        self._pending.append(entry)
        self._used += cost
        self._ordinal += 1
        self._event.set()
        return entry.ordinal

    async def get(self):
        if self._waiting or self._leased is not None:
            raise ValueError('one serialized consumer/lease per ingress queue')
        self._waiting = True
        try:
            while not self._pending:
                if not self._open:
                    raise QueueClosed('ingress queue drained')
                self._event.clear()
                await self._event.wait()
            now = None
            if not self._clock_failed:
                try:
                    now = self._now()
                except Exception:
                    # Preserve accepted bytes even when timing cannot be trusted.
                    # The consumer must invalidate timing and persist the tail.
                    pass
            entry = self._pending.popleft()
            lease = QueueLease(entry.payload, entry.ordinal, entry.enqueued_ns,
                               now is None or now - entry.enqueued_ns >= self.limits.max_age_ns,
                               clock_valid=not self._clock_failed)
            self._entry, self._leased = entry, lease
            return lease
        finally:
            self._waiting = False

    def _check_lease(self, lease):
        if lease is not self._leased or lease is None:
            raise ValueError('foreign, expired or already acknowledged queue lease')

    def expand_lease(self, lease, *, max_items, max_bytes, accept):
        """Lease an already queued FIFO prefix without releasing byte charges."""
        self._check_lease(lease)
        if self._expanded_leases is not None:raise ValueError('lease already expanded')
        integer(max_items,'batch items',1);integer(max_bytes,'batch bytes',1)
        if max_items>512:raise ValueError('batch item bound')
        extras=[];size=len(lease.payload)
        while self._pending and len(extras)+1<max_items:
            entry=self._pending[0]
            if size+len(entry.payload)>max_bytes or not accept(entry.ordinal):break
            extras.append(self._pending.popleft());size+=len(entry.payload)
        self._batch_extra=tuple(extras)
        try:now=self._now() if not self._clock_failed else None
        except Exception:now=None
        self._expanded_leases=(lease,)+tuple(QueueLease(e.payload,e.ordinal,e.enqueued_ns,
            now is None or now-e.enqueued_ns>=self.limits.max_age_ns,not self._clock_failed) for e in extras)
        return self._expanded_leases

    def ack_batch(self, leases):
        if leases is not self._expanded_leases:raise ValueError('foreign batch lease')
        self._check_lease(leases[0])
        entries=(self._entry,)+self._batch_extra
        if tuple(l.ordinal for l in leases)!=tuple(e.ordinal for e in entries):
            raise ValueError('foreign batch lease')
        self._used-=sum(e.charge for e in entries)
        self._entry=self._leased=None;self._batch_extra=();self._expanded_leases=None

    def ack(self, lease):
        """Call only after the corresponding durable writer acknowledgement."""
        self._check_lease(lease)
        if self._expanded_leases is not None:raise ValueError('expanded lease needs batch acknowledgement')
        self._used -= self._entry.charge
        self._entry = self._leased = None

    def close(self):
        self._open = False
        self._event.set()

    def health(self):
        age = None if self._clock_failed else self._oldest_age(self._now())
        return dict(bytes=self._used, queued=len(self._pending), leased=int(self._leased is not None)+len(self._batch_extra),
                    oldest_age_ns=age, clock_valid=not self._clock_failed, accepting=self._open)
