"""One run's serialized archive worker and durable runtime-failure controls.

A returned Future only confirms fsynced raw bytes; it says nothing about gaps in
the exchange's stream. Use one lane per capture process; an external limit must
stop the process if a disk write hangs.
"""
import asyncio
from copy import copy
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from functools import partial
from pathlib import Path
import time
import sys

from .contracts import Provenance, RawRecord, Receipt, canonical, digest, integer, strict_json, text
from .queues import ByteQueue, QueueBacklog, QueueCapacity
from .journal import Journal
from .clock import ClockAssessment, ClockSample
from .clocklog import ClockPin, DurableClock, validate_clock_source

PENDING_CLOCK_EPOCH = 'pending:alignment'
RAW_BATCH_SIZE = 512
TIMING_BASIS = 'process_monotonic'
# Fields of the retired clock checks, cutoffs and snapshots. Every runtime
# control still records them, so that dc.runtime-control/2 keeps its fields.
RETIRED_CLOCK_STATUS = dict(checks_submitted=0, cutoff_commands_submitted=0, cutoff_scope=None, cutoff_allocations_submitted=0,
    gap_requests_submitted=0, cutoff_history_count=0, recovery_ready=True, recovery_submitted=False,
    recovery_marker_id=None, recovery_next_utc_ns=None, active_cutoff=None, last_closed_record_id=None,
    snapshot_requests_submitted=0, snapshot_inputs_pending=False, delivery_requests_submitted=0,
    delivery_reports_durable=0, delivery_handoffs_without_report=0)


class LaneStopped(ValueError):
    pass


class DurabilityUnknown(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class DurableAck:
    """Raw persistence and processing latency, never UTC-alignment validity.

    Timing uses the process monotonic clock. The clock assessments in the archive
    say whether UTC was aligned.
    """
    record_id: str
    raw_sha256: str
    ingress_ordinal: int
    receive_to_durable_ns: int | None
    timing_valid: bool
    clock_epoch: str | None = None


@dataclass(frozen=True, slots=True)
class DurableClockAck:
    assessment: ClockAssessment
    pin: ClockPin
    receive_to_durable_ns: int | None
    timing_valid: bool


@dataclass(slots=True)
class _Pending:
    receipt: Receipt
    future: asyncio.Future
    timing_epoch: str
    clock_sample: ClockSample | None = None


class IngressWriter:
    """Assign order and archive before acknowledging ingress.

    The input RawRecord's receipt supplies the exact receipt clocks. Sequence and
    session are checked; ingress ordinal is reserved collector metadata.
    """
    def __init__(self, journal, capture_id, process_session_id, *, max_streams=4096):
        text(capture_id, "capture_id"); text(process_session_id, "process_session_id")
        integer(max_streams, "max_streams", 1)
        self.journal, self.capture_id, self.session = journal, capture_id, process_session_id
        self.max_streams, self.ordinal, self.last_mono = max_streams, 0, None
        self.positions, self.poisoned = {}, False
        # Restart is a new ingress epoch, never resume a reused identity/ordinal.
        if any(s.capture_id == capture_id and s.process_session_id == process_session_id
               for s in journal.state.positions):
            raise ValueError("new ingress requires a fresh process session")

    def _prepare(self, record):
        if self.poisoned:
            raise ValueError("ingress requires restart after write/clock failure")
        r = record.receipt
        if (r.capture_id, r.process_session_id) != (self.capture_id, self.session) or r.connection_id.startswith('control:'):
            raise ValueError("foreign ingress/control identity")
        expected = self.positions.get(r.stream_key, -1) + 1
        if r.receive_seq != expected:
            raise ValueError("ingress receipt sequence must start at zero and be consecutive")
        if r.stream_key not in self.positions and len(self.positions) >= self.max_streams:
            raise ValueError("ingress stream bound")
        if self.last_mono is not None and r.monotonic_ns < self.last_mono:
            self.poisoned = True
            raise ValueError("monotonic clock regressed; new process epoch required")
        fields = strict_json(record.native_fields_json)
        if "collector_ingress_ordinal" in fields:
            raise ValueError("reserved ingress ordinal")
        fields["collector_ingress_ordinal"] = self.ordinal
        stored = replace(record, native_fields_json=canonical(fields))
        return stored

    def _advance(self, record):
        r=record.receipt
        self.positions[r.stream_key] = r.receive_seq
        self.last_mono = r.monotonic_ns
        self.ordinal += 1

    def append_batch(self, records):
        candidate=copy(self)
        candidate.positions=dict(self.positions)
        stored=[]
        for record in records:
            stored.append(candidate._prepare(record))
            candidate._advance(record)
        try:self.journal.append_batch(tuple(stored))
        except BaseException:
            self.poisoned=True
            raise
        self.positions,self.ordinal,self.last_mono=candidate.positions,candidate.ordinal,candidate.last_mono
        return tuple(stored)


class ArchiveLane:
    """Single event-loop producer API; one dedicated thread owns all disk calls.

    submit_received() is bounded/nonblocking and returns a Future for durable completion.
    stop() closes ingress and drains accepted bytes. Cancellation is deferred
    while a disk operation is running: do not race abort against a live write.
    A process supervisor must enforce the hard stop for a permanently hung disk.
    """
    def __init__(self, writer, queue, *, emergency_writer, clock_policy, observe=None, max_connections=128):
        if not isinstance(queue, ByteQueue):
            raise ValueError('typed byte queue required')
        status = queue.health()
        if status['bytes'] or not status['accepting'] or not status['clock_valid']:
            raise ValueError('fresh empty byte queue required')
        integer(max_connections, 'connection count bound', 1)
        control_bound = max_connections * 8192 + 65536
        control_streams = 3  # runtime events, clock measurements and clock assessments
        if max_connections + control_streams > writer.limits.max_streams or control_bound > writer.limits.max_record_bytes:
            raise ValueError('writer limits lack bounded runtime-control headroom')
        if (not isinstance(emergency_writer, Journal) or emergency_writer.identity != writer.identity or
                emergency_writer.state.records or emergency_writer.limits.max_record_bytes < control_bound):
            raise ValueError('fresh independent emergency-control WAL with sufficient headroom required')
        emergency_writer._ready()
        if Path(emergency_writer.path).resolve().is_relative_to(writer.directory.resolve()):
            raise ValueError('emergency WAL must be outside the primary writer session directory')
        identity = writer.descriptor['identity']
        for name in ('capture_id', 'process_session_id'):
            if len(canonical(identity[name])) > 130:
                raise ValueError('runtime capture/session identifier byte bound')
        self.writer, self.queue, self.identity = writer, queue, identity
        self.emergency_writer = emergency_writer
        self.provenance = Provenance(**writer.descriptor['provenance'])
        self.observe = observe or (lambda:(time.time_ns(), time.monotonic_ns(), 'initial'))
        self._last_observation = self._sample()
        self._clock_failed = False
        self.max_connections = max_connections
        self.ingress = IngressWriter(writer, identity['capture_id'], identity['process_session_id'], max_streams=max_connections)
        self._clock = DurableClock(writer,capture_id=identity['capture_id'],
            process_session_id=identity['process_session_id'],provenance=self.provenance,policy=clock_policy,
            max_assessments=None)
        self._clock_submitted = 0
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='dc-'+identity['venue'])
        self._pending = {}
        self._submitted, self._durable = {}, {}
        self._failed_connections, self._global_failure = {}, None
        self._controls = deque()
        self._control_seq = self._admission_count = self._durable_count = 0
        self._last_submitted_mono = None
        self._wakeup = asyncio.Event()
        self._running = self._started = self._stopping = self._cancelled = False
        self._terminal = False
        self._stop_reason = 'operator_stop'
        self.control_records = []
        self._failure_control_count = 0
        self.emergency_control_id = None
        self.writer_error = None
        self.segments = ()

    def _sample(self):
        value = self.observe()
        if type(value) is not tuple or len(value) != 3:
            raise ValueError('explicit UTC/monotonic/clock-epoch observation required')
        integer(value[0], 'observed UTC nanoseconds')
        integer(value[1], 'observed monotonic nanoseconds')
        if max(value[0], value[1]) > 2**63-1:
            raise ValueError('runtime clock integer range')
        text(value[2], 'clock epoch')
        if len(canonical(value[2])) > 130:
            raise ValueError('clock epoch byte bound')
        return value

    def _observation(self):
        try:
            stamp = self._sample()
        except Exception:
            self._clock_failed = True
            return self._last_observation, False, 'last_healthy_observation'
        previous = self._last_observation
        if stamp[2] != previous[2] or stamp[1] < previous[1]:
            self._clock_failed = True
        if not self._clock_failed:
            self._last_observation = stamp
        return stamp, not self._clock_failed, 'observed_invalid_clock' if self._clock_failed else 'observed'

    def _failure(self, reason, record=None, *, global_scope=False):
        if global_scope:
            if self._global_failure is not None:
                return
        elif record.receipt.stream_key in self._failed_connections:
            return
        event = dict(reason=reason, scope='venue' if global_scope else 'connection',
                     stream=None if global_scope else asdict(record.receipt.stream_key), interval_open=True,
                     rejected=None if record is None else dict(record_id=record.record_id, receipt=asdict(record.receipt),
                         body_sha256=digest(record.body), body_bytes=len(record.body)),
                     last_durable_at_detection=[self._durable[key] for key in sorted(self._durable, key=str)] if global_scope else
                         [self._durable[record.receipt.stream_key]] if record.receipt.stream_key in self._durable else [])
        if global_scope:
            self._global_failure = event
            self._stopping = True
            self.queue.close()
        else:
            self._failed_connections[record.receipt.stream_key] = event
        self._controls.append(event)
        self._wakeup.set()

    def submit_received(self, record):
        """Stamp alignment at the serialized durable FIFO position.

        Supply exact receive clocks and PENDING_CLOCK_EPOCH, not a guessed or
        cached alignment label. A measured sample must already be admitted.
        The disk owner selects the last preceding committed clock assessment;
        a failed clock write prevents dependent raw acknowledgements. This is
        an epoch assignment, not a freshness check or proof of UTC alignment.
        The acknowledgement reports the stored epoch and expanded raw hash.
        """
        if not self._clock_submitted:
            raise ValueError('admit a measured clock sample before received raw')
        if not isinstance(record, RawRecord) or record.receipt.clock_epoch != PENDING_CLOCK_EPOCH:
            raise ValueError('explicit pending alignment receipt required')
        if self._stopping or self._terminal:
            raise LaneStopped('venue archive ingress stopped')
        r = record.receipt
        if (record.venue, record.environment, r.capture_id, r.process_session_id,
            record.provenance.source_sha256, record.provenance.config_sha256) != (
                self.identity['venue'], self.identity['environment'], self.identity['capture_id'], self.identity['process_session_id'],
                self.provenance.source_sha256, self.provenance.config_sha256) or r.connection_id.startswith(('control:','derived:')):
            raise ValueError('foreign raw/collector-control namespace')
        if len(canonical(r.connection_id)) > 130:
            raise ValueError('runtime connection identifier byte bound')
        if any(value > 2**63-1 for value in (r.receive_seq,r.receive_utc_ns,r.monotonic_ns)):
            raise ValueError('runtime receipt integer range')
        stream = r.stream_key
        if stream in self._failed_connections:
            raise LaneStopped('connection halted; use a fresh connection identity after recovery')
        if stream not in self._submitted and stream not in self._failed_connections and len(
                self._submitted.keys() | self._failed_connections.keys()) >= self.max_connections:
            self._failure('session_connection_bound', record, global_scope=True)
            raise QueueCapacity('runtime session connection bound')
        if r.receive_seq != self._submitted.get(stream, -1) + 1:
            raise ValueError('submitted receipt prefix must start at zero and remain consecutive')
        if self._last_submitted_mono is not None and r.monotonic_ns < self._last_submitted_mono:
            self._failure('receipt_monotonic_regression', record, global_scope=True)
            raise LaneStopped('receipt clock failed; new process epoch required')
        fields = strict_json(record.native_fields_json)
        if 'collector_ingress_ordinal' in fields:
            raise ValueError('reserved collector ingress ordinal')
        # Bound the actual expanded envelope before admitting its original bytes.
        # ClockMonitor permits up to 1024 epochs and a 128-byte session ID, so
        # preflight the longest final label, not the shorter pending one.
        maximum = replace(record, native_fields_json=canonical(dict(fields, collector_ingress_ordinal=2**63-1)),
            receipt=replace(r, clock_epoch=self.identity['process_session_id']+':clock:1023'))
        if self._admission_count >= 2**63 or len(maximum.to_bytes()) > self.writer.limits.max_record_bytes:
            self._failure('expanded_record_bound', record)
            raise QueueCapacity('expanded ingress record exceeds writer bound')
        future = asyncio.get_running_loop().create_future()
        try:
            ticket = self.queue.offer(record.to_bytes(), extra_bytes=4096)
        except Exception as exc:
            future.cancel()
            reason = 'queue_backlog' if isinstance(exc, QueueBacklog) else 'queue_capacity' if isinstance(exc, QueueCapacity) else 'queue_clock_or_closed'
            self._failure(reason, record, global_scope=not isinstance(exc, QueueCapacity))
            raise
        # A measured alignment epoch classifies receive-asof eligibility; it
        # is not the observer's process/monotonic integrity epoch. Losing UTC
        # alignment must not by itself stop durable raw capture.
        self._pending[ticket] = _Pending(r, future, self._last_observation[2])
        self._submitted[stream] = r.receive_seq
        self._last_submitted_mono = r.monotonic_ns
        self._admission_count += 1
        self._wakeup.set()
        return future

    def submit_clock(self, sample, source):
        """Queue one measured clock pair in FIFO order with ordinary raw writes.

        The returned assessment is historical measured alignment; consumers must
        also check timing_valid and current freshness before using its anchor.
        Source acquisition/parser trust remains separate.
        """
        if self._stopping or self._terminal:
            raise LaneStopped('venue archive ingress stopped')
        validate_clock_source(source,sample,self.writer.identity,self.identity['capture_id'],
                              self.identity['process_session_id'],self.provenance,self._clock_submitted)
        if self._last_submitted_mono is not None and sample.monotonic_ns < self._last_submitted_mono:
            self._failure('receipt_monotonic_regression',source,global_scope=True)
            raise LaneStopped('clock request regressed behind admitted ingress')
        future = asyncio.get_running_loop().create_future()
        try:
            ticket = self.queue.offer(source.to_bytes(),extra_bytes=4096)
        except Exception:
            future.cancel()
            self._failure('clock_queue_admission_failed',source,global_scope=True)
            raise
        self._pending[ticket] = _Pending(source.receipt,future,self._last_observation[2],sample)
        self._clock_submitted += 1
        self._last_submitted_mono = sample.monotonic_ns
        self._wakeup.set()
        return future

    def halt_clock(self):
        """Stop ingress after the clock sampler failed; the recorded reason predates this name."""
        self._failure('snapshot_schedule_clock_invalid',global_scope=True)

    def stop(self, reason='operator_stop'):
        if reason not in {'operator_stop','budget_complete','shutdown'}:
            raise ValueError('explicit graceful stop reason required')
        self._stop_reason, self._stopping = reason, True
        self.queue.close()
        self._wakeup.set()

    async def _disk(self, function, *args):
        future = asyncio.get_running_loop().run_in_executor(self._executor, function, *args)
        while True:
            try:
                return await asyncio.shield(future)
            except asyncio.CancelledError:
                self._cancelled = True
                if not self._stopping:
                    self._failure('worker_cancelled', global_scope=True)
                if future.done():
                    try:
                        return future.result()
                    except asyncio.CancelledError as exc:
                        raise DurabilityUnknown('disk operation cancelled without a confirmed result') from exc

    def _watermarks(self):
        return [dict(stream=asdict(stream), last_submitted_seq=seq,
                     last_durable=self._durable.get(stream)) for stream, seq in sorted(self._submitted.items(), key=lambda value:str(value[0]))]

    def _clock_status(self):
        return dict(submitted=self._clock_submitted,pin=asdict(self._clock.pin),**RETIRED_CLOCK_STATUS)

    def _timing(self, lease, receipt, epoch):
        stamp, valid, _ = self._observation()
        latency = stamp[1]-receipt.monotonic_ns
        try:
            queue_valid = self.queue.health()['clock_valid']
        except Exception:
            queue_valid = False
        valid = (lease.clock_valid and queue_valid and valid and latency >= 0 and
                 stamp[2] == epoch)
        if not valid:
            self._clock_failed = True
        timely = valid and not lease.late and latency < self.queue.limits.max_age_ns
        if not timely:
            self._failure('receive_durable_deadline_or_clock_invalid',global_scope=True)
        return latency if valid else None,timely

    async def _control(self, kind, payload):
        stamp, valid, source = self._observation()
        if not valid:
            self._failure('runtime_clock_invalid', global_scope=True)
        body = canonical(dict(schema='dc.runtime-control/2', kind=kind, venue=self.identity['venue'],
                              control_time_valid=valid, control_time_source=source,
                              timing_basis=TIMING_BASIS,
                              payload=payload))
        record = RawRecord(Receipt(self.identity['capture_id'], self.identity['process_session_id'],
                           'control:runtime:'+self.identity['venue'], self._control_seq, *stamp),
                           self.identity['venue'], self.identity['environment'], 'control', 'runtime_events', 'control',
                           body, self.provenance)
        if len(record.to_bytes()) > self.writer.limits.max_record_bytes:
            raise ValueError('bounded runtime control does not fit writer')
        await self._disk(self.writer.append, record)
        self._control_seq += 1
        self.control_records.append(record.record_id)
        if kind == 'ingress_halted':
            self._failure_control_count += 1

    async def _emergency_control(self):
        stamp, valid, source = self._observation()
        body = canonical(dict(schema='dc.runtime-control/2', kind='writer_unconfirmed',
            venue=self.identity['venue'], control_time_valid=valid,
            control_time_source=source,
            timing_basis=TIMING_BASIS,
            payload=dict(writer_error=self.writer_error, first_failure=self._global_failure,
                         unpersisted_controls=[event for event in self._controls if event is not self._global_failure],
                         watermarks=self._watermarks(), clock=self._clock_status(), unconfirmed_records=len(self._pending))))
        record = RawRecord(Receipt(self.identity['capture_id'], self.identity['process_session_id'],
                           'control:emergency:'+self.identity['venue'], 0, *stamp),
                           self.identity['venue'], self.identity['environment'], 'control', 'runtime_events', 'control',
                           body, self.provenance)
        await self._disk(self.emergency_writer.append, record)
        self.emergency_control_id = record.record_id

    async def _store_clock(self, lease, pending):
        source = RawRecord.from_bytes(lease.payload)
        assessment = await self._disk(partial(self._clock.sample,pending.clock_sample,source,
                                              ingress_ordinal=self.ingress.ordinal))
        latency,timely = self._timing(lease,source.receipt,pending.timing_epoch)
        self.queue.ack(lease)
        self._pending.pop(lease.ordinal)
        if not pending.future.done():
            pending.future.set_result(DurableClockAck(assessment,self._clock.pin,latency,timely))

    async def _store_raw(self, lease):
        """Write every raw record queued before the next clock sample with one fsync."""
        leases = self.queue.expand_lease(lease,max_items=RAW_BATCH_SIZE,max_bytes=4*1024*1024,
            accept=lambda ordinal:self._pending[ordinal].clock_sample is None)
        if any(l.late or not l.clock_valid for l in leases):
            self._failure('persist_backlog_or_clock_invalid',global_scope=True)
        assessment = self._clock.assessment
        if assessment is None:
            raise DurabilityUnknown('clock assessment not committed')
        records = tuple(replace(RawRecord.from_bytes(l.payload),receipt=replace(
            self._pending[l.ordinal].receipt,clock_epoch=assessment.anchor.clock_epoch)) for l in leases)
        stored_batch = await self._disk(self.ingress.append_batch,records)
        acknowledgements = []
        for item,stored in zip(leases,stored_batch):
            request = self._pending[item.ordinal]
            latency,timely = self._timing(item,stored.receipt,request.timing_epoch)
            fields = strict_json(stored.native_fields_json); raw_hash = digest(stored.to_bytes())
            self._durable[stored.receipt.stream_key] = dict(stream=asdict(stored.receipt.stream_key),
                receive_seq=stored.receipt.receive_seq,record_id=stored.record_id,raw_sha256=raw_hash,
                monotonic_ns=stored.receipt.monotonic_ns,receive_utc_ns=stored.receipt.receive_utc_ns,
                clock_epoch=stored.receipt.clock_epoch)
            acknowledgements.append((request,DurableAck(stored.record_id,raw_hash,
                fields['collector_ingress_ordinal'],latency,timely,stored.receipt.clock_epoch)))
        self.queue.ack_batch(leases)
        self._durable_count += len(leases)
        for item,(request,ack) in zip(leases,acknowledgements):
            self._pending.pop(item.ordinal)
            if not request.future.done():request.future.set_result(ack)

    async def run(self):
        if self._started:
            raise LaneStopped('archive lane can run only once per process session')
        self._started = self._running = True
        try:
            while True:
                while self._controls:
                    event = self._controls[0]
                    await self._control('ingress_halted', event)
                    self._controls.popleft()
                if self.queue.queued_count:
                    try:
                        lease = await self.queue.get()
                    except asyncio.CancelledError:
                        self._cancelled = True
                        self._failure('worker_cancelled', global_scope=True)
                        continue
                    pending = self._pending[lease.ordinal]
                    if lease.late or not lease.clock_valid:
                        self._failure('persist_backlog_or_clock_invalid', global_scope=True)
                    if pending.clock_sample is not None:
                        await self._store_clock(lease, pending)
                    else:
                        await self._store_raw(lease)
                    continue
                if self._stopping:
                    break
                self._wakeup.clear()
                try:
                    await self._wakeup.wait()
                except asyncio.CancelledError:
                    self._cancelled = True
                    self._failure('worker_cancelled', global_scope=True)
            if self._pending:
                raise DurabilityUnknown('pending receipts remain outside the owned queue; cannot finalize capture')
            await self._control('capture_stopped', dict(reason=self._stop_reason, watermarks=self._watermarks(),
                                                        clock=self._clock_status(), failures=len(self._failed_connections)+int(self._global_failure is not None)))
            # A final control-time observation can itself discover a clock fault.
            while self._controls:
                event = self._controls[0]
                await self._control('ingress_halted', event)
                self._controls.popleft()
            self.segments = await self._disk(self.writer.finish)
        except Exception as exc:
            self.writer_error = type(exc).__name__
            self._failure('writer_or_control_failure', global_scope=True)
            for pending in self._pending.values():
                if not pending.future.done():
                    pending.future.set_exception(DurabilityUnknown('raw durability unconfirmed; recover the session WAL before retrying'))
            try:
                await self._emergency_control()
            except Exception:
                pass # A fully failed disk cannot promise a durable failure record.
            sys.stderr.write(canonical(dict(event='archive_writer_failure', venue=self.identity['venue'],
                emergency_durable=self.emergency_control_id is not None, unconfirmed_records=len(self._pending))).decode()+'\n')
            # No acknowledgement/release of the unconfirmed volatile tail.
            await self._disk(self.writer.abort)
        finally:
            self._running, self._terminal = False, True
            await self._disk(self.emergency_writer.close)
            self._executor.shutdown(wait=False)
        if self._cancelled:
            raise asyncio.CancelledError
        return self.health()

    def health(self):
        return dict(venue=self.identity['venue'], running=self._running, terminal=self._terminal,
                    timing_basis=TIMING_BASIS,
                    accepting=not self._stopping and not self._terminal, durable_records=self._durable_count,
                    unconfirmed_records=len(self._pending), failed_connections=len(self._failed_connections),
                    venue_failure=None if self._global_failure is None else self._global_failure['reason'],
                    writer_error=self.writer_error, runtime_controls_durable=len(self.control_records),
                    failure_controls_durable=self._failure_control_count+int(self.emergency_control_id is not None),
                    emergency_control_id=self.emergency_control_id, clock=self._clock_status(),segments=len(self.segments))
