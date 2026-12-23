"""Fsync clock measurement bytes before publishing their derived assessment.

Serialized owner API over Journal/SessionWriter. Each stored assessment can be
recomputed from the measurement stored before it; tests do so, and verify-run
does not. This does not fetch OS/NTP measurements or resume a crashed process
identity.
"""
from copy import deepcopy
from dataclasses import asdict, dataclass

from .clock import ClockMonitor, ClockSample
from .contracts import Provenance, RawRecord, Receipt, StreamKey, canonical, digest, integer, sha256, text

SOURCE = 'control:clock-source'
CONTROL = 'control:clock-assessment'
CHANNEL = 'clock_assessments'
DEFAULT_POLICY = dict(sample_interval_ns=60_000_000_000, max_sample_age_ns=60_000_000_000,
                      max_offset_ns=100_000_000, step_tolerance_ns=1_000_000, max_epochs=1024)


@dataclass(frozen=True)
class ClockPin:
    count: int
    head_sha256: str | None
    last_record_id: str | None

    def __post_init__(self):
        integer(self.count,'clock pin count')
        if self.count:
            sha256(self.head_sha256,'clock pin head')
            sha256(self.last_record_id,'clock pin record')
        elif self.head_sha256 is not None or self.last_record_id is not None:
            raise ValueError('empty clock pin cannot claim a head')


def _policy(value):
    policy = dict(DEFAULT_POLICY if value is None else value)
    if set(policy) != set(DEFAULT_POLICY):
        raise ValueError('complete pinned clock policy required')
    ClockMonitor('validate', **policy)
    return policy


def validate_clock_source(source, sample, identity, capture, session, provenance, sequence):
    if not isinstance(source, RawRecord) or not isinstance(sample, ClockSample):
        raise ValueError('typed clock sample and source raw required')
    if ((source.venue,source.environment) != identity or source.provenance != provenance or
            source.receipt != Receipt(capture,session,SOURCE,sequence,sample.utc_ns,sample.monotonic_ns,'measurement') or
            source.kind != 'control' or source.native_product != 'control' or source.channel != 'clock_measurement' or
            source.instrument is not None or source.native_fields_json != b'{}' or digest(source.to_bytes()) != sample.evidence_sha256):
        raise ValueError('clock measurement evidence/namespace mismatch')


def _record(sample, assessment, source, ordinal, policy, sequence, head):
    body = canonical(dict(schema='dc.clock-assessment/2', sequence=sequence, previous_sha256=head,
        policy=policy, sample=asdict(sample), ingress_ordinal=ordinal,
        source_record_id=source.record_id, assessment=asdict(assessment)))
    return RawRecord(Receipt(source.receipt.capture_id,source.receipt.process_session_id,CONTROL,sequence,
        sample.utc_ns,sample.monotonic_ns,assessment.anchor.clock_epoch),source.venue,source.environment,
        'control',CHANNEL,'control',body,source.provenance)


class DurableClock:
    """Only expose an assessment after both measurement and control fsync.

    Failed writes poison the owner: recover bytes offline and start a fresh
    process/session rather than guessing whether either append committed.
    A rejected clock sample also requires a fresh owner; no false recovery.
    max_assessments=None removes the count cap without retaining sample history;
    the monitor still bounds clock epoch history by policy.
    """
    def __init__(self, journal, *, capture_id, process_session_id, provenance, policy=None,
                 max_assessments=10000):
        text(capture_id,'capture'); text(process_session_id,'process session')
        if max_assessments is not None:
            integer(max_assessments,'clock assessment bound',1)
        if not isinstance(provenance,Provenance):
            raise ValueError('typed clock provenance required')
        for connection in (SOURCE,CONTROL):
            if StreamKey(capture_id,process_session_id,connection) in journal.state.positions:
                raise ValueError('clock owner requires fresh process/session streams')
        if hasattr(journal,'descriptor'):
            identity = journal.descriptor['identity']
            if (identity['capture_id'],identity['process_session_id']) != (capture_id,process_session_id):
                raise ValueError('clock owner differs from writer session')
            if journal.descriptor['provenance'] != asdict(provenance):
                raise ValueError('clock owner provenance differs from writer')
        self.journal,self.capture,self.session,self.provenance = journal,capture_id,process_session_id,provenance
        self._policy = _policy(policy)
        self._monitor = ClockMonitor(process_session_id,**self._policy)
        self.max_assessments = max_assessments
        self._pin = ClockPin(0,None,None)
        self._assessment = None
        self.poisoned = False

    @property
    def pin(self):return self._pin

    @property
    def assessment(self):
        """Last fully committed immutable assessment, or None before a sample."""
        return self._assessment

    @property
    def policy(self):
        return dict(self._policy)

    def sample(self, sample, source, *, ingress_ordinal):
        if self.poisoned:
            raise ValueError('clock owner poisoned; recover and start fresh session')
        if self.max_assessments is not None and self._pin.count >= self.max_assessments:
            raise ValueError('clock log bound; checkpoint/session rotation required')
        validate_clock_source(source,sample,self.journal.identity,self.capture,self.session,self.provenance,self._pin.count)
        candidate = deepcopy(self._monitor)
        try:
            assessment = candidate.sample(sample,ingress_ordinal=ingress_ordinal)
        except Exception:
            self.poisoned = True
            raise
        record = _record(sample,assessment,source,ingress_ordinal,self._policy,self._pin.count,self._pin.head_sha256)
        if max(len(source.to_bytes()),len(record.to_bytes())) > self.journal.limits.max_record_bytes:
            raise ValueError('clock evidence/control exceeds writer bound')
        try:
            self.journal.append(source)
            self.journal.append(record)
        except BaseException:
            self.poisoned = True
            raise
        self._monitor,self._assessment = candidate,assessment
        self._pin = ClockPin(self._pin.count+1,digest(record.to_bytes()),record.record_id)
        return assessment
