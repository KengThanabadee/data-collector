"""Read one event run from its folder, however the run ended.

read_run() finds out whether the run ended cleanly, failed, was killed or is still
recording. The data comes from what is committed on the disk, and result.json is
only compared with it. Records that are still only in the write-ahead log are
turned into a normal segment first. Damage is an error that names the file.
"""
from contextlib import contextmanager
from dataclasses import dataclass, replace
import fcntl
import json
import os
from pathlib import Path

from . import RETIRED_TAG
from .binance_capture import EVENT_SCHEMA, SELECTED_SCHEMA
from .contracts import Provenance, RawRecord, canonical, digest, strict_json
from .journal import FRAME, MAGIC, Journal, JournalLimits, _hash_file, _publish_bytes
from .segments import SegmentLimits, _mkdir, iter_segment_records, seal_segment, verify_segment
from .writer import MAX_TERMINAL_BYTES, _archive_root, _check_reference, _context, _opened_bytes, _read_json, _reference

RECORD_START = '{"channel":'  # Every stored record begins with it, because the names are sorted.
RESULT_FIELDS = {'schema', 'profile', 'venue', 'environment', 'status', 'plans', 'topics_seen', 'frames', 'bytes', 'connections',
    'initialized_connections', 'rejected_subscriptions', 'throttled_subscriptions', 'metadata_versions', 'socket_events'}


@dataclass(frozen=True)
class Interval:
    """A stretch of time in which one route was recorded, or in which it had a gap."""
    route: str
    recorded: bool
    start_utc_ns: int
    end_utc_ns: int | None  # None: no record of this run marks the end.
    reason: str | None  # What the recorder noted when the gap began.
    connection_id: str | None  # The connection that was recorded.


@dataclass(frozen=True)
class EventRun:
    root: Path
    ended: str  # 'clean', 'failed', 'killed' or 'recording'
    error: str | None  # Why a failed run failed.
    config: dict
    result: dict | None  # result.json, if the run wrote one.
    provenance: Provenance
    segments: tuple[Path, ...]
    notes: tuple[str, ...]  # What a reader should know, such as where result.json and the disk differ.

    def records(self):
        """Yield every record in the order of the log. Each segment is checked before its first record."""
        positions = {}
        for segment in self.segments:
            _check_segment(segment)
            with _named(segment):
                for record in iter_segment_records(segment):
                    if record.provenance != self.provenance:
                        raise ValueError('raw provenance differs')
                    stream = record.receipt.stream_key
                    if record.receipt.receive_seq != positions.get(stream, -1) + 1:
                        raise ValueError('raw receipt discontinuity')
                    positions[stream] = record.receipt.receive_seq
                    yield record

    def intervals(self, records=None):
        """When each route was recorded and when it had a gap, in the order in which they began.

        Connection attempts that fail one after another are one gap. A caller that has
        read the run already can pass its `capture_control` records.
        """
        rows, current, errors = [], {}, {}
        for record in self.records() if records is None else records:
            if record.channel != 'capture_control':
                continue
            event = strict_json(record.body)
            kind, route = event['event'], event.get('route')
            if kind == 'transport_error':
                errors[route] = event['reason']
            if kind not in ('gap_start', 'gap_end'):
                continue
            recorded, now = kind == 'gap_end', record.receipt.receive_utc_ns
            if route in current:
                last = current[route]
                if rows[last].recorded == recorded:
                    continue
                rows[last] = replace(rows[last], end_utc_ns=now)
            error = errors.pop(route, None)
            current[route] = len(rows)
            rows.append(Interval(route, recorded, now, None, None if recorded else error or event['reason'],
                record.receipt.connection_id if recorded else None))
        return tuple(rows)


def read_run(root):
    """Open an event run. Only a run whose recorder is gone is written to, and only to seal the rest of its log."""
    root = Path(root).resolve()
    result, config = _described(root)
    session = _session(root)
    if session is None:
        return _without_log(root, result, config)
    descriptor = _descriptor(session)
    provenance = Provenance(**descriptor['provenance'])
    _check_origin(root, provenance)
    recording = not (session / 'complete.json').exists() and not _seal_log(root, session, descriptor)
    # A run that ended just now has written its result meanwhile.
    result = None if recording else _result(root)
    failure = _writer_failure(root)
    notes = [] if failure is None else [f'emergency.wal says why the log could not go on: {failure}']
    if recording:
        ended, error = 'recording', None
    elif result is not None:
        ended, error = 'clean' if result['status'] == 'raw_capture_complete' else 'failed', result.get('error')
    else:
        ended, error = ('killed', None) if failure is None else ('failed', 'archive writer failed')
        if (session / 'complete.json').exists():
            notes.append('the recorder closed its log, but result.json is missing: '
                'it was killed at its very end, or it is ending right now')

    segments = []
    for ordinal, reference in enumerate(_committed(session, descriptor)):
        segment = _archive_root(root / 'archive', descriptor) / 'segments' / reference['context_sha256']
        with _named(session / 'committed' / f'{ordinal:08d}.json'):
            _check(segment / 'manifest.json', reference['manifest_sha256'])
        segments.append(segment)
        for tail in strict_json((segment / 'manifest.json').read_bytes())['recovery_evidence']:
            notes.append(_kept_tail(segment / tail['tail_file'], tail))
    if result is not None:
        if Provenance(**result['provenance']) != provenance:
            raise ValueError(f'{root}/result.json and {session}/session.json belong to different runs')
        listed, stored = result['segments'], [str(segment.relative_to(root)) for segment in segments]
        for name in listed:
            if name not in stored:
                raise ValueError(f'result.json lists a segment that is not on the disk: {root / name}')
        if listed != stored:
            difference = f'result.json lists {len(listed)} segments, and {len(stored)} are on the disk'
            if ended == 'clean':
                raise ValueError(f'{difference}: {root}')
            notes.append(difference)
    return EventRun(root, ended, error, config, result, provenance, tuple(segments), tuple(notes))


def _described(root):
    """result.json, if there is one, and config.json of a run kind that this code reads."""
    result = _result(root)
    if result is not None:
        kind = result.get('schema')
        if kind in (EVENT_SCHEMA, SELECTED_SCHEMA) and 'provenance' not in result:
            raise ValueError(_nothing(result))
    elif not root.is_dir():
        raise ValueError(f'no such folder: {root}')
    elif not (root / 'config.json').exists():
        if (root / 'runs').is_dir() or any(root.glob('*/config.json')):
            raise ValueError(f'{root} holds runs; give the folder of one run, runs/<id>')
        raise ValueError(f'no event run in {root}: it holds neither result.json nor config.json; '
            f'an older archive needs the tag {RETIRED_TAG}, see PLANS.md#read-an-older-archive')
    else:
        config = _read(root / 'config.json')
        # The kind of a run without a result follows from its settings, as when it was started.
        kind = (EVENT_SCHEMA if config.get('event_streams') else SELECTED_SCHEMA if config.get('venue') == 'binance'
                else f"of a {config.get('venue')} capture")
    if kind not in (EVENT_SCHEMA, SELECTED_SCHEMA):
        raise ValueError(f'run schema {kind} is retired; verify this run from a checkout of tag {RETIRED_TAG}')
    return result, _read(root / 'config.json')


def _nothing(result):
    return (f"nothing was recorded, because the run failed at its start: {result.get('error')}; "
        'remove the cause and start a new run, see docs/RUNNING.md#how-a-run-ends')


def _without_log(root, result, config):
    """A run whose log never began, or a copy of an ended run without its log."""
    if result is None or not result.get('segments'):
        # The recorder creates emergency.wal after its log has begun.
        if (root / 'emergency.wal').exists() or (root / 'archive').exists():
            raise ValueError(f'missing on the disk: {root}/wal/*/session.json; '
                'without it nothing says which segments the run has')
        if result is None:
            raise ValueError(f'nothing was recorded in {root}: the run is just starting, or it was stopped at its start')
        raise ValueError(_nothing(result))
    provenance = Provenance(**result['provenance'])
    _check_origin(root, provenance)
    segments = tuple((root / name).resolve() for name in result['segments'])
    if len(set(segments)) != len(segments) or not all(segment.is_relative_to(root) for segment in segments):
        raise ValueError(f'{root}/result.json lists a foreign or duplicate segment')
    clean = result['status'] == 'raw_capture_complete'
    return EventRun(root, 'clean' if clean else 'failed', result.get('error'), config, result, provenance, segments,
        ('the log is missing, so the list of segments in result.json could not be compared with it',))


def _result(root):
    """result.json, if the run wrote one. No checksum covers this file, so its fields and its status are looked at."""
    path = root / 'result.json'
    if not path.exists():
        return None
    result = _read(path)
    with _named(path):
        if result.get('schema') in (EVENT_SCHEMA, SELECTED_SCHEMA):
            fields = RESULT_FIELDS | ({'error'} if result.get('status') == 'failed' else set())
            if (root / 'wal').exists() or (root / 'archive').exists():
                fields |= {'provenance', 'segments'}  # A run that failed before it had a log has no such fields.
            if missing := fields - result.keys():
                raise ValueError(f"damaged, it lacks {', '.join(sorted(missing))}")
            if result['status'] not in ('raw_capture_complete', 'failed'):
                raise ValueError(f"damaged, its status is {result['status']!r}")
            if 'provenance' in result:
                Provenance(**result['provenance'])
    return result


def _session(root):
    """The folder of the run's log. session.json appears in it once the recorder holds its lock."""
    found = [path.parent for path in root.glob('wal/*/session.json')]
    if len(found) > 1:
        raise ValueError(f'more than one log in {root}/wal')
    return found[0] if found else None


def _descriptor(session):
    path = session / 'session.json'
    encoded = path.read_bytes()
    descriptor = _read(path)
    with _named(path):
        if canonical(descriptor) != encoded or session.name != digest(canonical(descriptor['identity'])):
            raise ValueError('log identity differs')
    for proof in sorted((session / 'opened').glob('[0-9]*.json')):  # macOS can add files named `._NAME` to a copy.
        with _named(proof):
            if proof.read_bytes() != _opened_bytes(descriptor, int(proof.stem)):
                raise ValueError('does not match session.json')
    return descriptor


def _committed(session, descriptor):
    """The commit references of the finished segments, compared with the log's own closing list."""
    # A run that is recording can add segments and close its log meanwhile, so the order here matters:
    # what is found first may not name more than what is read after it.
    closed = [path for path in (session / 'complete.json', session / 'recovered.json') if path.exists()]
    found = len(list((session / 'committed').glob('[0-9]*.json')))
    references = []
    while (path := session / 'committed' / f'{len(references):08d}.json').exists():
        with _named(path):
            reference = _read_json(path, 2048)
            _check_reference(reference, len(references), descriptor)
        references.append(reference)
    if len(references) < found:
        raise ValueError(f'missing on the disk: {path}')
    for path in closed:
        with _named(path):
            closing = _read_json(path, MAX_TERMINAL_BYTES)
            if closing['session_sha256'] != digest(canonical(descriptor)):
                raise ValueError('does not match session.json')
            if closing['segments'] != references:
                raise ValueError(f"lists {len(closing['segments'])} segments that differ from the "
                    f"{len(references)} in {session / 'committed'}")
    return references


def _seal_log(root, session, descriptor):
    """Turn records that are only in the log into a segment. Return False if the run is still recording.

    The recorder holds owner.lock from before session.json exists until it has closed
    its log, and a run is never resumed. So taking this lock proves that nobody records
    here, and it can never keep a recorder from starting. The lock of the data root would
    prove less and cost more: a newer run may hold it, and `capture` cannot start without it.
    """
    owner = os.open(session / 'owner.lock', os.O_RDONLY | os.O_CREAT, 0o600)
    try:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not (session / 'complete.json').exists():
            ordinal = len(_committed(session, descriptor))
            if _log_has_begun(session, ordinal):
                _seal(root, session, descriptor, ordinal)
        return True
    except BlockingIOError:
        if _recorder_lives(root):
            return False
        raise ValueError(f'another program is reading {root} right now; try again when it is done') from None
    finally:
        os.close(owner)


def _log_has_begun(session, ordinal):
    """Whether the run has a log after its last finished segment. The recorder notes each new log in opened/."""
    path, proof = session / f'{ordinal:08d}.wal', session / 'opened' / f'{ordinal:08d}.json'
    for later in (*session.glob('[0-9]*.wal'), *(session / 'opened').glob('[0-9]*.json')):
        if later.stem > path.stem:
            raise ValueError(f"missing on the disk: {session / 'committed' / proof.name}")
    if proof.exists():
        if not path.exists():
            raise ValueError(f'missing on the disk: {path}')
        return True
    # Without the note, the run can have ended while it created this log.
    return path.exists() and path.stat().st_size >= len(MAGIC)


def _recorder_lives(root):
    """Tell a recorder from another reader: only a recorder holds emergency.wal, from its start to its end."""
    path = root / 'emergency.wal'
    if not path.exists() or path.stat().st_size < len(MAGIC):
        return True  # It is just starting. The header is written under the lock, so leave the file alone before that.
    with path.open('rb') as log:
        try:
            fcntl.flock(log, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def _seal(root, session, descriptor, ordinal):
    """Close one log the way the recorder does. The finished segments stay as they are."""
    path, identity, context = session / f'{ordinal:08d}.wal', descriptor['identity'], _context(descriptor, ordinal)
    archive = _archive_root(root / 'archive', descriptor)
    segment = archive / 'segments' / context.context_id
    finished = (segment / 'manifest.json').exists()
    if finished:
        # Only its commit is missing. Packing it again could give other bytes, because they
        # depend on the zlib build. So this segment is listed as it is, if it is intact.
        _check_segment(segment)
        with _named(segment):
            verify_segment(segment)
    with _named(path), Journal(path, venue=identity['venue'], environment=identity['environment'],
            limits=JournalLimits(**descriptor['journal_limits'])) as journal:
        shortened = any(session.glob(f'{path.name}.recovery-*.json'))  # An earlier reader took a cut-off write out of it.
        if not journal.state.records and journal.state.reason is None and not shortened:
            return
        _check_end(path, journal.state)
        if finished:
            if _read(segment / 'manifest.json')['wal'] != journal.freeze(context.context_id):
                raise ValueError(f'differs from its finished segment {segment}')
        else:
            journal.recover_tail()
            segment = seal_segment(journal, archive, context, limits=SegmentLimits(**descriptor['segment_limits']))
        _mkdir(session / 'committed')
        _publish_bytes(session / 'committed' / f'{ordinal:08d}.json', canonical(_reference(segment, ordinal)))


def _check_end(path, state):
    """Refuse a log that was damaged. A write that was cut off at its very end is no damage."""
    if state.reason is None:
        return
    with path.open('rb') as log:
        log.seek(state.valid_bytes)
        if _cut_off(state.reason, log.read()):
            return
    raise ValueError(f'damaged at byte {state.valid_bytes}, after {state.records} intact records '
        f'({state.reason}); this file was left as it is')


def _kept_tail(path, tail):
    """Describe the bytes that a recovery took out of the log. The script of older versions did that with damage too."""
    _check(path, tail['tail_sha256'])
    rest = path.read_bytes()
    if not _cut_off(tail['reason'], rest):
        raise ValueError(f"{path}: an earlier recovery took these {len(rest)} bytes out of the log. They are damage "
            f"({tail['reason']}) and no unfinished write, so intact records can be among them")
    what = (f"the last write was cut off ({tail['reason']}): its {len(rest)} bytes" if rest.strip(b'\0')
        else f'the log ends in {len(rest)} zero bytes, as a power cut can leave them: they')
    return f'{what} are no complete record and are kept in {path}'


def _cut_off(reason, rest):
    """Tell a write that was cut off from damage, by the bytes behind the last good record.

    A kill can only leave the first part of one record. A complete record in these bytes
    means damage, and leaving them out would lose records without a word. Its length and checksum
    can be what is damaged, so the search goes by its text. Zeros alone hold no record: a power
    cut can leave them, when the file had grown before its data reached the disk.
    """
    if not rest.strip(b'\0'):
        return True
    rest = rest.decode('latin-1')  # One character for each byte.
    if not reason.startswith('truncated_') or not RECORD_START.startswith(rest[FRAME.size:FRAME.size + len(RECORD_START)]):
        return False
    at = rest.find(RECORD_START, FRAME.size)
    while at >= 0:
        try:
            if 'record_id' in json.JSONDecoder().raw_decode(rest, at)[0]:
                return False
        except ValueError:
            pass  # This record is cut off.
        at = rest.find(RECORD_START, at + 1)
    return True


def _writer_failure(root):
    """What the recorder wrote to its second log when it could not go on with the first one."""
    path = root / 'emergency.wal'
    frame = path.read_bytes()[len(MAGIC):] if path.exists() else b''
    if not frame:
        return None
    length, checksum = FRAME.unpack(frame[:FRAME.size].ljust(FRAME.size, b'\0'))
    body = frame[FRAME.size:FRAME.size + length]
    if digest(body) != checksum.hex():
        return 'its record is incomplete'
    return strict_json(RawRecord.from_bytes(body).body)['payload']['writer_error']


def _check_origin(root, provenance):
    """Bind the run to its stored settings and collector code."""
    _check(root / 'config.json', provenance.config_sha256)
    source = root / 'source' / provenance.source_sha256
    _check(source / 'manifest.json', provenance.source_sha256)
    for name, checksum in _read(source / 'manifest.json')['files'].items():
        if Path(name).name != name:
            raise ValueError(f'unsafe file name in {source}/manifest.json')
        _check(source / name, checksum)


def _check_segment(segment):
    """Compare each file of a segment with the manifest."""
    manifest = _read(segment / 'manifest.json')
    with _named(segment / 'manifest.json'):
        files = {'context.json': manifest['context_sha256'], 'records.jsonl.gz': manifest['archive_sha256']}
        for tail in manifest['recovery_evidence']:
            files |= {tail['marker']: tail['marker_sha256'], tail['tail_file']: tail['tail_sha256']}
    for name, checksum in files.items():
        _check(segment / name, checksum)


def _check(path, checksum):
    if not path.exists():
        raise ValueError(f'missing on the disk: {path}')
    if _hash_file(path) != checksum:
        raise ValueError(f'checksum differs: {path}')


def _read(path):
    with _named(path):
        return strict_json(path.read_bytes())


@contextmanager
def _named(path):
    """Say in which file an error was found."""
    try:
        yield
    except (ValueError, KeyError, TypeError) as exc:
        raise ValueError(f'{path}: {exc}') from exc
