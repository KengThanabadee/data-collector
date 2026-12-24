"""One reader for every event run: clean, failed, killed or still recording.

Every run folder here is written by the real capture code against a fake venue.
"""
import asyncio
import base64
from dataclasses import replace
import fcntl
from functools import partial
import gzip
import itertools
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import aiohttp

from data_collector.app import _bind_root
from data_collector.config import load
from data_collector.contracts import RawRecord, canonical, digest, strict_json
from data_collector.journal import FRAME, MAGIC, Journal, _publish_bytes
from data_collector.minute_files import utc
from data_collector.runreader import read_run
from data_collector.segments import iter_segment_records, seal_segment
from data_collector.writer import SessionWriter, _lock, recover_session
from tests.helpers import (BINANCE, BYBIT, BYBIT_LIQUIDATION, CONFIG, FIXTURES, PUSHES, BinanceEventSession,
    BybitEventSession, EventCommands, EventRuns, liquidation_push)


# What the venue sends to a capture that will be killed. PUSHES[:4] fill two segments, and the rest stays in the log.
KILLED_PUSHES = [*PUSHES, liquidation_push(5), liquidation_push(6), liquidation_push(7, 300_000)]
SAVED_PUSHES = KILLED_PUSHES[:-1]
# A capture into the data root argv[1]. It dies at the place argv[2]:
#   'record'       in the middle of writing the last push
#   '0000000N.wal' when it has created this log and not yet written its first bytes
#   'commit'       when the first segment is finished and not yet listed in committed/
KILLED_CAPTURE = '''import asyncio, base64, os, signal, sys, time
from dataclasses import replace
from pathlib import Path
from data_collector import writer
from data_collector.config import load
from data_collector.journal import MAGIC, Journal
from tests.helpers import BINANCE, EventCommands, EventRuns
from tests.test_dc_runreader import KILLED_PUSHES
root, place = sys.argv[1:]
last, write = base64.b64encode(KILLED_PUSHES[-1]), Journal._write_all
def die(*args):
    os.kill(os.getpid(), signal.SIGKILL)
    time.sleep(60)  # The signal can arrive a moment later, and nothing more may be written until then.
def write_or_die(journal, data):
    if place == 'record' and last in bytes(data):
        write(journal, data[:100_000])
        die()
    if place == journal.path.name and data == MAGIC:
        die()
    write(journal, data)
Journal._write_all = write_or_die
if place == 'commit':
    writer._reference = die
case = EventRuns()
case.offset = case.reads = 0
case.config = replace(load(BINANCE), data_root=Path(root), raw_segment_bytes=1024 * 1024)
case.session = EventCommands.binance_session(KILLED_PUSHES)
asyncio.run(case.capture())
'''


def setUpModule():
    """Data roots with a killed run, by the place where it died. Each is made once, and the tests copy it."""
    global KILLED
    KILLED = Path(unittest.enterModuleContext(tempfile.TemporaryDirectory()))


def killed_run(data_root, place='record'):
    """Copy the data root of a capture that was killed at this place; return the folder of its run."""
    original = KILLED / place
    if not original.exists():
        process = subprocess.run([sys.executable, '-c', KILLED_CAPTURE, str(original), place], cwd=CONFIG.parent, timeout=60)
        if process.returncode != -signal.SIGKILL:
            raise AssertionError(process)
    shutil.copytree(original, data_root)
    root, = Path(data_root).glob('runs/*')
    return root


class OtherZlib(gzip.GzipFile):
    """Compresses to other bytes, as another zlib build can."""
    def __init__(self, filename=None, mode=None, compresslevel=9, fileobj=None, mtime=None):
        super().__init__(filename, mode, 1, fileobj, mtime)


def files(root):
    """Every file under a folder with its content."""
    return {str(path.relative_to(root)): path.read_bytes() for path in Path(root).rglob('*') if path.is_file()}


def log_records(log):
    """The complete records of one log file, encoded, in order."""
    content, records, at = log.read_bytes(), [], len(MAGIC)
    while at < len(content) and (end := at + FRAME.size + FRAME.unpack_from(content, at)[0]) <= len(content):
        records.append(content[at + FRAME.size:end])
        at = end
    return records


def write_log(log, records, rest=b''):
    """Write a log file whose lengths and checksums are right, and `rest` behind its last record."""
    frames = [FRAME.pack(len(record), bytes.fromhex(digest(record))) + record for record in records]
    log.write_bytes(MAGIC + b''.join(frames) + rest)


def edit_result(root, **changes):
    path = Path(root) / 'result.json'
    path.write_bytes(canonical(strict_json(path.read_bytes()) | changes))


class RunReading(EventCommands):
    def export(self, root, name='events.jsonl'):
        """Run `verify-run --export`; return its exit code, its output and the exported records."""
        target = self.root.parent / name
        target.unlink(missing_ok=True)
        code, report = self.command('verify-run', str(root), '--export', str(target))
        lines = target.read_bytes().splitlines() if target.exists() else None
        return code, report, None if lines is None else [RawRecord.from_bytes(line) for line in lines]

    def pushes(self, records):
        """The pushes of a filled or killed run among the records, in order."""
        return [record.body for record in records if record.body in KILLED_PUSHES]


class ReadRunTests(RunReading, unittest.TestCase):
    def test_a_clean_run_gives_its_records_its_connection_times_and_its_ending(self):
        self.session = BybitEventSession()
        code, captured = self.capture(BYBIT)
        self.assertEqual(code, 0, captured)
        root = Path(captured['root'])
        before = files(root)
        run = read_run(root)
        self.assertEqual((run.ended, run.error, run.notes), ('clean', None, ()))
        records = list(run.records())
        self.assertEqual([record.to_bytes() for record in records],
            [record.to_bytes() for name in captured['segments'] for record in iter_segment_records(root / name)])

        for route in ('linear', 'option'):
            start, live, end = [row for row in run.intervals() if row.route == route]
            self.assertEqual([(row.recorded, row.reason) for row in (start, live, end)],
                [(False, 'connection_start'), (True, None), (False, 'connection_end')])
            self.assertEqual((start.end_utc_ns, live.end_utc_ns, end.end_utc_ns), (live.start_utc_ns, end.start_utc_ns, None))
            self.assertLess(start.start_utc_ns, live.start_utc_ns)
            self.assertLess(live.start_utc_ns, live.end_utc_ns)
            self.assertIn(live.connection_id, {record.receipt.connection_id for record in records})
        self.assertEqual(files(root), before)

    def test_a_run_that_failed_at_its_segment_limit_gives_back_every_record(self):
        """The real limit is 10,000 segments, about 7 days."""
        self.session = self.binance_session(PUSHES)
        with patch('data_collector.rawrun.SessionWriter', partial(SessionWriter, max_segments=2)), patch('sys.stderr'):
            code, captured = self.capture(BINANCE, duration_seconds='0', raw_segment_bytes='1048576')
        self.assertEqual((code, captured['error'], captured['segments']), (1, 'ValueError: archive writer failed', []))

        code, report, records = self.export(captured['root'])
        self.assertEqual((code, report['archive_verified'], report['capture_status']), (0, True, 'failed'), report)
        self.assertFalse(report['feed_plan_initialization_verified'])
        self.assertEqual(report['capture_error'], 'ValueError: archive writer failed')
        self.assertIn('result.json lists 0 segments, and 2 are on the disk', report['notes'])
        self.assertEqual(self.pushes(records), PUSHES[:4])  # The fifth found no room and was never written.
        self.assertEqual(report['records'], len(records))

    def test_a_message_of_an_unknown_kind_ends_the_run_and_every_message_comes_back(self):
        unknown = b'{"op":"heartbeat","success":true,"conn_id":"linear-test"}'
        self.session = BybitEventSession()
        self.session.linear_control = unknown
        code, captured = self.capture(BYBIT, duration_seconds='0')
        self.assertEqual((code, captured['status']), (1, 'failed'), captured)
        code, report, records = self.export(captured['root'])
        self.assertEqual((code, report['archive_verified'], report['capture_status']), (0, True, 'failed'), report)
        self.assertRegex(report['capture_error'], 'unplanned Bybit linear')
        self.assertTrue([note for note in report['notes'] if 'unknown kind' in note and 'unplanned Bybit linear' in note])
        bodies = [record.body for record in records]
        self.assertEqual(bodies[bodies.index(unknown) + 1], BYBIT_LIQUIDATION)

    def test_a_write_that_took_too_long_ends_the_run_and_the_written_message_comes_back(self):
        """The recorder counts a message only once it was saved in time, so the disk holds more than it counted."""
        write = SessionWriter.append_batch
        def slow(writer, records):
            result = write(writer, records)
            if any(record.body == PUSHES[0] for record in records):
                self.offset += 6_000_000_000
            return result
        self.session = self.binance_session(PUSHES[:1])
        with patch.object(SessionWriter, 'append_batch', slow):
            code, captured = self.capture(BINANCE, duration_seconds='0')
        self.assertEqual((code, captured['status']), (1, 'failed'), captured)
        code, report, records = self.export(captured['root'])
        self.assertEqual((code, report['capture_status']), (0, 'failed'), report)
        self.assertEqual(self.pushes(records), PUSHES[:1])
        self.assertEqual(report['ws_messages'], 3)
        self.assertIn(f"result.json counted {captured['frames']} frames, and the archive holds 3", report['notes'])

    def test_fewer_messages_on_the_disk_than_a_failed_run_counted_is_damage(self):
        self.session = BinanceEventSession()
        self.session.reject = True
        code, captured = self.capture(BINANCE, duration_seconds='0')
        self.assertEqual((code, captured['frames']), (1, 1), captured)
        for changes, message in ((dict(frames=2), 'result.json counted 2 frames, and the archive holds 1'),
                (dict(frames=1, topics_seen=['!forceOrder@arr']), 'result.json names more topics')):
            edit_result(captured['root'], **changes)
            code, report, records = self.export(captured['root'])
            self.assertEqual((code, records), (1, None))
            self.assertRegex(report['error'], message)

    def test_a_killed_run_ends_at_its_last_complete_record_and_reads_the_same_twice(self):
        root = killed_run(self.root)
        self.assertFalse((root / 'result.json').exists())
        code, report, records = self.export(root)
        self.assertEqual((code, report['archive_verified'], report['capture_status']), (0, True, 'killed'), report)
        self.assertFalse(report['feed_plan_initialization_verified'])
        self.assertIsNone(report['capture_error'])
        self.assertEqual(self.pushes(records), SAVED_PUSHES)  # The last three were only in the log.

        # Nobody saw the end, so it is unknown; the data ends at the last record.
        live = report['intervals'][-1]
        self.assertEqual((live['route'], live['recorded'], live['end_utc']), ('market', True, None))
        self.assertEqual(report['last_record_utc'], utc(records[-1].receipt.receive_utc_ns / 1e9))
        self.assertEqual(read_run(root).intervals()[-1].end_utc_ns, None)

        # The unfinished write is no record. It is reported and kept.
        cut, = [note for note in report['notes'] if 'cut off' in note]
        kept = Path(cut.split(' are kept in ')[1]).read_bytes()
        self.assertEqual(len(kept), 36 + 100_000)  # The header of the record, and the part that was written.
        self.assertIn('100036 bytes', cut)

        before = files(root)
        code, again, _ = self.export(root, 'again.jsonl')
        self.assertEqual((code, again), (0, report))
        self.assertEqual((self.root.parent / 'again.jsonl').read_bytes(), (self.root.parent / 'events.jsonl').read_bytes())
        self.assertEqual(files(root), before)

    def test_the_cause_of_a_failed_log_is_known_before_the_result_is_written(self):
        """A failed run can need seconds to close its sockets and write result.json."""
        early = self.read_before_the_result()
        self.session = self.binance_session(PUSHES)
        with early, patch('data_collector.rawrun.SessionWriter', partial(SessionWriter, max_segments=2)), patch('sys.stderr'):
            code, captured = self.capture(BINANCE, duration_seconds='0', raw_segment_bytes='1048576')
        (code, report, records), = self.early
        self.assertEqual((code, report['capture_status'], report['capture_error']), (0, 'failed', 'archive writer failed'), report)
        self.assertIn('emergency.wal says why the log could not go on: JournalFull', report['notes'])
        self.assertEqual(self.pushes(records), PUSHES[:4])
        self.assertEqual(self.export(captured['root'])[2], records)

    def test_a_closed_log_without_a_result_is_read_with_its_end(self):
        self.session = BinanceEventSession()
        with self.read_before_the_result():
            code, captured = self.capture(BINANCE)
        self.assertEqual(code, 0, captured)
        (code, report, records), = self.early
        self.assertEqual((code, report['capture_status']), (0, 'killed'), report)
        self.assertRegex(' '.join(report['notes']), 'closed its log.*result.json is missing')
        self.assertEqual([row['recorded'] for row in report['intervals']], [False, True, False])
        self.assertIsNotNone(report['intervals'][1]['end_utc'])
        code, report, again = self.export(captured['root'], 'again.jsonl')
        self.assertEqual((code, report['capture_status'], again), (0, 'raw_capture_complete', records))

    def test_reading_never_keeps_the_next_run_from_starting(self):
        killed, starts = killed_run(self.root), []
        config = replace(load(BINANCE), data_root=self.root)
        def start_a_run(path, data):
            os.close(_bind_root(config))  # The first step of every capture; it fails when the data root is taken.
            starts.append(path.name)
            _publish_bytes(path, data)
        with patch('data_collector.runreader._publish_bytes', start_a_run):
            code, report = self.command('verify-run', str(killed))
        self.assertEqual((code, starts), (0, ['00000002.json']), report)

    def test_two_readers_of_a_killed_run_do_not_take_each_other_for_a_recorder(self):
        killed = killed_run(self.root)
        session, = killed.glob('wal/*')
        before = files(killed)
        other = _lock(session)
        try:
            code, report = self.command('verify-run', str(killed))
        finally:
            os.close(other)
        self.assertEqual(code, 1)
        self.assertRegex(report['error'], 'another program is reading .* right now')
        self.assertEqual(files(killed), before)
        self.assertEqual(self.command('verify-run', str(killed))[0], 0)

    def read_before_the_result(self):
        """Read each run at the last moment before its result.json appears; the answers are in self.early."""
        self.early = []
        def publish(path, data):
            if path.name == 'result.json':
                self.early.append(self.export(path.parent, 'early.jsonl'))
            _publish_bytes(path, data)
        return patch('data_collector.binance_capture._publish_bytes', publish)


class UnfinishedRunTests(RunReading, unittest.TestCase):
    """A run that was cut off at any place is read as far as it was saved."""
    def test_a_run_killed_while_it_created_its_next_log_keeps_its_finished_segments(self):
        root = killed_run(self.root, '00000001.wal')
        self.assertEqual([path.stat().st_size for path in root.glob('wal/*/00000001.wal')], [0])
        code, report, records = self.export(root)
        self.assertEqual((code, report['capture_status']), (0, 'killed'), report)
        self.assertEqual(self.pushes(records), KILLED_PUSHES[:2])

    def test_a_run_that_was_killed_at_its_start_recorded_nothing(self):
        root = killed_run(self.root, '00000000.wal')
        code, report, records = self.export(root)
        self.assertEqual((code, records), (1, None), report)
        self.assertRegex(report['error'], f'nothing was recorded in {root}: the run was killed before')

    def test_a_finished_segment_is_never_packed_again(self):
        """Compressed bytes depend on the zlib build, which can differ where a killed run is read."""
        root = killed_run(self.root, 'commit')
        manifest, = root.glob('archive/**/manifest.json')
        self.assertEqual(list(root.glob('wal/*/committed/*')), [])
        before = files(root)
        with patch('gzip.GzipFile', OtherZlib):
            code, report, records = self.export(root)
        self.assertEqual((code, report['capture_status']), (0, 'killed'), report)
        self.assertEqual(self.pushes(records), KILLED_PUSHES[:2])
        self.assertEqual({name: content for name, content in files(root).items() if name in before}, before)
        self.assertEqual(list(root.glob('archive/**/manifest.json')), [manifest])

    def test_a_reader_that_is_interrupted_leaves_a_run_that_reads_the_same(self):
        expected = self.export(killed_run(self.root), 'expected.jsonl')
        recover_tail = Journal.recover_tail
        for stage in ('after_tail', 'after_marker', 'after_truncate',  # Of the cut-off write, then of the segment.
                'after_seal', 'after_compression', 'after_archive', 'after_manifest'):
            with self.subTest(stage=stage):
                root = killed_run(self.root.parent / stage)
                def interrupt(reached):
                    if reached == stage:
                        raise OSError('the reader stops here')
                with (patch.object(Journal, 'recover_tail', lambda journal: recover_tail(journal, checkpoint=interrupt)),
                        patch('data_collector.runreader.seal_segment', partial(seal_segment, checkpoint=interrupt))):
                    code, report, _ = self.export(root)
                self.assertEqual((code, report['error']), (1, 'the reader stops here'))
                code, report, records = self.export(root, f'{stage}.jsonl')
                self.assertEqual((code, records), (0, expected[2]), report)
                self.assertEqual(report['notes'][0].split(' are kept in ')[0], expected[1]['notes'][0].split(' are kept in ')[0])

    def test_a_log_that_ends_in_zeros_is_read_up_to_its_last_record(self):
        """A power cut can leave them, when the file had grown before its data reached the disk. They hold no record."""
        root = killed_run(self.root)
        log, = root.glob('wal/*/00000002.wal')
        write_log(log, log_records(log), bytes(4096))
        first = self.export(root)
        self.assertEqual((first[0], first[1].get('capture_status')), (0, 'killed'), first[1])
        self.assertEqual(self.pushes(first[2]), SAVED_PUSHES)
        self.assertRegex(' '.join(first[1]['notes']), 'the log ends in 4096 zero bytes')
        self.assertEqual(self.export(root), first)

    def test_files_that_macos_adds_to_a_copy_are_passed_over(self):
        """On an exFAT disk and in a tar archive, macOS keeps a second file `._NAME` beside each file."""
        self.session = BybitEventSession()
        code, captured = self.capture(BYBIT)
        self.assertEqual(code, 0, captured)
        for root in (Path(captured['root']), killed_run(self.root.parent / 'killed')):
            copy = root.with_name('copy')
            shutil.copytree(root, copy)
            for name in files(copy):
                (copy / name).with_name('._' + Path(name).name).write_bytes(b'\0\5\x16\7AppleDouble')
            expected = self.export(root, 'expected.jsonl')
            self.assertEqual(expected[0], 0, expected[1])
            code, report, records = self.export(copy)
            self.assertEqual((code, report.get('capture_status'), records),
                (0, expected[1]['capture_status'], expected[2]), report)

    def test_a_run_that_the_old_recovery_script_finished_reads_the_same(self):
        expected = self.export(killed_run(self.root), 'expected.jsonl')
        root = killed_run(self.root.parent / 'recovered')
        session, = root.glob('wal/*')
        recover_session(session, root / 'archive')
        before = files(root)
        code, report, records = self.export(root)
        self.assertEqual((code, report['capture_status'], records), (0, 'killed', expected[2]), report)
        self.assertEqual(files(root), before)

    def test_a_disk_write_that_failed_ends_the_run_and_the_records_before_it_come_back(self):
        write, last = Journal._write_all, base64.b64encode(PUSHES[-1])
        def full_disk(journal, data):
            if last in bytes(data):
                write(journal, data[:100_000])
                raise OSError('no space left on device')
            write(journal, data)
        self.session = self.binance_session(PUSHES)
        with patch.object(Journal, '_write_all', full_disk), patch('sys.stderr'):
            code, captured = self.capture(BINANCE, duration_seconds='0', raw_segment_bytes='1048576')
        self.assertEqual((code, captured['error']), (1, 'ValueError: archive writer failed'))
        interrupted = self.root.parent / 'interrupted'
        shutil.copytree(captured['root'], interrupted)
        code, report, records = self.export(captured['root'])
        self.assertEqual((code, report['capture_status'], report['capture_error']),
            (0, 'failed', 'ValueError: archive writer failed'), report)
        self.assertIn('emergency.wal says why the log could not go on: OSError', report['notes'])
        self.assertIn('100036 bytes', ' '.join(report['notes']))
        self.assertEqual(self.pushes(records), PUSHES[:4])

        # A first reader that stopped after it had shortened the log. No record is left in this log then.
        recover_tail = Journal.recover_tail
        def stop(stage):
            if stage == 'after_truncate':
                raise OSError('the reader stops here')
        with patch.object(Journal, 'recover_tail', lambda journal: recover_tail(journal, checkpoint=stop)):
            self.assertEqual(self.export(interrupted)[0], 1)
        code, again, same = self.export(interrupted)
        self.assertEqual((code, same), (0, records), again)
        self.assertIn('100036 bytes', ' '.join(again['notes']))

    def test_a_run_whose_first_write_failed_recorded_nothing(self):
        write = Journal._write_all
        def full_disk(journal, data):
            if journal.path.name == '00000000.wal' and data != MAGIC:
                write(journal, data[:10])
                raise OSError('no space left on device')
            write(journal, data)
        self.session = BinanceEventSession()
        with patch.object(Journal, '_write_all', full_disk), patch('sys.stderr'):
            code, captured = self.capture(BINANCE, duration_seconds='0')
        self.assertEqual(code, 1, captured)
        code, report, records = self.export(captured['root'])
        self.assertEqual((code, records), (1, None), report)
        self.assertRegex(report['error'], 'nothing was recorded in .*failed .ValueError: archive writer failed. before')

    def test_an_older_run_is_read_however_it_ended(self):
        """The golden run was written by the tagged code, the last one that captured this kind."""
        clean = self.root.parent / 'clean'
        shutil.copytree(FIXTURES / 'golden' / 'binance-selected', clean)
        run = read_run(clean)
        self.assertEqual((run.ended, run.error, run.notes), ('clean', None, ()))
        self.assertEqual(run.result['schema'], 'dc.binance-selected/1')
        self.assertEqual({(row.route, row.recorded) for row in run.intervals()},
            {(route, recorded) for route in ('public', 'market') for recorded in (True, False)})
        expected = self.export(clean, 'expected.jsonl')
        self.assertEqual((expected[0], len(expected[2])), (0, 31))

        # The same run as a kill before the first segment would have left it: everything is in the log only.
        killed = self.root.parent / 'killed'
        shutil.copytree(FIXTURES / 'golden' / 'binance-selected', killed)
        session, = killed.glob('wal/*')
        shutil.rmtree(killed / 'archive')
        shutil.rmtree(session / 'committed')
        for path in (killed / 'result.json', session / 'complete.json', session / '00000000.wal.sealed.json'):
            path.unlink()
        code, report, records = self.export(killed)
        self.assertEqual((code, report['capture_status'], records), (0, 'killed', expected[2]), report)

    def test_a_killed_run_of_a_retired_kind_is_refused_and_not_written_to(self):
        root = killed_run(self.root)
        config = strict_json((root / 'config.json').read_bytes())
        (root / 'config.json').write_bytes(canonical(config | dict(venue='deribit', event_streams=False)))
        before = files(root)
        code, report, _ = self.export(root)
        self.assertEqual(code, 1)
        self.assertRegex(report['error'], 'retired.*pre-cleanup-2026-11')
        self.assertEqual(files(root), before)


class DamagedRunTests(RunReading, unittest.TestCase):
    """Damage is an error that names the file, never a shorter answer."""
    def assert_refused(self, root, message, *, unchanged=False):
        """verify-run fails with this message, also without --export, and leaves no export behind."""
        before, beside = files(root), set(self.root.parent.iterdir()) - {self.root.parent / 'events.jsonl'}
        code, report, records = self.export(root)
        self.assertEqual(code, 1, report)
        self.assertRegex(report['error'], message)
        self.assertIsNone(records)
        self.assertEqual(set(self.root.parent.iterdir()), beside)
        if unchanged:
            self.assertEqual(files(root), before)
        code, report = self.command('verify-run', str(root))
        self.assertEqual(code, 1)
        self.assertRegex(report['error'], message)

    def failed_run(self):
        """A run that failed after its first segments; its log was closed, so result.json lists them all."""
        self.session = self.binance_session([*PUSHES, b'{"stream":"unknown"}'])
        code, captured = self.capture(BINANCE, duration_seconds='0', raw_segment_bytes='1048576')
        self.assertEqual((code, len(captured['segments'])), (1, 3), captured)
        return Path(captured['root']), captured

    def test_a_changed_byte_in_the_unfinished_log_is_an_error_and_nothing_is_written(self):
        """A kill only cuts the end off. Records behind a damaged one are intact, so they may not get lost unseen."""
        original = killed_run(self.root)
        log, = original.glob('wal/*/00000002.wal')
        frames, at, content = [], len(MAGIC), log.read_bytes()
        while at + FRAME.size + FRAME.unpack_from(content, at)[0] <= len(content):
            frames.append(at)
            at += FRAME.size + FRAME.unpack_from(content, at)[0]
        self.assertGreaterEqual(len(frames), 3)
        # Which bytes change, and by which bit. A length that points behind the end looks like a write that was cut off.
        places = dict(checksum=([10], 1), body=([500], 1), length=([1], 1), length_smaller=([3], 1),
            length_behind_the_end=([1], 0x10), length_behind_the_end_and_body=([1, 500], 0x10))
        for ending, end in (('cut off', len(content)), ('at a record', at)):
            for number, (name, (offsets, bit)) in itertools.product((0, -1), places.items()):
                if number == -1 and len(offsets) == 2:
                    continue  # Nothing intact is left to find then.
                with self.subTest(ending=ending, record=number, place=name):
                    changed = bytearray(content[:end])
                    for offset in offsets:
                        changed[frames[number] + offset] ^= bit
                    log.write_bytes(changed)
                    self.assert_refused(original, '00000002.wal: damaged at byte [0-9]+', unchanged=True)
        log.write_bytes(content[:4])
        self.assert_refused(original, '00000002.wal: unknown or truncated journal header', unchanged=True)
        log.write_bytes(content)
        self.assertEqual(self.pushes(self.export(original)[2]), SAVED_PUSHES)

    def test_damage_at_the_start_of_the_last_record_is_no_cut_off_write(self):
        """A kill leaves the beginning of the record as it was written."""
        root = killed_run(self.root)
        log, = root.glob('wal/*/00000002.wal')
        *records, last = log_records(log)
        frame = FRAME.pack(len(last), bytes.fromhex(digest(last))) + last
        for name, rest in (('overwritten', b'\0\x7f\0\0' + bytes(range(56)) + frame[60:]), ('removed', frame[:2] + frame[22:])):
            with self.subTest(name):
                write_log(log, records, rest)
                self.assert_refused(root, '00000002.wal: damaged at byte [0-9]+', unchanged=True)

    def test_a_run_that_the_old_recovery_script_cut_short_is_refused(self):
        """The script cut the log at the first damaged record. The intact records behind it are only in the file it kept."""
        original = killed_run(self.root)
        log, = original.glob('wal/*/00000002.wal')
        records = log_records(log)
        first_end = len(MAGIC) + FRAME.size + len(records[0])
        last_end = len(MAGIC) + sum(FRAME.size + len(record) for record in records)
        for number, (name, places) in enumerate({
                'one byte in the first record': [len(MAGIC) + 500],
                'the last byte of the last whole record': [last_end - 1],
                'the length and the last byte of the first record': [len(MAGIC), first_end - 1]}.items()):
            with self.subTest(name):
                root = self.root.parent / f'script-{number}'
                shutil.copytree(original, root)
                copy = root / log.relative_to(original)
                changed = bytearray(copy.read_bytes())
                for place in places:
                    changed[place] ^= 1
                copy.write_bytes(changed)
                recover_session(copy.parent, root / 'archive')
                kept, = root.glob('archive/**/*.tail-*.bin')
                self.assert_refused(root, f'{kept}: .*damage', unchanged=True)

    def test_a_record_that_does_not_belong_here_is_refused(self):
        root = killed_run(self.root)
        log, = root.glob('wal/*/00000002.wal')
        original, records = log.read_bytes(), log_records(log)
        stranger = RawRecord.from_bytes(records[-1])
        stranger = replace(stranger, provenance=replace(stranger.provenance, universe_sha256='f' * 64)).to_bytes()
        for number, (changed, message) in enumerate(((records[1:], 'raw receipt discontinuity'),
                ([*records[:-1], stranger], 'raw provenance differs'))):
            with self.subTest(message):
                copy = self.root.parent / str(number)
                shutil.copytree(root, copy)
                write_log(copy / log.relative_to(root), changed)
                self.assert_refused(copy, message)
        self.assertEqual(log.read_bytes(), original)

    def test_a_finished_segment_is_listed_only_when_it_is_intact_and_equals_its_log(self):
        root = killed_run(self.root, 'commit')
        log, = root.glob('wal/*/00000000.wal')
        for name, message in (('records.jsonl.gz', 'checksum differs: {path}'), ('manifest.json', '{path.parent}')):
            with self.subTest(damaged=name):
                path, = root.glob(f'archive/**/{name}')
                content = path.read_bytes()
                changed = bytearray(content)
                changed[len(changed) // 2] ^= 1
                path.write_bytes(changed)
                self.assert_refused(root, message.format(path=path), unchanged=True)
                path.write_bytes(content)
        write_log(log, log_records(log)[:-1])
        log.with_name('00000000.wal.sealed.json').unlink()
        self.assert_refused(root, '00000000.wal: differs from its finished segment')
        self.assertEqual(list(root.glob('wal/*/committed/*')), [])

    def test_changed_settings_or_code_are_found_before_the_log_is_packed(self):
        root = killed_run(self.root)
        for pattern in ('config.json', 'source/*/runreader.py'):
            with self.subTest(file=pattern):
                path, = root.glob(pattern)
                content = path.read_bytes()
                path.write_bytes(content.replace(b'a', b'b', 1) if pattern != 'config.json'
                    else content.replace(b'"warmup_timeout_seconds"', b'"warmup_timeout_secondz"'))
                self.assert_refused(root, f'checksum differs: {path}', unchanged=True)
                path.write_bytes(content)

    def test_a_changed_byte_in_result_json_is_named(self):
        """This file has no checksum, so its fields and its status say whether it is what the recorder wrote."""
        self.session = BybitEventSession()
        code, captured = self.capture(BYBIT)
        self.assertEqual(code, 0, captured)
        failed, _ = self.failed_run()
        unused = {'root', 'schema', 'elapsed_seconds', 'stop_reason'}
        for root, names in ((Path(captured['root']), [*captured.keys() - unused, 'raw_capture_complete', 'config_sha256']),
                (failed, ['error', 'failed', 'provenance'])):
            path = root / 'result.json'
            content = path.read_bytes()
            for name in names:
                with self.subTest(ended=root == failed, name=name):
                    path.write_bytes(content.replace(f'"{name}"'.encode(), f'"{name[:-1]}~"'.encode(), 1))
                    self.assertNotEqual(path.read_bytes(), content)
                    self.assert_refused(root, f'^{path}: ', unchanged=True)
            path.write_bytes(content)
            self.assertEqual(self.command('verify-run', str(root))[0], 0)

    def test_result_json_that_differs_from_the_disk_is_refused(self):
        self.session = self.binance_session(PUSHES)
        code, captured = self.capture(BINANCE, raw_segment_bytes='1048576')
        self.assertEqual((code, len(captured['segments'])), (0, 3), captured)
        result = Path(captured['root']) / 'result.json'
        content = result.read_bytes()
        stranger = captured['provenance'] | dict(universe_sha256='f' * 64)
        for changes, message in ((dict(segments=captured['segments'][:-1]), 'result.json lists 2 segments, and 3 are on the disk'),
                (dict(provenance=stranger), 'result.json and .* belong to different runs'),
                (dict(frames=captured['frames'] + 1), f'{result}: capture counters differ'),
                (dict(plans=[]), f'{result}: capture plan differs')):
            with self.subTest(message):
                edit_result(captured['root'], **changes)
                self.assert_refused(Path(captured['root']), message, unchanged=True)
                result.write_bytes(content)

    def test_a_folder_that_is_not_one_run_says_what_to_give_instead(self):
        killed_run(self.root)
        for folder in (self.root, self.root / 'runs'):
            self.assert_refused(folder, f'{folder} holds runs.*runs/<id>')
        self.assert_refused(self.root / 'nothing', f'no such folder: {self.root}/nothing')

    def test_a_file_that_differs_from_its_checksum_is_named(self):
        original = killed_run(self.root)
        self.assertEqual(self.command('verify-run', str(original))[0], 0)
        for number, pattern in enumerate(('archive/**/records.jsonl.gz', 'archive/**/context.json', 'archive/**/manifest.json',
                'archive/**/*.tail-*.bin', 'config.json', 'source/*/runreader.py', 'source/*/manifest.json')):
            with self.subTest(file=pattern):
                root = self.root.parent / str(number)
                shutil.copytree(original, root)
                path = sorted(root.glob(pattern))[0]
                changed = bytearray(path.read_bytes())
                changed[len(changed) // 2] ^= 1
                path.write_bytes(changed)
                self.assert_refused(root, f'checksum differs: {path}', unchanged=True)
        for name in ('session.json', 'opened/00000001.json', 'committed/00000001.json'):
            with self.subTest(file=name):
                root = self.root.parent / name.replace('/', '-')
                shutil.copytree(original, root)
                path, = root.glob(f'wal/*/{name}')
                path.write_bytes(path.read_bytes().replace(b'"schema":"dc.writer', b'"schema":"dc.wrlter')
                    if name != 'committed/00000001.json' else path.read_bytes().replace(b'"ordinal":1', b'"ordinal":2'))
                self.assert_refused(root, str(path) if name != 'session.json' else 'session.json', unchanged=True)
        # The checksum itself can be what changed. Then the manifest is intact, so the message names both files.
        path, = original.glob('wal/*/committed/00000001.json')
        reference = strict_json(path.read_bytes())
        path.write_bytes(canonical(reference | dict(manifest_sha256='0' * 64)))
        self.assert_refused(original, f'^{path}: checksum differs: .*manifest.json', unchanged=True)

    def test_a_missing_file_is_named(self):
        for name in ('00000002.wal', 'committed/00000000.json', 'committed/00000001.json'):
            with self.subTest(file=name):
                root = killed_run(self.root.parent / name.replace('/', '-'))
                path, = root.glob(f'wal/*/{name}')
                path.unlink()
                self.assert_refused(root, f'missing on the disk: {path}', unchanged=True)
        # The log of this run was closed, so its closing list tells what is missing as well.
        root, _ = self.failed_run()
        committed, = root.glob('wal/*/committed')
        for name, message in (('00000001.json', f"missing on the disk: {committed / '00000001.json'}"),
                ('00000002.json', 'complete.json: lists 3 segments that differ from the 2 in')):
            with self.subTest(closed=name):
                content = (committed / name).read_bytes()
                (committed / name).unlink()
                self.assert_refused(root, message, unchanged=True)
                (committed / name).write_bytes(content)
        root = killed_run(self.root.parent / 'segment')
        segment = sorted(root.glob('archive/**/segments/*'))[0]
        shutil.rmtree(segment)
        self.assert_refused(root, f'missing on the disk: {segment}/manifest.json')
        root = killed_run(self.root.parent / 'tail')
        self.assertEqual(self.command('verify-run', str(root))[0], 0)
        path, = root.glob('archive/**/*.tail-*.bin')
        path.unlink()
        self.assert_refused(root, f'missing on the disk: {path}', unchanged=True)
        root = killed_run(self.root.parent / 'session')
        path, = root.glob('wal/*/session.json')
        path.unlink()
        self.assert_refused(root, r'missing on the disk: .*/wal/\*/session.json', unchanged=True)

    def test_a_segment_that_result_json_lists_and_the_disk_does_not_hold_is_named(self):
        root, captured = self.failed_run()
        self.assertEqual(self.command('verify-run', str(root))[0], 0)
        missing = root / captured['segments'][1]
        shutil.move(missing, self.root.parent / 'moved')
        self.assert_refused(root, f'missing on the disk: {missing}', unchanged=True)
        shutil.move(self.root.parent / 'moved', missing)
        self.assertEqual(self.command('verify-run', str(root))[0], 0)

        unknown = str(Path(captured['segments'][0]).with_name('f' * 64))
        result = root / 'result.json'
        result.write_bytes(canonical(strict_json(result.read_bytes()) | dict(segments=[*captured['segments'], unknown])))
        self.assert_refused(root, f'result.json lists a segment that is not on the disk: {root / unknown}', unchanged=True)

    def test_a_copy_without_its_log_is_read_only_when_result_json_lists_its_segments(self):
        root, _ = self.failed_run()
        expected = self.export(root, 'expected.jsonl')
        shutil.rmtree(root / 'wal')
        code, report, records = self.export(root)
        self.assertEqual((code, records), (0, expected[2]), report)
        self.assertRegex(' '.join(report['notes']), 'the log is missing')

        root = killed_run(self.root.parent / 'killed')
        shutil.rmtree(root / 'wal')
        self.assert_refused(root, f'missing on the disk: {root}/wal', unchanged=True)
        self.session = self.binance_session(PUSHES)
        with patch('data_collector.rawrun.SessionWriter', partial(SessionWriter, max_segments=2)), patch('sys.stderr'):
            code, captured = self.capture(BINANCE, duration_seconds='0', raw_segment_bytes='1048576')
        self.assertEqual((code, captured['segments']), (1, []))
        root = Path(captured['root'])
        shutil.rmtree(root / 'wal')
        self.assert_refused(root, f'missing on the disk: {root}/wal', unchanged=True)


class ReadBesideTheRecorderTests(EventRuns, unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        super().setUp()
        self.config = replace(load(BINANCE), data_root=self.root, raw_segment_bytes=1024 * 1024)
        self.session = BinanceEventSession()
        self.session.pushes = PUSHES

    async def verify(self, root, *options):
        """Run `verify-run` beside the capture, which goes on meanwhile."""
        return await asyncio.to_thread(self.command, 'verify-run', str(root), *options)

    async def recording(self):
        """Start a run that records PUSHES and then waits for more; return its task, its folder and its socket."""
        task = await self.capture_until_ready()
        socket = self.session.sockets[-1][1]
        saved = base64.b64encode(PUSHES[-1])
        await self.until(lambda: any(saved in path.read_bytes() for path in self.root.glob('runs/*/wal/*/00000002.wal')))
        root, = self.root.glob('runs/*')
        return task, root, socket

    async def test_a_recording_goes_on_while_its_finished_segments_are_read(self):
        task, root, socket = await self.recording()
        before = files(self.root)
        code, report = await self.verify(root)
        self.assertEqual((code, report['capture_status'], report['archive_verified']), (1, 'recording', True), report)
        self.assertEqual(report['ws_messages'], 6)
        self.assertEqual((report['intervals'][-1]['recorded'], report['intervals'][-1]['end_utc']), (True, None))
        export = self.root.parent / 'events.jsonl'
        code, refused = await self.verify(root, '--export', str(export))
        self.assertEqual((code, export.exists()), (1, False))
        self.assertRegex(refused['error'], 'still recording')
        self.assertEqual(files(self.root), before)

        later = liquidation_push(99)
        socket.put(later)
        await self.until(socket.incoming.empty)
        task.cancel()
        result = await asyncio.wait_for(task, 10)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        self.assertIn(later, [record.body for record in self.records(result)])
        self.assertEqual((await self.verify(root))[0], 0)

    async def test_a_recorder_that_is_just_starting_is_not_taken_for_another_reader(self):
        """Between creating emergency.wal and locking it, only the empty file says that a recorder is there."""
        answers = []
        def flock(file, operation):
            for path in self.root.glob('runs/*/emergency.wal'):
                if not answers and path.stat().st_size == 0:
                    answers.append(None)
                    answers[0] = self.command('verify-run', str(path.parent))
            fcntl.flock(file, operation)
        with patch('data_collector.journal.fcntl', SimpleNamespace(**vars(fcntl) | dict(flock=flock))):
            task = await self.capture_until_ready()
        (code, report), = answers
        self.assertEqual((code, report.get('capture_status'), report.get('records')), (1, 'recording', 0), report)
        task.cancel()
        self.assertEqual((await asyncio.wait_for(task, 10))['status'], 'raw_capture_complete')

    async def test_an_outage_is_one_gap_with_its_first_cause(self):
        connect, attempts = self.session.ws_connect, []
        async def unreliable(url, **kwargs):
            attempts.append(url)
            if len(attempts) in (2, 3):
                raise OSError('network unavailable')
            return await connect(url, **kwargs)
        self.session.ws_connect, self.session.pushes = unreliable, ()
        with (patch('data_collector.binance_budget.Budget.connect', return_value=True),
                patch('data_collector.binance_capture.random.uniform', return_value=0)):
            task = await self.capture_until_ready()
            self.session.sockets[0][1].incoming.put_nowait(aiohttp.WSMessage(aiohttp.WSMsgType.CLOSE, 1000, 'restart'))
            await self.until(lambda: len(self.session.sockets) == 2)
            socket = self.session.sockets[1][1]
            await self.until(lambda: socket.sent)
            socket.put(liquidation_push(99))  # The recorder notes the end of the gap before it takes this one.
            await self.until(socket.incoming.empty)
            task.cancel()
            result = await asyncio.wait_for(task, 10)
        self.assertEqual((result['status'], len(attempts)), ('raw_capture_complete', 4), result)
        rows = read_run(result['root']).intervals()
        self.assertEqual([(row.recorded, row.reason) for row in rows], [(False, 'connection_start'), (True, None),
            (False, 'ConnectionError'), (True, None), (False, 'connection_end')])
        self.assertEqual([row.end_utc_ns for row in rows], [*(row.start_utc_ns for row in rows[1:]), None])
        self.assertNotEqual(rows[1].connection_id, rows[3].connection_id)

    async def test_a_killed_run_is_read_while_the_next_run_records_in_the_same_data_root(self):
        killed = await asyncio.to_thread(killed_run, self.root)
        (killed / 'ready.json').unlink()  # So that the next ready.json is the one of the new run.
        self.session.pushes = ()
        successor = await self.capture_until_ready()
        code, report = await self.verify(killed)
        self.assertEqual((code, report['capture_status'], report['ws_messages']), (0, 'killed', 9), report)
        # The new run has no finished segment yet.
        running, = set(self.root.glob('runs/*')) - {killed}
        code, report = await self.verify(running)
        self.assertEqual((code, report['capture_status'], report['records']), (1, 'recording', 0), report)
        successor.cancel()
        self.assertEqual((await asyncio.wait_for(successor, 10))['status'], 'raw_capture_complete')


if __name__ == '__main__':
    unittest.main()
