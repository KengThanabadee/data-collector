"""One reader for every event run: clean, failed, killed or still recording.

Every run folder here is written by the real capture code against a fake venue.
"""
import asyncio
import base64
from dataclasses import replace
from functools import partial
from pathlib import Path
import os
import signal
import subprocess
import sys
import unittest
from unittest.mock import patch

from data_collector.config import load
from data_collector.app import _bind_root
from data_collector.contracts import RawRecord, canonical, strict_json
from data_collector.journal import _publish_bytes
from data_collector.minute_files import utc
from data_collector.runreader import read_run
from data_collector.segments import iter_segment_records
from data_collector.writer import SessionWriter, _lock
from tests.helpers import (BINANCE, BYBIT, BYBIT_LIQUIDATION, CONFIG, PUSHES, BinanceEventSession,
    BybitEventSession, EventCommands, EventRuns, liquidation_push)


# A capture into the data root argv[1], fed by PUSHES. It dies in the middle of writing the last one.
KILLED_CAPTURE = '''import asyncio, base64, os, signal, sys
from dataclasses import replace
from pathlib import Path
from data_collector.config import load
from data_collector.journal import Journal
from tests.helpers import BINANCE, PUSHES, EventCommands, EventRuns
write = Journal._write_all
def die(journal, data):
    if base64.b64encode(PUSHES[-1]) not in bytes(data):
        return write(journal, data)
    write(journal, data[:100_000])
    os.kill(os.getpid(), signal.SIGKILL)
Journal._write_all = die
case = EventRuns()
case.offset = case.reads = 0
case.config = replace(load(BINANCE), data_root=Path(sys.argv[1]), raw_segment_bytes=1024 * 1024)
case.session = EventCommands.binance_session(PUSHES)
asyncio.run(case.capture())
'''


def killed_run(data_root):
    """A run that was killed while it wrote the last of PUSHES; the other four are complete."""
    process = subprocess.run([sys.executable, '-c', KILLED_CAPTURE, str(data_root)], cwd=CONFIG.parent, timeout=60)
    if process.returncode != -signal.SIGKILL:
        raise AssertionError(process)
    root, = Path(data_root).glob('runs/*')
    return root


def files(root):
    """Every file under a folder with its content."""
    return {str(path.relative_to(root)): path.read_bytes() for path in Path(root).rglob('*') if path.is_file()}


class ReadRunTests(EventCommands, unittest.TestCase):
    def export(self, root, name='events.jsonl'):
        """Run `verify-run --export`; return its exit code, its output and the exported records."""
        target = self.root.parent / name
        code, report = self.command('verify-run', str(root), '--export', str(target))
        lines = target.read_bytes().splitlines() if target.exists() else None
        return code, report, None if lines is None else [RawRecord.from_bytes(line) for line in lines]

    def pushes(self, records):
        """The padded pushes among the records, in order."""
        return [record.body for record in records if record.body in PUSHES]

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
        result = Path(captured['root']) / 'result.json'
        result.write_bytes(canonical(strict_json(result.read_bytes()) | dict(frames=2)))
        code, report, records = self.export(captured['root'])
        self.assertEqual((code, records), (1, None))
        self.assertRegex(report['error'], 'result.json counted 2 frames, and the archive holds 1')

    def test_a_killed_run_ends_at_its_last_complete_record_and_reads_the_same_twice(self):
        root = killed_run(self.root)
        self.assertFalse((root / 'result.json').exists())
        code, report, records = self.export(root)
        self.assertEqual((code, report['archive_verified'], report['capture_status']), (0, True, 'killed'), report)
        self.assertFalse(report['feed_plan_initialization_verified'])
        self.assertIsNone(report['capture_error'])
        self.assertEqual(self.pushes(records), PUSHES[:4])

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

    def read_before_the_result(self):
        """Read each run at the last moment before its result.json appears; the answers are in self.early."""
        self.early = []
        def publish(path, data):
            if path.name == 'result.json':
                self.early.append(self.export(path.parent, 'early.jsonl'))
            _publish_bytes(path, data)
        return patch('data_collector.binance_capture._publish_bytes', publish)


class ReadBesideTheRecorderTests(EventRuns, unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        super().setUp()
        self.config = replace(load(BINANCE), data_root=self.root, raw_segment_bytes=1024 * 1024)
        self.session = BinanceEventSession()
        self.session.pushes = PUSHES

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
        code, report = self.command('verify-run', str(root))
        self.assertEqual((code, report['capture_status'], report['archive_verified']), (1, 'recording', True), report)
        self.assertEqual(report['ws_messages'], 6)
        self.assertEqual((report['intervals'][-1]['recorded'], report['intervals'][-1]['end_utc']), (True, None))
        export = self.root.parent / 'events.jsonl'
        code, refused = self.command('verify-run', str(root), '--export', str(export))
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
        self.assertEqual(self.command('verify-run', str(root))[0], 0)

    async def test_a_killed_run_is_read_while_the_next_run_records_in_the_same_data_root(self):
        killed = killed_run(self.root)
        (killed / 'ready.json').unlink(missing_ok=True)  # So that the next ready.json is the one of the new run.
        successor = await self.capture_until_ready()
        code, report = self.command('verify-run', str(killed))
        self.assertEqual((code, report['capture_status'], report['ws_messages']), (0, 'killed', 6), report)
        successor.cancel()
        self.assertEqual((await asyncio.wait_for(successor, 10))['status'], 'raw_capture_complete')

    async def test_reading_never_keeps_the_next_run_from_starting(self):
        killed, starts = killed_run(self.root), []
        def start_a_run(path, data):
            os.close(_bind_root(self.config))  # The first step of every capture; it fails when the data root is taken.
            starts.append(path.name)
            _publish_bytes(path, data)
        with patch('data_collector.runreader._publish_bytes', start_a_run):
            code, report = self.command('verify-run', str(killed))
        self.assertEqual((code, starts), (0, ['00000002.json']), report)

    async def test_two_readers_of_a_killed_run_do_not_take_each_other_for_a_recorder(self):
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


if __name__ == '__main__':
    unittest.main()
