"""One reader for every event run: clean, failed, killed or still recording.

Every run folder here is written by the real capture code against a fake venue.
"""
from functools import partial
from pathlib import Path
import unittest
from unittest.mock import patch

from data_collector.contracts import RawRecord, canonical, strict_json
from data_collector.runreader import read_run
from data_collector.segments import iter_segment_records
from data_collector.writer import SessionWriter
from tests.helpers import (BINANCE, BYBIT, BYBIT_LIQUIDATION, PUSHES, BinanceEventSession, BybitEventSession,
    EventCommands)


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


if __name__ == '__main__':
    unittest.main()
