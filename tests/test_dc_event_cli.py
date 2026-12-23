"""Operators run the Binance and Bybit event streams through the command line."""
import base64
import asyncio
from contextlib import redirect_stdout
import io
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from data_collector.app import run
from data_collector.cli import main
from data_collector.contracts import RawRecord, canonical, strict_json
from data_collector.segments import iter_segment_records
from data_collector.writer import recover_session
from tests.helpers import (CONFIG, BINANCE_EVENTS, BYBIT_LIQUIDATION, BYBIT_OPTION_TRADE, AppHarness,
    BinanceEventSession, BybitEventSession, liquidation_push, tracking)


BINANCE = CONFIG / 'binance-events.toml'
BYBIT = CONFIG / 'bybit-events.toml'
# Two of these pushes fill the smallest raw segment that a config accepts, 1 MiB.
PUSHES = [liquidation_push(number, 300_000) for number in range(5)]
LAST_PUSH = liquidation_push(5)
GIB = 1024 ** 3
# `capture` on the config named by argv[1], fed by PUSHES until the process is killed.
UNBOUNDED_CAPTURE = '''import sys
from tests.test_dc_event_cli import LAST_PUSH, PUSHES, EventCommandTests
case = EventCommandTests()
case.offset = case.reads = 0
case.session = case.binance_session([*PUSHES, LAST_PUSH])
case.capture_command(sys.argv[1])
'''


class EventCommandTests(AppHarness, unittest.TestCase):
    def command(self, *argv):
        output = io.StringIO()
        with redirect_stdout(output):
            code = main(list(argv))
        return code, strict_json(output.getvalue().encode())

    def test_config_check_reports_the_binance_event_config_without_network(self):
        code, report = self.command('config-check', '--config', str(BINANCE))
        self.assertEqual(code, 0)
        self.assertRegex(report['config_sha256'], '^[0-9a-f]{64}$')
        self.assertEqual(report['config']['venue'], 'binance')
        self.assertEqual(report['config']['environment'], 'production')
        self.assertTrue(report['config']['event_streams'])
        self.assertEqual(report['config']['capture_mode'], 'raw')
        self.assertEqual(report['config']['data_root'], str((CONFIG.parent / 'data/events/binance').resolve()))

    def test_capture_and_verify_run_archive_the_recorded_binance_liquidations(self):
        self.session = BinanceEventSession()
        code, captured = self.capture(BINANCE)
        self.assertEqual(code, 0, captured)
        self.assertEqual(captured['status'], 'raw_capture_complete', captured)
        self.assertEqual([url for url, _ in self.session.sockets], ['wss://fstream.binance.com/market/stream'])

        export = self.root.parent / 'events.jsonl'
        code, verified = self.command('verify-run', captured['root'], '--export', str(export))
        self.assertEqual(code, 0, verified)
        self.assertTrue(verified['archive_verified'])
        self.assertTrue(verified['feed_plan_initialization_verified'])
        self.assertTrue(verified['liquidation_pushes_observed'])
        self.assertEqual(verified['topics_seen'], ['!forceOrder@arr'])
        self.assertIn(BINANCE_EVENTS['samples']['!forceOrder@arr'].encode(), self.exported_pushes(captured, export))

    def test_config_check_reports_the_bybit_event_config_without_network(self):
        code, report = self.command('config-check', '--config', str(BYBIT))
        self.assertEqual(code, 0)
        self.assertRegex(report['config_sha256'], '^[0-9a-f]{64}$')
        self.assertEqual(report['config']['venue'], 'bybit')
        self.assertEqual(report['config']['environment'], 'production')
        self.assertTrue(report['config']['event_streams'])
        self.assertEqual(report['config']['bybit_liquidation_symbols'], ['BTCUSDT', 'ETHUSDT'])
        self.assertEqual(report['config']['data_root'], str((CONFIG.parent / 'data/events/bybit').resolve()))

    def test_capture_and_verify_run_archive_the_recorded_bybit_liquidations_and_option_trades(self):
        self.session = BybitEventSession()
        code, captured = self.capture(BYBIT)
        self.assertEqual(code, 0, captured)
        self.assertEqual(captured['status'], 'raw_capture_complete', captured)
        self.assertEqual(sorted(url for url, _ in self.session.sockets), [
            'wss://stream.bytick.com/v5/public/linear', 'wss://stream.bytick.com/v5/public/option'])

        export = self.root.parent / 'events.jsonl'
        code, verified = self.command('verify-run', captured['root'], '--export', str(export))
        self.assertEqual(code, 0, verified)
        self.assertTrue(verified['archive_verified'])
        self.assertTrue(verified['feed_plan_initialization_verified'])
        self.assertTrue(verified['liquidation_pushes_observed'])
        self.assertEqual(verified['topics_seen'], ['allLiquidation.ETHUSDT', 'publicTrade.BTC'])
        self.assertLessEqual({BYBIT_LIQUIDATION, BYBIT_OPTION_TRADE}, set(self.exported_pushes(captured, export)))

    def test_capture_exits_nonzero_when_bybit_rejects_a_subscription_and_the_prefix_still_verifies(self):
        self.session = BybitEventSession()
        self.session.option_ack_topics = ['publicTrade.BTC']
        code, captured = self.capture(BYBIT, duration_seconds='0')
        self.assertEqual(code, 1, captured)
        self.assertEqual(captured['status'], 'failed', captured)
        self.assertEqual(captured['rejected_subscriptions'], 1)
        self.assertEqual(captured['error'], 'ValueError: bybit subscription rejected')

        export = self.root.parent / 'events.jsonl'
        code, verified = self.command('verify-run', captured['root'], '--export', str(export))
        self.assertEqual(code, 0, verified)
        self.assertTrue(verified['archive_verified'])
        self.assertFalse(verified['feed_plan_initialization_verified'])
        self.assertIn(BYBIT_OPTION_TRADE, self.exported_pushes(captured, export))

    def test_the_frame_and_byte_limits_end_a_complete_run(self):
        samples = BINANCE_EVENTS['samples']
        size = len(samples['ack'].encode()) + len(samples['!forceOrder@arr'].encode())
        for name, limit in (('max_frames', 2), ('max_bytes', size)):
            with self.subTest(limit=name):
                self.session = BinanceEventSession()
                code, captured = self.capture(BINANCE, duration_seconds='3', **{name: str(limit)})
                self.assertEqual((code, captured['status'], captured['stop_reason']), (0, 'raw_capture_complete', name))
                self.assertEqual((captured['frames'], captured['bytes']), (2, size))
                code, verified = self.command('verify-run', captured['root'])
                self.assertEqual((code, verified['feed_plan_initialization_verified']), (0, True), verified)

    def test_a_filling_disk_stops_the_run_and_what_was_recorded_still_verifies(self):
        """Either limit stops it: 5 GiB, or 10% of the disk."""
        for free, total in ((5 * GIB - 1, 20 * GIB), (99 * GIB, 1000 * GIB)):
            with self.subTest(free=free):
                before = set(self.root.glob('runs/*'))
                def usage(path):
                    recording = any((run / 'ready.json').exists() for run in set(self.root.glob('runs/*')) - before)
                    return SimpleNamespace(total=total, free=free if recording else total)
                self.session = BinanceEventSession()
                with patch('shutil.disk_usage', usage):
                    code, captured = self.capture(BINANCE, duration_seconds='3')
                self.assertEqual((code, captured['status']), (1, 'failed'))
                self.assertEqual(captured['error'], 'ValueError: disk free below stop threshold')
                export = Path(captured['root']) / 'events.jsonl'
                code, verified = self.command('verify-run', captured['root'], '--export', str(export))
                self.assertEqual((code, verified['archive_verified']), (0, True), verified)
                self.assertIn(BINANCE_EVENTS['samples']['!forceOrder@arr'].encode(), self.exported_pushes(captured, export))

    def test_a_full_disk_at_the_start_records_nothing_and_verify_run_says_so(self):
        for free, total in ((5 * GIB - 1, 20 * GIB), (99 * GIB, 1000 * GIB)):
            with self.subTest(free=free), patch('shutil.disk_usage', return_value=SimpleNamespace(total=total, free=free)):
                self.session = BinanceEventSession()
                code, captured = self.capture(BINANCE)
                self.assertEqual((code, captured['status'], self.session.sockets), (1, 'failed', []))
                self.assertEqual(captured['error'], 'ValueError: disk free below v2 stop threshold')
                code, refused = self.command('verify-run', captured['root'])
                self.assertEqual(code, 1)
                self.assertRegex(refused['error'], 'nothing was recorded.*disk free below.*#how-a-run-ends')

    def test_a_start_without_a_good_clock_or_a_venue_fails_after_its_timeout(self):
        async def wrong_clock(*args):
            return 0, tracking(self.observe()[0], _4='5'), b''
        with patch.object(self, 'clock_read', wrong_clock):
            self.session = BybitEventSession()
            code, captured = self.capture(BYBIT, warmup_timeout_seconds='1')
        self.assertEqual((code, captured['error']), (1, 'TimeoutError: clock warmup timeout'))
        self.assertEqual(self.session.sockets, [])
        self.session.ws_connect = AsyncMock(side_effect=OSError('network unavailable'))
        code, captured = self.capture(BYBIT, bootstrap_timeout_seconds='1')
        self.assertEqual((code, captured['error']), (1, 'TimeoutError: bybit initialization deadline'))

    def test_a_subscription_that_is_never_confirmed_is_tried_again(self):
        self.session = BybitEventSession()
        connect = self.session.ws_connect
        async def first_stays_silent(url, **kwargs):
            socket = await connect(url, **kwargs)
            if len(self.session.sockets) == 1:
                socket.send_str = AsyncMock()
            return socket
        self.session.ws_connect = first_stays_silent
        code, captured = self.capture(BYBIT, timeout_seconds='1')
        self.assertEqual((code, captured['status']), (0, 'raw_capture_complete'), captured)
        self.assertEqual((captured['connections'], captured['initialized_connections']), (3, 2))

    def test_verify_run_says_what_a_folder_without_a_result_needs(self):
        code, report = self.command('verify-run', str(self.root.parent))
        self.assertEqual(code, 1)
        self.assertRegex(report['error'], 'no result.json in .*still recording.*#recover-a-run.*pre-cleanup-2026-11')

    def test_verify_run_names_the_tag_that_still_reads_a_retired_run(self):
        run_root = self.root.parent / 'retired'
        run_root.mkdir()
        (run_root / 'result.json').write_bytes(canonical(dict(schema='dc.dynamic-options/1', status='raw_capture_complete')))
        code, report = self.command('verify-run', str(run_root))
        self.assertEqual(code, 1)
        self.assertIn('dc.dynamic-options/1', report['error'])
        self.assertIn('pre-cleanup-2026-11', report['error'])

    def test_config_check_and_capture_refuse_a_retired_config_before_touching_its_data_root(self):
        config = self.root.parent / 'deribit.toml'
        config.write_text('[data_collector]\nschema = "dc.config/2"\nenvironment = "testnet"\ndata_root = "data"\n'
            'all_options = true\nrediscover_options = true\nraw_processes = 2\n')
        for command in ('config-check', 'capture'):
            code, report = self.command(command, '--config', str(config))
            self.assertEqual(code, 1)
            self.assertIn('pre-cleanup-2026-11', report['error'])
        self.assertFalse(self.root.exists())

    def test_capture_rotates_full_segments_and_keeps_every_push_in_order(self):
        self.session = self.binance_session(PUSHES)
        code, captured = self.capture(BINANCE, raw_segment_bytes='1048576')
        self.assertEqual(code, 0, captured)
        self.assertGreaterEqual(len(captured['segments']), 3)
        export = self.root.parent / 'events.jsonl'
        code, verified = self.command('verify-run', captured['root'], '--export', str(export))
        self.assertEqual(code, 0, verified)
        self.assertEqual(self.exported_pushes(captured, export)[-len(PUSHES):], PUSHES)

    def test_records_of_a_killed_capture_come_back_and_the_data_root_takes_a_new_run(self):
        config = self.config(BINANCE, duration_seconds='0', raw_segment_bytes='1048576')
        process = subprocess.Popen([sys.executable, '-c', UNBOUNDED_CAPTURE, str(config)], cwd=CONFIG.parent)
        try:
            deadline = time.monotonic() + 30
            while not any(base64.b64encode(LAST_PUSH) in path.read_bytes() for path in self.root.glob('runs/*/wal/*/*.wal')):
                self.assertIsNone(process.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(.05)
        finally:
            process.kill()
            process.wait()
        self.assertEqual(process.returncode, -signal.SIGKILL)

        killed, = self.root.glob('runs/*')
        self.assertFalse((killed / 'result.json').exists())
        session, = (killed / 'wal').iterdir()
        segments = recover_session(session, killed / 'archive')
        self.assertGreaterEqual(len(segments), 3)
        pushes = [record.body for path in segments for record in iter_segment_records(path) if record.kind == 'ws_message']
        self.assertEqual([body for body in pushes if body in PUSHES], PUSHES)
        self.assertEqual(recover_session(session, killed / 'archive'), segments)

        self.session = BinanceEventSession()
        code, captured = self.capture(BINANCE)
        self.assertEqual(code, 0, captured)
        self.assertNotEqual(Path(captured['root']), killed)

    @staticmethod
    def binance_session(pushes):
        session = BinanceEventSession()
        session.pushes = pushes
        return session

    def config(self, shipped, **overrides):
        """Write a copy of a shipped config whose data root is this test's root."""
        values = dict(data_root='"data"', duration_seconds='1') | overrides
        text = shipped.read_text()
        for name, value in values.items():
            text, count = re.subn(rf'^{name} = .*$', f'{name} = {value}', text, flags=re.M)
            self.assertEqual(count, 1, name)
        config = self.root.parent / shipped.name
        config.write_text(text)
        return config

    def capture(self, shipped, **overrides):
        """Run `capture` on a copy of a shipped config whose data root is this test's root."""
        code, report = self.capture_command(self.config(shipped, **overrides))
        self.assertEqual(Path(report['root']).parent.parent, self.root)
        return code, report

    def capture_command(self, config):
        self.reads = 0
        async def local_run(value, **kwargs):
            # A run that does not end by itself is stopped like Ctrl-C, and its result then shows that.
            async with asyncio.timeout(20):
                return await run(value, session_factory=lambda: self.session, observer=self.observe,
                    clock_read=self.clock_read, clock_wait=self.clock_wait, **kwargs)
        with patch('data_collector.cli.run', side_effect=local_run):
            return self.command('capture', '--config', str(config))

    def exported_pushes(self, captured, export):
        """Check the export holds every committed record, and return the pushed venue frames."""
        root = Path(captured['root'])
        committed = [record for name in captured['segments'] for record in iter_segment_records(root / name)]
        exported = [RawRecord.from_bytes(line) for line in export.read_bytes().splitlines()]
        self.assertEqual([record.to_bytes() for record in exported], [record.to_bytes() for record in committed])
        return [record.body for record in exported if record.kind == 'ws_message']
