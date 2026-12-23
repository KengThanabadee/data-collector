"""Exercise the shipped Binance and Bybit event routes through capture and raw readback."""
import asyncio
from contextlib import redirect_stderr
from dataclasses import replace
import io
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web

from data_collector.app import _bind_root, run, verify_run
from data_collector.binance_capture import _routing_json, event_session
from data_collector.config import load
from data_collector.contracts import RawRecord, canonical, strict_json
from data_collector.journal import Journal
from data_collector.rawrun import RawOwner
from data_collector.segments import iter_segment_records
from data_collector.writer import recover_session
from tests.helpers import (CONFIG, AppHarness, BINANCE_EVENTS, BinanceEventSession, BybitEventSession as BybitSession,
    BYBIT_LIQUIDATION as LIQUIDATION, BYBIT_LINEAR_PONG, BYBIT_OPTION_PONG, BYBIT_OPTION_TRADE as OPTION_TRADE,
    liquidation_push)

# Part of the runtime control records on disk. Event captures never change these values.
CONSTANT_CLOCK_STATUS = dict(checks_submitted=0, cutoff_commands_submitted=0, cutoff_scope=None,
    cutoff_allocations_submitted=0, gap_requests_submitted=0, cutoff_history_count=0, recovery_ready=True,
    recovery_submitted=False, recovery_marker_id=None, recovery_next_utc_ns=None, active_cutoff=None,
    last_closed_record_id=None, snapshot_requests_submitted=0, snapshot_inputs_pending=False,
    delivery_requests_submitted=0, delivery_reports_durable=0, delivery_handoffs_without_report=0)


class EventRuns(AppHarness):
    async def capture(self):
        return await run(self.config, session_factory=lambda: self.session, observer=self.observe,
            clock_read=self.clock_read, clock_wait=self.clock_wait)

    async def capture_until_ready(self):
        """Start a capture and return its task once every route is initialized."""
        task = asyncio.create_task(self.capture())
        async def stop():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.addAsyncCleanup(stop)
        await self.until(lambda: task.done() or list(self.root.glob('runs/*/ready.json')))
        self.assertFalse(task.done(), task)
        return task

    async def until(self, condition):
        async with asyncio.timeout(10):
            while not condition():
                await asyncio.sleep(.02)

    def records(self, result):
        return [record for name in result['segments'] for record in iter_segment_records(Path(result['root']) / name)]

    def edit_report(self, result, **changes):
        path = Path(result['root']) / 'result.json'
        path.write_bytes(canonical(strict_json(path.read_bytes()) | changes))


class LoopbackBinance:
    """The collector's own transport against a local venue; closing its first socket never finishes."""
    def __init__(self):
        self.connections = 0
        self.shutdown, self.dropped = asyncio.Event(), asyncio.Event()

    async def start(self):
        app = web.Application()
        app.router.add_get('/', self.venue)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        await web.TCPSite(self.runner, '127.0.0.1', 0).start()

    async def venue(self, request):
        self.connections += 1
        first = self.connections == 1
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        await socket.receive()
        await socket.send_str(BINANCE_EVENTS['samples']['ack'])
        if first:
            await self.shutdown.wait()
            await socket.send_json(dict(e='serverShutdown'))
        async for _ in socket:
            pass
        if first:
            self.dropped.set()
        return socket

    async def __aenter__(self):
        self.transport = event_session()
        return self

    async def __aexit__(self, *args):
        await self.transport.close()

    async def ws_connect(self, url, **kwargs):
        socket = await self.transport.ws_connect(f'http://127.0.0.1:{self.runner.addresses[0][1]}/', **kwargs)
        if self.connections == 1:
            socket.close = asyncio.Event().wait
        return socket


class BinanceEventTests(EventRuns, unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        super().setUp()
        self.config = replace(load(CONFIG / 'binance-events.toml'), data_root=self.root, duration_seconds=1)
        self.session = BinanceEventSession()

    async def test_ready_after_the_ack_alone_and_a_changed_plan_fails_verification(self):
        """Liquidations can stay quiet for minutes, so no first push is awaited."""
        self.session.quiet = True
        result = await asyncio.wait_for(self.capture(), 10)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        self.assertFalse(verify_run(result['root'])['liquidation_pushes_observed'])
        self.edit_report(result, plans=[dict(result['plans'][0], topics=['btcusdt@aggTrade'])])
        with self.assertRaisesRegex(ValueError, 'plan differs'):
            verify_run(result['root'])

    async def test_liquidations_of_every_instrument_are_archived(self):
        """The all-market feed carries symbols outside the minute grid and COIN-M rows."""
        self.config = replace(self.config, duration_seconds=0)
        task = await self.capture_until_ready()
        push = strict_json(BINANCE_EVENTS['samples']['!forceOrder@arr'].encode())
        push['data']['o']['s'] = 'UNCONFIGUREDUSD_PERP'
        push['data']['st'] = 2
        socket = self.session.sockets[0][1]
        socket.put(push)
        await self.until(socket.incoming.empty)
        task.cancel()
        result = await asyncio.wait_for(task, 10)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        self.assertIn(canonical(push), [record.body for record in self.records(result)])

    async def test_rejected_subscription_is_archived_and_cannot_be_claimed_complete(self):
        self.session.reject = True
        result = await asyncio.wait_for(self.capture(), 10)
        self.assertEqual(result['status'], 'failed', result)
        self.assertEqual((result['rejected_subscriptions'], result['throttled_subscriptions']), (1, 1))
        self.assertTrue(any(b'Too many requests' in record.body for record in self.records(result)))
        self.assertFalse(verify_run(result['root'])['feed_plan_initialization_verified'])
        self.edit_report(result, status='raw_capture_complete')
        with self.assertRaisesRegex(ValueError, 'lacks initialization'):
            verify_run(result['root'])

    async def test_reconnects_after_the_venue_closes_the_socket(self):
        self.config = replace(self.config, duration_seconds=3)
        with patch('data_collector.binance_budget.Budget.connect', return_value=True):
            task = await self.capture_until_ready()
            self.session.sockets[0][1].incoming.put_nowait(aiohttp.WSMessage(aiohttp.WSMsgType.CLOSE, 1000, 'restart'))
            result = await asyncio.wait_for(task, 10)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        self.assertEqual((result['connections'], result['initialized_connections'], result['socket_events']), (2, 2, 1))
        self.assertTrue(verify_run(result['root'])['feed_plan_initialization_verified'])

    async def test_failed_connects_are_retried_until_the_network_returns(self):
        connect, attempts = self.session.ws_connect, []
        async def unreliable(url, **kwargs):
            attempts.append(url)
            if len(attempts) < 3:
                raise OSError('network unavailable')
            return await connect(url, **kwargs)
        self.session.ws_connect = unreliable
        with patch('data_collector.binance_budget.Budget.connect', return_value=True):
            result = await asyncio.wait_for(self.capture(), 20)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        self.assertEqual((len(attempts), result['connections']), (3, 1))
        errors = [strict_json(record.body) for record in self.records(result) if record.channel == 'capture_control']
        self.assertEqual([row['reason'] for row in errors if row['event'] == 'transport_error'], ['OSError', 'OSError'])
        self.assertTrue(verify_run(result['root'])['archive_verified'])

    async def test_forces_a_stuck_socket_closed_and_reconnects(self):
        """A venue connection whose close never finishes must not hold up the next one."""
        self.session = LoopbackBinance()
        await self.session.start()
        self.addAsyncCleanup(self.session.runner.cleanup)
        self.config = replace(self.config, duration_seconds=0)
        with patch('data_collector.binance_budget.Budget.connect', return_value=True):
            task = await self.capture_until_ready()
            self.session.shutdown.set()
            await asyncio.wait_for(self.session.dropped.wait(), 10)
            await self.until(lambda: self.session.connections == 2)
        task.cancel()
        result = await asyncio.wait_for(task, 10)
        self.assertEqual((result['status'], result['connections']), ('raw_capture_complete', 2), result)
        self.assertTrue(verify_run(result['root'])['feed_plan_initialization_verified'])

    async def test_a_disk_failure_is_kept_in_the_emergency_journal_and_the_synced_records_come_back(self):
        self.config = replace(self.config, duration_seconds=0)
        task = await self.capture_until_ready()
        unconfirmed = liquidation_push(1)
        with patch.object(Journal, 'sync', side_effect=OSError('disk full')), redirect_stderr(io.StringIO()) as log:
            self.session.sockets[0][1].put(unconfirmed)
            result = await asyncio.wait_for(task, 10)
        self.assertEqual((result['status'], result['error']), ('failed', 'ValueError: archive writer failed'))
        self.assertIn('archive_writer_failure', log.getvalue())

        root = Path(result['root'])
        with Journal(root / 'emergency.wal', venue='binance', environment='production') as journal:
            record, = [RawRecord.from_bytes(data) for data in journal.encoded_records(allow_unsealed=True)]
        event = strict_json(record.body)
        self.assertEqual((event['schema'], event['kind']), ('dc.runtime-control/2', 'writer_unconfirmed'))
        self.assertEqual(event['payload']['unconfirmed_records'], 1)
        self.assertEqual(event['payload']['first_failure']['reason'], 'writer_or_control_failure')
        self.check_clock_status(event['payload']['clock'])

        session, = (root / 'wal').iterdir()
        recovered = [record.body for path in recover_session(session, root / 'archive')
                     for record in iter_segment_records(path)]
        self.assertIn(BINANCE_EVENTS['samples']['!forceOrder@arr'].encode(), recovered)

    async def test_the_final_control_record_keeps_every_recorded_field(self):
        result = await asyncio.wait_for(self.capture(), 10)
        stopped = [strict_json(record.body) for record in self.records(result) if record.channel == 'runtime_events']
        self.assertEqual([event['kind'] for event in stopped], ['capture_stopped'])
        self.assertEqual((stopped[0]['timing_basis'], stopped[0]['payload']['failures']), ('process_monotonic', 0))
        self.check_clock_status(stopped[0]['payload']['clock'])

    def check_clock_status(self, status):
        self.assertEqual(status.pop('submitted'), self.reads)
        self.assertEqual(status.pop('pin')['count'], self.reads)
        self.assertEqual(status, CONSTANT_CLOCK_STATUS)

    async def test_disk_failure_at_the_end_still_describes_the_durable_records(self):
        save = RawOwner.save
        async def failing(owner, body, channel, kind, **kwargs):
            if channel == 'capture_control' and strict_json(body)['event'] == 'capture_end':
                raise OSError('disk full')
            return await save(owner, body, channel, kind, **kwargs)
        with patch.object(RawOwner, 'save', new=failing):
            result = await asyncio.wait_for(self.capture(), 10)
        self.assertEqual(result['status'], 'failed', result)
        self.assertTrue(result['segments'])
        self.assertTrue(verify_run(result['root'])['archive_verified'])

    def test_routing_keeps_number_text_and_rejects_ambiguous_pushes(self):
        value = _routing_json(b'{"data":{"p":1.234567890123456789}}')
        self.assertEqual(value['data']['p'], '1.234567890123456789')
        for body in (b'{"id":1,"id":2}', b'{"x":NaN}', b'[]', b'\xff'):
            with self.subTest(body=body), self.assertRaises(ValueError):
                _routing_json(body)

    def test_a_data_root_has_one_owner_and_one_environment(self):
        owner = _bind_root(self.config)
        try:
            with self.assertRaises(BlockingIOError):
                _bind_root(self.config)
        finally:
            os.close(owner)
        os.close(_bind_root(self.config))
        (self.root / 'dc-root.json').write_bytes(canonical(dict(schema='dc.root/2', environment='testnet')))
        with self.assertRaises(ValueError):
            _bind_root(self.config)
        foreign = self.root / 'foreign'
        foreign.mkdir()
        (foreign / 'keep.raw').write_bytes(b'untouched')
        with self.assertRaisesRegex(ValueError, 'unbound'):
            _bind_root(replace(self.config, data_root=foreign))
        self.assertEqual((foreign / 'keep.raw').read_bytes(), b'untouched')


class BybitEventTests(EventRuns, unittest.IsolatedAsyncioTestCase):
    async def test_operator_stop_drains_and_completes_an_unbounded_run(self):
        self.config = replace(load(CONFIG / 'bybit-events.toml'), data_root=self.root)
        self.assertEqual(self.config.duration_seconds, 0)
        self.session = BybitSession()
        with patch('data_collector.binance_capture.PING_SECONDS', .1):
            task = await self.capture_until_ready()
            await self.until(lambda: all(dict(op='ping') in socket.sent and socket.incoming.empty()
                                         for _, socket in self.session.sockets))
        task.cancel()
        result = await asyncio.wait_for(task, 10)
        self.assertEqual((result['status'], result['stop_reason']), ('raw_capture_complete', 'operator'), result)
        self.assertEqual(result['connections'], 2)
        bodies = [record.body for record in self.records(result) if record.kind == 'ws_message']
        self.assertIn(BYBIT_LINEAR_PONG, bodies)
        self.assertIn(BYBIT_OPTION_PONG, bodies)
        self.assertTrue(verify_run(result['root'])['feed_plan_initialization_verified'])

    async def test_reconnects_a_route_that_goes_silent(self):
        """A half-open connection delivers nothing, not even an answer to the ping."""
        self.config = replace(load(CONFIG / 'bybit-events.toml'), data_root=self.root)
        self.session = BybitSession()
        with patch('data_collector.binance_capture.IDLE_SECONDS', .3):
            task = await self.capture_until_ready()
            await self.until(lambda: len([url for url, _ in self.session.sockets if url.endswith('/linear')]) > 1)
        await self.until(lambda: all(socket.incoming.empty() for _, socket in self.session.sockets))
        task.cancel()
        result = await asyncio.wait_for(task, 10)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        reasons = [(row['route'], row['reason']) for row in (strict_json(record.body) for record in self.records(result)
                   if record.channel == 'capture_control') if row['event'] == 'transport_error']
        self.assertIn(('linear', 'TimeoutError'), reasons)
        self.assertTrue(verify_run(result['root'])['feed_plan_initialization_verified'])

    async def test_event_connections_name_the_collector(self):
        async with event_session() as session:
            self.assertEqual(session.headers['User-Agent'], 'data-collector/0.2.0')

    async def test_shipped_profile_archives_liquidation_and_option_trade_routes(self):
        shipped = load(CONFIG / 'bybit-events.toml')
        self.config = replace(shipped, data_root=self.root, duration_seconds=1)
        self.session = BybitSession()
        result = await asyncio.wait_for(self.capture(), 10)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        self.assertEqual({url: socket.sent for url, socket in self.session.sockets}, {
            'wss://stream.bytick.com/v5/public/linear': [{'op': 'subscribe', 'args': [
                'allLiquidation.BTCUSDT', 'allLiquidation.ETHUSDT']}],
            'wss://stream.bytick.com/v5/public/option': [{'op': 'subscribe', 'args': [
                'publicTrade.BTC', 'publicTrade.ETH']}],
        })
        bodies = {record.body for record in self.records(result) if record.kind == 'ws_message'}
        self.assertLessEqual({LIQUIDATION, OPTION_TRADE}, bodies)
        export = self.root.parent / 'events.jsonl'
        verified = verify_run(result['root'], export=export)
        expected = [record.to_bytes() for record in self.records(result)]
        self.assertEqual(export.read_bytes().splitlines(), expected)
        with self.assertRaises(FileExistsError):
            verify_run(result['root'], export=export)
        self.assertEqual(export.read_bytes().splitlines(), expected)
        self.assertTrue(verified['feed_plan_initialization_verified'])
        self.assertTrue(verified['liquidation_pushes_observed'])
        self.assertEqual(verified['topics_seen'], ['allLiquidation.ETHUSDT', 'publicTrade.BTC'])

    async def test_incomplete_option_ack_fails_with_raw_prefix_verifiable(self):
        shipped = load(CONFIG / 'bybit-events.toml')
        self.config = replace(shipped, data_root=self.root)
        self.session = BybitSession()
        self.session.option_ack_topics = ['publicTrade.BTC']
        result = await asyncio.wait_for(self.capture(), 5)
        self.assertEqual(result['status'], 'failed', result)
        self.assertEqual(result['rejected_subscriptions'], 1)
        verified = verify_run(result['root'])
        self.assertTrue(verified['archive_verified'])
        self.assertFalse(verified['feed_plan_initialization_verified'])
        self.assertIn(OPTION_TRADE, [record.body for record in self.records(result) if record.kind == 'ws_message'])

    async def test_failed_verification_leaves_no_export_and_retains_the_native_burst(self):
        shipped = load(CONFIG / 'bybit-events.toml')
        self.config = replace(shipped, data_root=self.root)
        self.session = BybitSession()
        self.session.linear_control = b'{"op":"heartbeat","success":true,"conn_id":"linear-test"}'
        result = await asyncio.wait_for(self.capture(), 5)
        self.assertEqual(result['status'], 'failed', result)
        linear_messages = [record.body for record in self.records(result) if record.kind == 'ws_message'
                           and record.receipt.connection_id.startswith('linear-')]
        self.assertEqual(linear_messages[-2:], [self.session.linear_control, LIQUIDATION])

        export = self.root.parent / 'events.jsonl'
        before = set(export.parent.iterdir())
        with self.assertRaisesRegex(ValueError, 'unplanned Bybit linear'):
            verify_run(result['root'], export=export)
        self.assertEqual(set(export.parent.iterdir()), before)

    async def test_transport_loss_retains_received_payload_and_reopens_configured_route(self):
        shipped = load(CONFIG / 'bybit-events.toml')
        self.config = replace(shipped, data_root=self.root, duration_seconds=3,
            bybit_liquidation_symbols=('ETHUSDT',))
        self.session = BybitSession()
        task = await self.capture_until_ready()
        first = next(socket for url, socket in self.session.sockets if url.endswith('/linear'))
        last_payload = LIQUIDATION.replace(b'2258.9400', b'2258.9300')
        first.put(last_payload)
        first.incoming.put_nowait(ConnectionResetError('peer reset during receive burst'))
        result = await asyncio.wait_for(task, 5)
        self.assertEqual(result['status'], 'raw_capture_complete', result)
        linear = [socket for url, socket in self.session.sockets if url.endswith('/linear')]
        self.assertEqual([socket.sent for socket in linear], [[dict(op='subscribe', args=['allLiquidation.ETHUSDT'])]] * 2)
        records = self.records(result)
        self.assertIn(last_payload, [record.body for record in records if record.kind == 'ws_message'])
        controls = [(record.receipt.connection_id, strict_json(record.body))
                    for record in records if record.channel == 'capture_control']
        gaps = [(conn, value['event'], value.get('reason')) for conn, value in controls
                if value.get('route') == 'linear' and value['event'].startswith('gap_')]
        first_id, second_id = [conn for conn, event, reason in gaps if reason == 'connection_start']
        self.assertEqual(gaps, [(first_id, 'gap_start', 'connection_start'), (first_id, 'gap_end', None),
            (first_id, 'gap_start', 'connection_end'), (second_id, 'gap_start', 'connection_start'),
            (second_id, 'gap_end', None), (second_id, 'gap_start', 'connection_end')])
        self.assertTrue(verify_run(result['root'])['feed_plan_initialization_verified'])
