"""Shared synthetic fixtures and fakes; never exchange observations.

Test modules import shared fixtures from here only, never from each other.
"""
import asyncio
from contextlib import contextmanager
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import threading
import time
from unittest.mock import patch

import aiohttp

from data_collector.clock import ClockMonitor, ClockSample
from data_collector.clocklog import CONTROL, SOURCE, ClockPin, _record, validate_clock_source
from data_collector.contracts import InstrumentKey, Provenance, RawRecord, Receipt, canonical, digest, strict_json
from data_collector.journal import Journal, JournalLimits
from data_collector.lane import ArchiveLane, PENDING_CLOCK_EPOCH
from data_collector.queues import ByteQueue, QueueLimits
from data_collector.segments import SegmentLimits, iter_segment_records
from data_collector.writer import SessionWriter
from data_collector.minute_files import body_fields, utc


FIXTURES = Path(__file__).parent / "fixtures"
CONFIG = Path(__file__).parents[1] / "config"

# Recorded venue replies.
DERIBIT_MINUTE_REPLIES = {
    (row["method"], tuple(sorted(row["params"].items()))): row["body"].encode()
    for row in json.loads((FIXTURES / "dc_deribit_minute_rest.json").read_bytes())
}
BYBIT_MINUTE_REPLIES = json.loads((FIXTURES / "dc_bybit_minute_rest.json").read_bytes())
BINANCE_EVENTS = json.loads((FIXTURES / "dc_binance_selected.json").read_text())
BYBIT_OPTION_TRADE, BYBIT_OPTION_PONG = (
    json.loads((FIXTURES / "dc_bybit_options.json").read_text())["samples"][kind]["body"].encode()
    for kind in ("trade", "pong"))
# https://bybit-exchange.github.io/docs/v5/ws/connect
BYBIT_LINEAR_PONG = b'{"success":true,"ret_msg":"pong","conn_id":"linear-test","req_id":"","op":"ping"}'
# Representative hedge-perp push using the documented all-liquidation schema.
# https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation
BYBIT_LIQUIDATION = (b'{"topic":"allLiquidation.ETHUSDT", "type":"snapshot", "ts":1739502303204, "data":['
                     b'{"T":1739502302929,"s":"ETHUSDT","S":"Sell","v":"0.34","p":"2258.9400"},'
                     b'{"T":1739502303040,"s":"ETHUSDT","S":"Buy","v":"0.01","p":"2258.9500"}]}')


def record(archive,key,result,params=None,method="public/get_index_price",ok=True,raw=None,at=None):
    at=time.time() if at is None else at
    body=raw if raw is not None else json.dumps({"jsonrpc":"2.0","result":result}).encode()
    r={k:archive.context[k] for k in ("schema_version","run_id","job_kind","environment","currency","scheduled_slot_utc")}
    r.update(logical_request_id=key,attempt=1,method=method,parameters=params or {},ok=ok,
             request_started_epoch_ms=at*1000,response_received_epoch_ms=(at+.1)*1000,
             request_started_utc=utc(at),response_received_utc=utc(at+.1),quality_flags=[],body_complete=True,
             http_status=200,**body_fields(body))
    return archive.append(r)


def key(**changes):
    return InstrumentKey(**(dict(venue="deribit", environment="production", native_product="option",
        native_symbol="BTC-SYNTHETIC-C", listing_incarnation="listing-1") | changes))


def raw(seq=0, body=b'{"price":0.123456789012345678901234567890}', **changes):
    values = dict(receipt=Receipt("capture", "process", "connection", seq, 100, 50, "epoch"),
        venue="deribit", environment="production", native_product="option", channel="synthetic",
        kind="ws_message", body=body, provenance=Provenance("a"*64, "b"*64, "c"*64), instrument=key())
    return RawRecord(**(values | changes))


def tracking(utc,**changes):
    """Synthetic `chronyc -c tracking` output at UTC nanoseconds `utc`."""
    fields=['CB00710F','192.0.2.1','3',str(Decimal(utc)/1_000_000_000),'0','0','0','0','0','0','0','0','64.2','Normal']
    for key,value in changes.items():fields[int(key[1:])]=value
    return (','.join(fields)+'\n').encode()


def replay_clock(records, *, venue='deribit', provenance=Provenance('a'*64, 'b'*64, 'c'*64), policy, pin):
    """Recompute every stored clock assessment from its measurement; return the last one.

    A measurement must stand directly before its assessment, and the log must end at `pin`.
    """
    monitor=ClockMonitor('process',**policy);actual=ClockPin(0,None,None);source=assessment=None
    for record in records:
        connection=record.receipt.connection_id
        if source is not None and connection!=CONTROL:raise ValueError('clock measurement without its assessment')
        if connection==SOURCE:source=record
        elif connection==CONTROL:
            body=strict_json(record.body);sample=ClockSample(**body['sample']);ordinal=body['ingress_ordinal']
            validate_clock_source(source,sample,(venue,'production'),'capture','process',provenance,actual.count)
            assessment=monitor.sample(sample,ingress_ordinal=ordinal)
            expected=_record(sample,assessment,source,ordinal,policy,actual.count,actual.head_sha256)
            if record.to_bytes()!=expected.to_bytes():raise ValueError('stored clock assessment differs')
            actual=ClockPin(actual.count+1,digest(record.to_bytes()),record.record_id);source=None
    if source is not None or actual!=pin:raise ValueError('incomplete clock log')
    return assessment


def liquidation_push(number, size=0):
    """Synthetic Binance liquidation push, padded to at least `size` bytes to fill segments."""
    return canonical(dict(stream='!forceOrder@arr',
        data=dict(e='forceOrder', E=number, o=dict(s='BTCUSDT', padding='x'*size))))


class Socket:
    """Fake websocket that queues pushed frames; its session answers what is sent."""
    def __init__(self):
        self.incoming=asyncio.Queue();self.sent=[];self.closed=False
    def put(self,value):
        body=value if isinstance(value,bytes) else canonical(value)
        self.incoming.put_nowait(aiohttp.WSMessage(aiohttp.WSMsgType.BINARY,body,''))
    async def receive(self):return await self.incoming.get()
    async def close(self):self.closed=True


class BinanceEventSession:
    """Fake Binance public session that acknowledges and pushes the recorded liquidation, then `pushes`."""
    def __init__(self):
        self.sockets=[];self.reject=False;self.quiet=False;self.pushes=()
    async def __aenter__(self):return self
    async def __aexit__(self,*args):pass
    async def ws_connect(self,url,**kwargs):
        socket=Socket();self.sockets.append((url,socket))
        async def send(body):
            value=strict_json(body.encode());socket.sent.append(value)
            if self.reject:
                socket.put(dict(id=1,code=-1003,msg='Too many requests'));return
            socket.put(BINANCE_EVENTS['samples']['ack'].encode())
            for topic in () if self.quiet else value['params']:
                socket.put(BINANCE_EVENTS['samples'][topic].encode())
            for push in self.pushes:socket.put(push)
        socket.send_str=send
        return socket


class BybitEventSession:
    """Fake Bybit public session that acknowledges and pushes recorded event frames."""
    def __init__(self):
        self.sockets = []
        self.option_ack_topics = ['publicTrade.ETH', 'publicTrade.BTC']
        self.linear_control = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def ws_connect(self, url, **kwargs):
        socket = Socket()
        self.sockets.append((url, socket))

        async def send(body):
            value = strict_json(body.encode())
            socket.sent.append(value)
            if value['op'] == 'ping':
                socket.put(BYBIT_LINEAR_PONG if url.endswith('/linear') else BYBIT_OPTION_PONG)
            elif url.endswith('/linear'):
                socket.put(b'{"success":true,"ret_msg":"","conn_id":"linear-test","req_id":"","op":"subscribe"}')
                if self.linear_control is not None:
                    socket.put(self.linear_control)
                socket.put(BYBIT_LIQUIDATION)
            else:
                socket.put(canonical(dict(success=True, type='COMMAND_RESP', conn_id='option-test',
                    data=dict(failTopics=[], successTopics=self.option_ack_topics))))
                socket.put(BYBIT_OPTION_TRADE)

        async def receive():
            message = await socket.incoming.get()
            if isinstance(message, Exception):
                raise message
            return message

        socket.send_str = send
        socket.receive = receive
        return socket


class AppHarness:
    """Mixin for capture tests: a temporary data root and a deterministic app clock."""
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()/'data'
        self.offset = 0
        self.reads = 0

    def observe(self):
        return time.time_ns()+self.offset,time.monotonic_ns()+self.offset,'test-boot'

    async def clock_read(self,*args):
        self.reads+=1
        return 0,tracking(self.observe()[0]),b''

    async def clock_wait(self,deadline):
        if self.reads<4:
            self.offset+=max(0,deadline-self.observe()[1])
            await asyncio.sleep(0)
        else:await asyncio.Event().wait()


class LaneHarness:
    """Mixin for lane tests: synthetic lanes, records and clock requests on a manual clock."""
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name); self.counter = 0
        self.mono = [1000]
        self.utc = 1_700_000_000_000_000_000

    def observe(self):
        return self.utc+self.mono[0]-1000,self.mono[0],'epoch'

    def lane(self, *, venue='deribit', queue=None, observe=None, max_connections=4):
        self.counter += 1
        root = self.root/str(self.counter)
        provenance = Provenance('a'*64,'b'*64,'c'*64)
        writer = SessionWriter(root/'wal',root/'archive',venue=venue,environment='production',capture_id='capture',
            process_session_id='process',provenance=provenance,started_utc_ns=self.utc,now_ns=lambda:self.mono[0],
            limits=JournalLimits(max_record_bytes=131072,target_bytes=12000,max_streams=16),
            segment_limits=SegmentLimits(max_record_bytes=131072,max_uncompressed_bytes=262144,max_compressed_bytes=262144))
        emergency_path = root/'emergency.wal'
        emergency = Journal(emergency_path,venue=venue,environment='production',create=True,
                            limits=JournalLimits(max_record_bytes=131072))
        q = queue or ByteQueue(QueueLimits(max_bytes=131072,max_items=8,max_item_bytes=32768),now_ns=lambda:self.mono[0])
        lane = ArchiveLane(writer,q,emergency_writer=emergency,observe=observe or self.observe,max_connections=max_connections,
                           clock_policy=self.clock_policy())
        lane.test_task = None
        self.addCleanup(writer.abort); self.addCleanup(emergency.close)
        async def cleanup():
            lane.stop()
            task = lane.test_task
            if task is None:task = asyncio.create_task(lane.run())
            await asyncio.wait_for(asyncio.gather(task,return_exceptions=True),5)
        self.addAsyncCleanup(cleanup)
        return lane,emergency_path

    def received(self, lane, seq=0, *, connection='connection', **changes):
        """A raw record as the event capture admits it: exact receipt clocks, epoch still pending."""
        utc,mono,_ = self.observe()
        return raw(seq,venue=lane.identity['venue'],instrument=key(venue=lane.identity['venue']),
            receipt=Receipt('capture','process',connection,seq,utc,mono,PENDING_CLOCK_EPOCH),**changes)

    def start(self, lane):
        task = asyncio.create_task(lane.run()); lane.test_task=task
        return task

    def records(self, lane):
        return [record for path in lane.segments for record in iter_segment_records(path)]

    def controls(self, lane):
        return [strict_json(r.body) for r in self.records(lane) if r.channel=='runtime_events']

    def clock_policy(self):
        return dict(sample_interval_ns=60,max_sample_age_ns=60,max_offset_ns=100,step_tolerance_ns=2,max_epochs=8)

    def clock_request(self,lane,sequence=0):
        utc,mono,_=self.observe()
        source=RawRecord(Receipt('capture','process',SOURCE,sequence,utc,mono,'measurement'),
            lane.identity['venue'],'production','control','clock_measurement','control',b'original clock provider output',lane.provenance)
        return ClockSample(utc,mono,0,0,'boot',digest(source.to_bytes())),source

    def clock_replay(self,lane):
        """Check the lane's stored clock log and return its last assessment."""
        return replay_clock(self.records(lane),venue=lane.identity['venue'],provenance=lane.provenance,
            policy=self.clock_policy(),pin=lane._clock.pin)

    async def measured(self, lane):
        """Start the lane and commit its first clock sample, as a run does before any capture."""
        self.start(lane)
        return await asyncio.wait_for(lane.submit_clock(*self.clock_request(lane)),5)

    @contextmanager
    def held(self, lane, method='append_batch', when=lambda value:True):
        """Hold matching disk writes; yields (entered, release) events."""
        entered,release = threading.Event(),threading.Event()
        self.addCleanup(release.set)
        original = getattr(lane.writer,method)
        def gated(value):
            if when(value):
                entered.set()
                if not release.wait(3):raise OSError('test gate timeout')
            return original(value)
        with patch.object(lane.writer,method,side_effect=gated):
            yield entered,release
