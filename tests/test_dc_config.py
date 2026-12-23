from dataclasses import FrozenInstanceError, fields, replace
import json
from pathlib import Path
import tempfile
import unittest

from data_collector.config import DiscoveryConfig, MAX_CONFIG_BYTES, load
from data_collector.contracts import strict_json
from tests.helpers import FIXTURES


class EventConfigTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.path = self.root / "collector.toml"
        self.body = ('[data_collector]\nschema = "dc.config/2"\nenvironment = "production"\nvenue = "bybit"\n'
                     'data_root = "archive"\nevent_streams = true\nraw_processes = 1\n')

    def read(self, body=None):
        self.path.write_text(self.body if body is None else body)
        return load(self.path)

    def test_defaults_relative_paths_and_no_side_effects(self):
        config = self.read()
        self.assertEqual(config.data_root, self.root / "archive")
        self.assertEqual((config.duration_seconds, config.max_frames, config.max_bytes), (0, 0, 0))
        self.assertEqual((config.bybit_rest_host, config.bybit_ws_host), ("api.bybit.com", "stream.bybit.com"))
        self.assertFalse(config.data_root.exists())
        with self.assertRaises(FrozenInstanceError):
            config.environment = "production"

    def test_config_json_keeps_every_field_recorded_before_the_cleanup(self):
        recorded = json.loads((FIXTURES / "golden/bybit/config.json").read_bytes())
        self.assertEqual({field.name for field in fields(DiscoveryConfig)}, set(recorded))
        config = self.read()
        self.assertEqual(set(strict_json(config.to_bytes())), set(recorded))
        self.assertEqual(replace(config, timeout_seconds=30).config_sha256, config.config_sha256)
        self.assertNotEqual(replace(config, timeout_seconds=15).config_sha256, config.config_sha256)

    def test_only_single_process_production_event_streams_are_accepted(self):
        for old, new in (("event_streams = true", "event_streams = false"), ('"production"', '"testnet"'),
                         ('"bybit"', '"deribit"'), ("raw_processes = 1", "raw_processes = 2"),
                         ("raw_processes = 1", 'raw_processes = 1\ncapture_mode = "snapshots"'),
                         ("raw_processes = 1", 'raw_processes = 1\nsymbols = ["BTC-X-C"]')):
            with self.subTest(new=new), self.assertRaisesRegex(ValueError, "event_streams"):
                self.read(self.body.replace(old, new))

    def test_wrong_tables_unknown_and_missing_fields_are_rejected(self):
        for body in (self.body + "[extra]\nvalue = 1\n",
                     self.body + 'token = "never archive"\n',
                     self.body.replace('schema = "dc.config/2"\n', ""),
                     self.body.replace("dc.config/2", "dc.config/3"),
                     self.body.replace('environment = "production"\n', ""),
                     self.body.replace('data_root = "archive"\n', ""),
                     self.body + "#" * MAX_CONFIG_BYTES):
            with self.subTest(body=body[-60:]), self.assertRaises(ValueError):
                self.read(body)
        self.path.write_bytes(b"\xff")
        with self.assertRaises(ValueError):
            load(self.path)

    def test_out_of_range_values_are_rejected(self):
        for field, value in (("timeout_seconds", "0"), ("timeout_seconds", "61"), ("timeout_seconds", "1.0"),
                             ("warmup_timeout_seconds", "601"), ("bootstrap_timeout_seconds", "601"),
                             ("raw_segment_bytes", "1048575"), ("raw_segment_bytes", "67108865"),
                             ("duration_seconds", "-1"), ("max_frames", "true"), ("max_bytes", '"1"'),
                             ("chronyc", '"-c"'), ("bybit_liquidation_symbols", "[]"),
                             ("bybit_liquidation_symbols", '["BTCUSDT", "BTCUSDT"]'),
                             ("bybit_ws_host", '"wss://stream.bytick.com"'), ("bybit_ws_host", '"stream.bytick.com/v5"')):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                self.read(self.body + f"{field} = {value}\n")
