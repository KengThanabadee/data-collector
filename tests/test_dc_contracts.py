import dataclasses
import json
import unittest

from data_collector.contracts import RawRecord, canonical
from tests.helpers import key, raw


class ContractsTests(unittest.TestCase):
    def test_identity_text_rejects_c0_controls_and_preserves_unicode(self):
        for codepoint in range(32):
            with self.subTest(codepoint=codepoint),self.assertRaises(ValueError):
                key(native_symbol='BTC-'+chr(codepoint)+'-C')
        for value in ('BTC-31OCT26-100000-C','สัญญา','BTC-\u00a0-C','BTC-\x7f-C','BTC-\U0001f30f-C'):
            self.assertEqual(key(native_symbol=value).native_symbol,value)
        for value in ('',None,123,b'BTC'):
            with self.subTest(value=value),self.assertRaises(ValueError):key(native_symbol=value)

    def test_native_body_exact_decimal_unknown_and_binary(self):
        for body in [b'{"p":0.123456789012345678901234567890,"new_field":42}', b'\x00\xff\xe0', b'']:
            record = raw(body=body)
            decoded = RawRecord.from_bytes(record.to_bytes())
            self.assertEqual(decoded.body, body)
            self.assertEqual(decoded.record_id, record.record_id)

    def test_contract_family_settlement_symbol_reuse_and_venue_are_distinct(self):
        base = key()
        variants = [base, key(native_product="linear_option"), key(venue="bybit"),
                    key(environment="testnet"), key(listing_incarnation="listing-2")]
        self.assertEqual(len({v.key_id for v in variants}), 5)
        with self.assertRaises(ValueError):
            raw(instrument=key(venue="binance"))

    def test_receipt_identity_ignores_wall_clock_but_not_session(self):
        receipt = raw().receipt
        self.assertEqual(receipt.record_id, dataclasses.replace(receipt, receive_utc_ns=1).record_id)
        self.assertNotEqual(receipt.record_id, dataclasses.replace(receipt, process_session_id="next").record_id)
        for bad in [True, -1, 1.0]:
            with self.assertRaises(ValueError):
                dataclasses.replace(receipt, receive_seq=bad)

    def test_reject_corrupt_and_ambiguous_envelopes(self):
        original = json.loads(raw().to_bytes())
        for field, value in [("record_id", "0"*64), ("schema", "dc.raw/99")]:
            with self.assertRaises(ValueError):
                RawRecord.from_bytes(canonical(original | {field: value}))
        for value in [original["payload"] | {"data": "eA=="}, original["payload"] | {"bytes": True}]:
            with self.assertRaises(ValueError):
                RawRecord.from_bytes(canonical(original | {"payload": value}))
        with self.assertRaises(ValueError):
            RawRecord.from_bytes(b'{"schema":1,"schema":2}')
        with self.assertRaises(ValueError):
            RawRecord.from_bytes(raw().to_bytes(), max_body_bytes=1)
        for fields in (b'{"value":NaN}', b'{"value":1e9999}', b'{"a":1,"a":2}'):
            with self.assertRaises(ValueError):
                raw(native_fields_json=fields)
