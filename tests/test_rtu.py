"""Unit tests for rtu.py - run with:  python -m unittest discover -s tests -v"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "et2200_for_ha", "app"))

import rtu  # noqa: E402


class TestCRC(unittest.TestCase):
    def test_crc_manual_examples(self):
        # 中盛科技 ZS-SHT30 手冊 p10 的範例（CRC 驗算）
        self.assertEqual(rtu.add_crc(bytes.fromhex("0106000A0002")).hex().upper(), "0106000A00022809")
        self.assertEqual(rtu.add_crc(bytes.fromhex("0106000B0004")).hex().upper(), "0106000B0004F9CB")
        self.assertEqual(rtu.add_crc(bytes.fromhex("010400000001")).hex().upper(), "01040000000131CA")
        self.assertTrue(rtu.crc_ok(bytes.fromhex("01040203E8B98E")))

    def test_et2200_heartbeat_command(self):
        req = rtu.parse_request(bytes.fromhex("02040000000271F8"))
        self.assertEqual(req, {"slave": 2, "function": 4, "start": 0, "count": 2})

    def test_build_read_request(self):
        self.assertEqual(rtu.build_read_request(2, 4, 0, 2).hex().upper(), "02040000000271F8")


class TestResponses(unittest.TestCase):
    def test_real_frame(self):
        # 2026-12-25 ET2200 MQTT 實際回報: 02 04 04 010C 027D C83A
        p = rtu.parse_response(bytes.fromhex("020404010C027DC83A"))
        self.assertTrue(p["ok"])
        self.assertEqual(p["slave"], 2)
        self.assertEqual(p["function"], 4)
        self.assertEqual(p["words"], [0x010C, 0x027D])

    def test_bad_crc(self):
        p = rtu.parse_response(bytes.fromhex("020404010C027DC83B"))
        self.assertFalse(p["ok"])
        self.assertEqual(p["error"], "bad_crc")

    def test_manual_single_register(self):
        p = rtu.parse_response(bytes.fromhex("01040203E8B98E"))
        self.assertTrue(p["ok"])
        self.assertEqual(p["words"], [1000])

    def test_exception(self):
        frame = rtu.add_crc(bytes.fromhex("018302"))
        p = rtu.parse_response(frame)
        self.assertFalse(p["ok"])
        self.assertEqual(p["error"], "exception_2")

    def test_length_mismatch(self):
        frame = rtu.add_crc(bytes.fromhex("020404010C"))
        # bytecount says 4 data bytes but only one register (2 bytes) follows
        self.assertEqual(rtu.parse_response(frame)["error"], "length_mismatch")


class TestDecode(unittest.TestCase):
    TEMP = {"key": "temperature", "address": 0, "type": "uint16", "scale": 0.1, "offset": 0,
            "precision": 1, "sign_mode": "offset10000"}

    def test_positive_temp(self):
        self.assertEqual(rtu.decode_register(self.TEMP, [0x010C, 0x027D], 0), 26.8)

    def test_negative_temp(self):
        # 10250 -> -25.0 C (手冊公式)
        self.assertEqual(rtu.decode_register(self.TEMP, [10250], 0), -25.0)
        self.assertEqual(rtu.decode_register(self.TEMP, [10000], 0), 0.0)

    def test_humidity(self):
        reg = {"key": "humidity", "address": 1, "type": "uint16", "scale": 0.1, "precision": 1}
        self.assertEqual(rtu.decode_register(reg, [0x010C, 0x027D], 0), 63.7)

    def test_out_of_range_returns_none(self):
        self.assertIsNone(rtu.decode_register(self.TEMP, [250], 10))

    def test_float32_big(self):
        reg = {"key": "t", "address": 2, "type": "float32", "scale": 1, "precision": 2}
        self.assertEqual(rtu.decode_register(reg, [0, 0, 0x41C8, 0x0000], 0), 25.0)

    def test_float32_word_swap(self):
        reg = {"key": "t", "address": 2, "type": "float32", "scale": 1, "precision": 2, "word_order": "little"}
        self.assertEqual(rtu.decode_register(reg, [0, 0, 0x0000, 0x41C8], 0), 25.0)

    def test_int16_negative(self):
        reg = {"key": "x", "address": 0, "type": "int16", "scale": 0.1, "precision": 1}
        self.assertEqual(rtu.decode_register(reg, [0xFFFF], 0), -0.1)

    def test_uint32(self):
        reg = {"key": "x", "address": 0, "type": "uint32", "scale": 1, "precision": 0}
        self.assertEqual(rtu.decode_register(reg, [0x0001, 0x0002], 0), 65538)

    def test_bits(self):
        reg = {"key": "b", "address": 3, "type": "bool"}
        self.assertTrue(rtu.decode_bits(reg, [0, 0, 0, 1, 0, 0, 0, 0], 0))
        self.assertFalse(rtu.decode_bits(reg, [0, 0, 0, 0, 0, 0, 0, 0], 0))


if __name__ == "__main__":
    unittest.main()
