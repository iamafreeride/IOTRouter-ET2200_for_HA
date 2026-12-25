"""Unit tests for the Modbus write helpers used by the 調適 page."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "et2200_for_ha", "app"))

from rtu import (  # noqa: E402
    add_crc,
    build_read_request,
    build_write_registers,
    build_write_single,
    crc_ok,
    parse_response,
)


class TestModbusWriteHelpers(unittest.TestCase):
    def test_read_request_known_frame(self):
        self.assertEqual(build_read_request(2, 4, 0, 2).hex().upper(), "02040000000271F8")

    def test_write_single_crc(self):
        frame = build_write_single(2, 0x0010, 1234)
        self.assertTrue(crc_ok(frame))
        self.assertEqual(frame[:6].hex().upper(), "0206001004D2")

    def test_write_multiple_registers(self):
        frame = build_write_registers(2, 0x0010, [1, 2, 3])
        self.assertTrue(crc_ok(frame))
        self.assertEqual(frame[1], 0x10)
        self.assertEqual(frame[2:6].hex().upper(), "00100003")
        self.assertEqual(frame[6], 6)
        self.assertEqual(frame[7:13].hex().upper(), "000100020003")

    def test_parse_write_single_reply(self):
        frame = add_crc(bytes.fromhex("0206001004D2"))
        r = parse_response(frame)
        self.assertTrue(r["ok"])
        self.assertEqual(r["function"], 6)
        self.assertEqual(r["address"], 0x0010)
        self.assertEqual(r["value"], 1234)

    def test_parse_write_multiple_reply(self):
        frame = add_crc(bytes.fromhex("021000100003"))
        r = parse_response(frame)
        self.assertTrue(r["ok"])
        self.assertEqual(r["function"], 16)
        self.assertEqual(r["address"], 0x0010)
        self.assertEqual(r["count"], 3)


if __name__ == "__main__":
    unittest.main()
