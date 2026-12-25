"""Unit tests for the raw TCP/UDP RTU stream framing (receivers.extract_frames)."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "et2200_for_ha", "app"))

from receivers import extract_frames  # noqa: E402

FRAME_A = "020404010C027DC83A"  # SHT30 temperature/humidity reply
FRAME_B = "020404010B027BF9F9"  # SHT30 next reading


class TestExtractFrames(unittest.TestCase):
    def test_single_frame(self):
        buf = bytearray.fromhex(FRAME_A)
        self.assertEqual([f.hex().upper() for f in extract_frames(buf)], [FRAME_A])
        self.assertEqual(len(buf), 0)

    def test_two_frames_in_one_chunk(self):
        buf = bytearray.fromhex(FRAME_A + FRAME_B)
        self.assertEqual([f.hex().upper() for f in extract_frames(buf)], [FRAME_A, FRAME_B])
        self.assertEqual(len(buf), 0)

    def test_fragmented_stream(self):
        raw = bytes.fromhex(FRAME_A)
        buf = bytearray()
        got = []
        for i in range(len(raw)):
            buf.append(raw[i])
            got += extract_frames(buf)
        self.assertEqual([f.hex().upper() for f in got], [FRAME_A])
        self.assertEqual(len(buf), 0)

    def test_garbage_prefix_resync(self):
        buf = bytearray(b"\x00\xff\x55" + bytes.fromhex(FRAME_A) + b"\x00")
        self.assertEqual([f.hex().upper() for f in extract_frames(buf)], [FRAME_A])
        self.assertEqual(len(buf), 1)  # trailing 0x00 remains (needs more bytes)

    def test_bad_crc_resync_to_next_frame(self):
        bad = bytearray.fromhex(FRAME_A)
        bad[-1] ^= 0xFF
        buf = bytearray(bad) + bytearray.fromhex(FRAME_B)
        self.assertEqual([f.hex().upper() for f in extract_frames(buf)], [FRAME_B])

    def test_exception_response(self):
        # slave 2, function 0x84 (exception for 04), code 02, CRC
        from rtu import add_crc
        frame = add_crc(bytes.fromhex("028402"))
        buf = bytearray(frame)
        self.assertEqual([f.hex().upper() for f in extract_frames(buf)], [frame.hex().upper()])


if __name__ == "__main__":
    unittest.main()
