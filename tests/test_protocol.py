import asyncio
import unittest
from common.protocol import Flags, HEADER_SIZE, MsgType, Packet, ProtocolError, read_tcp_packet


class TestProtocol(unittest.TestCase):
    def test_encode_decode_roundtrip(self):
        pkt = Packet(
            msg_type=MsgType.BID,
            session_id=1042,
            seq_num=7,
            flags=Flags.ACK_REQUIRED | Flags.RETRY,
            payload={"item_id": 1, "amount": 250.5, "tx_id": "tx-999", "client_ts": 1700000.123},
        )
        raw = pkt.encode()
        self.assertGreaterEqual(len(raw), HEADER_SIZE)

        decoded = Packet.decode(raw)
        self.assertEqual(decoded.msg_type, MsgType.BID)
        self.assertEqual(decoded.session_id, 1042)
        self.assertEqual(decoded.seq_num, 7)
        self.assertEqual(decoded.flags, Flags.ACK_REQUIRED | Flags.RETRY)
        self.assertEqual(decoded.payload["amount"], 250.5)

    def test_corrupted_crc_rejected(self):
        pkt = Packet(msg_type=MsgType.HELLO, payload={"user": "ali"})
        raw = bytearray(pkt.encode())
        raw[-1] ^= 0xFF  # Son byte'ı boz
        with self.assertRaises(ProtocolError):
            Packet.decode(bytes(raw))

    def test_tcp_fragmented_stream_framing(self):
        async def run():
            reader = asyncio.StreamReader()
            p1 = Packet(msg_type=MsgType.HELLO, session_id=1, seq_num=1, payload={"user": "a"}).encode()
            p2 = Packet(msg_type=MsgType.HEARTBEAT, session_id=1, seq_num=2).encode()
            combined = p1 + p2

            # Paketleri 5'er byte parçalar halinde akışa bas (TCP parçalanma simülasyonu)
            for i in range(0, len(combined), 5):
                reader.feed_data(combined[i : i + 5])
            reader.feed_eof()

            r1 = await read_tcp_packet(reader)
            r2 = await read_tcp_packet(reader)
            r3 = await read_tcp_packet(reader)

            self.assertEqual(r1.msg_type, MsgType.HELLO)
            self.assertEqual(r2.msg_type, MsgType.HEARTBEAT)
            self.assertIsNone(r3)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()