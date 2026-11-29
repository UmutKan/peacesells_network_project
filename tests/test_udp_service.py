import asyncio
import socket
import unittest
from common.protocol import MsgType, Packet
from server.auction_engine import AuctionEngine
from server.tcp_server import AuctionTCPServer
from server.udp_service import AuctionUDPService


class TestUDPService(unittest.TestCase):
    def test_discover_heartbeat_and_price_tick(self):
        async def run():
            # Testin gerçek sunucuyla çakışmaması için geçici portlar (49910 / 49911) kullanıyoruz
            engine = AuctionEngine(fair_mode=True, starting_price=250.0)
            tcp_server = AuctionTCPServer(engine=engine, port=49910, use_tls=False)
            udp_service = AuctionUDPService(engine=engine, tcp_server=tcp_server, udp_port=49911)

            await udp_service.start()
            ticker_task = asyncio.create_task(udp_service.run_price_ticker())

            # Basit bir istemci UDP soketi aç
            client_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            client_sock.settimeout(2.0)

            try:
                # 1. DISCOVER_REQ gönder -> DISCOVER_RESP bekle
                req = Packet(msg_type=MsgType.DISCOVER_REQ, seq_num=1)
                client_sock.sendto(req.encode(), ("127.0.0.1", 49911))

                # Gelen paketler arasında DISCOVER_RESP ve PRICE_TICK'i yakala
                got_discover = False
                got_price_tick = False

                # En fazla 3 saniye boyunca gelen paketleri oku
                loop = asyncio.get_running_loop()
                for _ in range(5):
                    data, _ = await loop.run_in_executor(None, client_sock.recvfrom, 4096)
                    pkt = Packet.decode(data)

                    if pkt.msg_type == MsgType.DISCOVER_RESP:
                        self.assertEqual(pkt.payload["tcp_port"], 49910)
                        got_discover = True
                    elif pkt.msg_type == MsgType.PRICE_TICK:
                        self.assertEqual(pkt.payload["current_price"], 250.0)
                        got_price_tick = True

                    if got_discover and got_price_tick:
                        break

                self.assertTrue(got_discover, "DISCOVER_RESP alınamadı")
                self.assertTrue(got_price_tick, "PRICE_TICK alınamadı")

                # 2. HEARTBEAT gönder -> HEARTBEAT yanıtı bekle
                hb = Packet(msg_type=MsgType.HEARTBEAT, session_id=1001, seq_num=9)
                client_sock.sendto(hb.encode(), ("127.0.0.1", 49911))

                got_hb = False
                for _ in range(5):
                    data, _ = await loop.run_in_executor(None, client_sock.recvfrom, 4096)
                    pkt = Packet.decode(data)
                    if pkt.msg_type == MsgType.HEARTBEAT:
                        self.assertEqual(pkt.session_id, 1001)
                        self.assertEqual(pkt.seq_num, 9)
                        got_hb = True
                        break

                self.assertTrue(got_hb, "HEARTBEAT yanıtı alınamadı")

            finally:
                client_sock.close()
                ticker_task.cancel()
                if udp_service.transport:
                    udp_service.transport.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()