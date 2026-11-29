import asyncio
import time
import unittest
from server.auction_engine import AuctionEngine


class TestAuctionEngine(unittest.TestCase):
    def test_fair_mode_slow_user_wins_if_clicked_earlier(self):
        """Adil mod AÇIK: Yavaş kullanıcı 0.05s önce tıkladıysa 300ms geç gelse de kazanmalı."""
        async def run():
            engine = AuctionEngine(fair_mode=True, fairness_window=0.45, starting_price=100.0)
            loop_task = asyncio.create_task(engine.run_fair_ordering_loop())

            now = time.time()
            # Hızlı kullanıcı (10ms): now + 0.05 anında tıkladı, hemen sunucuya ulaştı
            fast_task = asyncio.create_task(
                engine.submit_bid(1001, "HizliAli", 1, 150.0, "tx-fast", client_ts=now + 0.05)
            )

            # Yavaş kullanıcı (250ms ağ gecikmesi simülasyonu): aslında 'now' anında (daha erken) tıkladı
            await asyncio.sleep(0.25)
            slow_task = asyncio.create_task(
                engine.submit_bid(1002, "YavasVeli", 1, 150.0, "tx-slow", client_ts=now)
            )

            fast_res, slow_res = await asyncio.gather(fast_task, slow_task)
            loop_task.cancel()

            self.assertEqual(slow_res["status"], "Accepted")
            self.assertEqual(fast_res["status"], "Outbid")

        asyncio.run(run())

    def test_fcfs_mode_fast_user_wins(self):
        """Adil mod KAPALI: Önce ulaşan (HizliAli) kazanır."""
        async def run():
            engine = AuctionEngine(fair_mode=False, starting_price=100.0)
            now = time.time()

            fast_res = await engine.submit_bid(1001, "HizliAli", 1, 150.0, "tx-fast", client_ts=now + 0.05)
            slow_res = await engine.submit_bid(1002, "YavasVeli", 1, 150.0, "tx-slow", client_ts=now)

            self.assertEqual(fast_res["status"], "Accepted")
            self.assertEqual(slow_res["status"], "Outbid")

        asyncio.run(run())

    def test_duplicate_bid_prevented(self):
        """Aynı tx_id iki kez gönderilirse ikincisi Duplicate dönmeli."""
        async def run():
            engine = AuctionEngine(fair_mode=False, starting_price=100.0)
            r1 = await engine.submit_bid(1001, "Umut", 1, 120.0, "tx-ayni-1", client_ts=time.time())
            r2 = await engine.submit_bid(1001, "Umut", 1, 120.0, "tx-ayni-1", client_ts=time.time())

            self.assertEqual(r1["status"], "Accepted")
            self.assertEqual(r2["status"], "Duplicate")

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()