import argparse
import asyncio
import csv
import os
import random
import time
from typing import List, Optional

from client.client_app import AuctionClient
from common.protocol import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT, MsgType, Packet


class SimulatedLatencyClient(AuctionClient):
    """
    Windows'ta ek araç (tc/netem) gerekmeden ağ gecikmesi, jitter ve
    paket kaybı (TCP retransmission gecikmesi) simüle eden istemci.
    client_ts tıklama anında alındığı için gecikme yalnızca paketin ağda
    geçirdiği süreyi (uplink) etkiler.
    """

    def __init__(
        self,
        *args,
        one_way_delay_ms: float = 10.0,
        jitter_ms: float = 5.0,
        loss_prob: float = 0.0,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.one_way_delay_ms = one_way_delay_ms
        self.jitter_ms = jitter_ms
        self.loss_prob = loss_prob

    async def _send_tcp(self, packet: Packet):
        # Yalnızca BID paketlerine yapay ağ gecikmesi uygula (saat senkronizasyonu yerel saatle tutarlı kalır)
        if packet.msg_type == MsgType.BID:
            delay_ms = max(
                0.0,
                self.one_way_delay_ms + random.uniform(-self.jitter_ms, self.jitter_ms),
            )
            # Paket kaybı simülasyonu: TCP paket düştüğünde yeniden iletim (retransmit) ek gecikmesi ekler
            if self.loss_prob > 0 and random.random() < self.loss_prob:
                delay_ms += random.uniform(80.0, 140.0)
            await asyncio.sleep(delay_ms / 1000.0)

        await super()._send_tcp(packet)


async def run_fairness_test(
    rounds: int,
    laggy_delay_ms: float,
    fast_delay_ms: float,
    lead_ms: float,
    loss_prob: float,
    host: str,
    port: int,
    use_tls: bool,
    mode_label: str,
    csv_path: Optional[str],
):
    print(f"=== ADALET TESTİ BAŞLIYOR ({mode_label.upper()}) ===")
    print(f"Hedef: {host}:{port} | TLS: {'AÇIK' if use_tls else 'KAPALI'} | Tur: {rounds}")
    print(
        f"Laggy Bot: {laggy_delay_ms} ms tek yön gecikme (%{loss_prob * 100:.0f} kayıp) — {lead_ms} ms ÖNCE tıklar"
    )
    print(f"Fast Bot : {fast_delay_ms} ms tek yön gecikme — {lead_ms} ms SONRA tıklar\n")

    laggy_bot = SimulatedLatencyClient(
        username="laggy_bot",
        host=host,
        tcp_port=port,
        udp_port=DEFAULT_UDP_PORT,
        use_tls=use_tls,
        verbose=False,
        one_way_delay_ms=laggy_delay_ms,
        jitter_ms=10.0,
        loss_prob=loss_prob,
    )
    fast_bot = SimulatedLatencyClient(
        username="fast_bot",
        host=host,
        tcp_port=port,
        udp_port=DEFAULT_UDP_PORT,
        use_tls=use_tls,
        verbose=False,
        one_way_delay_ms=fast_delay_ms,
        jitter_ms=2.0,
        loss_prob=0.0,
    )

    # 1. Botları bağla ve dinleyicileri başlat
    await asyncio.gather(laggy_bot.connect(), fast_bot.connect())
    tasks = [
        asyncio.create_task(laggy_bot.run_connection_manager()),
        asyncio.create_task(fast_bot.run_connection_manager()),
        asyncio.create_task(laggy_bot.run_periodic_tasks()),
        asyncio.create_task(fast_bot.run_periodic_tasks()),
    ]

    # İlk clock sync yanıtının oturması için kısa bekleme
    await asyncio.sleep(0.5)

    current_price = float(laggy_bot.auction_state.get("current_price", 100.0))
    results: List[dict] = []

    laggy_wins = 0
    fast_wins = 0
    other_outcomes = 0

    try:
        for r in range(1, rounds + 1):
            bid_amount = current_price + (r * 10.0)

            async def send_laggy():
                t_click = time.perf_counter()
                ack = await asyncio.wait_for(
                    laggy_bot.place_bid(amount=bid_amount, wait_ack=True),
                    timeout=10.0,
                )
                return ack, (time.perf_counter() - t_click) * 1000.0

            async def send_fast():
                # Fast bot, laggy bot'tan lead_ms (varsayılan 50 ms) DAHA SONRA tıklar
                await asyncio.sleep(lead_ms / 1000.0)
                t_click = time.perf_counter()
                ack = await asyncio.wait_for(
                    fast_bot.place_bid(amount=bid_amount, wait_ack=True),
                    timeout=10.0,
                )
                return ack, (time.perf_counter() - t_click) * 1000.0

            (laggy_ack, laggy_lat), (fast_ack, fast_lat) = await asyncio.gather(
                send_laggy(), send_fast()
            )

            laggy_status = (laggy_ack or {}).get("status", "Timeout")
            fast_status = (fast_ack or {}).get("status", "Timeout")

            if laggy_status == "Accepted" and fast_status != "Accepted":
                winner = "laggy_bot"
                laggy_wins += 1
            elif fast_status == "Accepted" and laggy_status != "Accepted":
                winner = "fast_bot"
                fast_wins += 1
            else:
                winner = "other"
                other_outcomes += 1

            print(
                f"Tur {r:02d} ({bid_amount:6.1f} TL) | "
                f"Laggy: {laggy_status:8s} ({laggy_lat:5.1f}ms) | "
                f"Fast: {fast_status:8s} ({fast_lat:5.1f}ms) -> Kazanan: {winner}"
            )

            results.append(
                {
                    "mode": mode_label,
                    "round": r,
                    "amount": bid_amount,
                    "laggy_status": laggy_status,
                    "fast_status": fast_status,
                    "laggy_latency_ms": round(laggy_lat, 2),
                    "fast_latency_ms": round(fast_lat, 2),
                    "winner": winner,
                }
            )

            # Sonraki tura geçmeden önce pencerenin tamamen boşalması için kısa ara
            await asyncio.sleep(0.15)

    finally:
        # Temiz kapatma (WinError 6 önlemi)
        laggy_bot._running = False
        fast_bot._running = False
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        laggy_bot.stop()
        fast_bot.stop()

    # Özet Rapor
    fairness_rate = (laggy_wins / rounds) * 100.0 if rounds > 0 else 0.0
    print("\n================ ADALET TESTİ RAPORU ================")
    print(f"Test Modu           : {mode_label.upper()}")
    print(f"Toplam Tur          : {rounds}")
    print(f"Laggy Bot Kazandı   : {laggy_wins} / {rounds} (%{fairness_rate:.1f})  <-- ÖNCE TIKLAYAN")
    print(f"Fast Bot Kazandı    : {fast_wins} / {rounds} (%{(fast_wins / rounds) * 100.0:.1f})  <-- SONRA TIKLAYAN")
    if other_outcomes:
        print(f"Diğer / Hata        : {other_outcomes}")
    print("=====================================================")

    if csv_path:
        parent_dir = os.path.dirname(csv_path)
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "mode",
                    "round",
                    "amount",
                    "laggy_status",
                    "fast_status",
                    "laggy_latency_ms",
                    "fast_latency_ms",
                    "winner",
                ],
            )
            writer.writeheader()
            writer.writerows(results)
        print(f"[CSV] Sonuçlar kaydedildi: {csv_path}")


def main():
    parser = argparse.ArgumentParser(description="PeaceSells Adalet (Fairness) Testi")
    parser.add_argument("--rounds", type=int, default=20, help="Yarışılacak tur sayısı (varsayılan: 20)")
    parser.add_argument("--laggy-delay", type=float, default=150.0, help="Yüksek gecikmeli botun tek yön gecikmesi (ms)")
    parser.add_argument("--fast-delay", type=float, default=10.0, help="Düşük gecikmeli botun tek yön gecikmesi (ms)")
    parser.add_argument("--lead", type=float, default=50.0, help="Laggy botun kaç ms önce tıklayacağı (varsayılan: 50)")
    parser.add_argument("--loss", type=float, default=0.05, help="Laggy bot için paket kaybı olasılığı (varsayılan: 0.05)")
    parser.add_argument("--host", default="127.0.0.1", help="Sunucu IP adresi")
    parser.add_argument("--port", type=int, default=DEFAULT_TCP_PORT, help="Sunucu TCP portu")
    parser.add_argument("--no-tls", action="store_true", help="TLS'i kapat")
    parser.add_argument("--mode-label", default="fair", help="CSV etiketi (fair veya fcfs)")
    parser.add_argument("--csv", default="results/fairness_fair.csv", help="Çıktı CSV yolu")
    args = parser.parse_args()

    asyncio.run(
        run_fairness_test(
            rounds=args.rounds,
            laggy_delay_ms=args.laggy_delay,
            fast_delay_ms=args.fast_delay,
            lead_ms=args.lead,
            loss_prob=args.loss,
            host=args.host,
            port=args.port,
            use_tls=not args.no_tls,
            mode_label=args.mode_label,
            csv_path=args.csv,
        )
    )


if __name__ == "__main__":
    main()