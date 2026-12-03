import argparse
import asyncio
import csv
import json
import os
import random
import statistics
import time
from typing import Dict, List, Optional

from client.client_app import AuctionClient
from common.protocol import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT, HEADER_SIZE, Packet


class LoadTestClient(AuctionClient):
    """
    Mevcut AuctionClient sınıfına giden/gelen bayt sayacı ekler.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.bytes_sent: int = 0
        self.bytes_received: int = 0

    async def _send_tcp(self, packet: Packet):
        raw = packet.encode()
        self.bytes_sent += len(raw)
        if not self.writer:
            raise ConnectionError("TCP bağlantısı yok.")
        self.writer.write(raw)
        await self.writer.drain()


async def run_bot_bids(
    bot: LoadTestClient,
    bids_per_bot: int,
    interval: float,
    price_counter: Dict[str, float],
    results: List[dict],
):
    """Tek bir botun belirlenen sayıda teklif gönderip BID_ACK süresini ölçmesini sağlar."""
    # Tüm botlar aynı milisaniyede değil, gerçekçi bir dağılımla başlasın
    await asyncio.sleep(random.uniform(0.0, interval))

    for i in range(bids_per_bot):
        # Artan teklif tutarı üret (bazıları Accepted, eşzamanlı çakışanlar Rejected olur)
        price_counter["amount"] += random.choice([5.0, 10.0, 15.0])
        bid_amount = price_counter["amount"]

        t_start = time.perf_counter()
        status = "Timeout"
        try:
            ack = await asyncio.wait_for(
                bot.place_bid(amount=bid_amount, wait_ack=True),
                timeout=10.0,
            )
            elapsed_ms = (time.perf_counter() - t_start) * 1000.0
            if ack:
                status = ack.get("status", "Unknown")
                # Gelen BID_ACK paketinin bayt boyutunu hesapla (16B başlık + JSON gövde)
                bot.bytes_received += HEADER_SIZE + len(json.dumps(ack).encode("utf-8"))
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t_start) * 1000.0
            status = "Timeout"
        except Exception as err:
            elapsed_ms = (time.perf_counter() - t_start) * 1000.0
            status = f"Error:{type(err).__name__}"

        results.append(
            {
                "bot": bot.username,
                "bid_index": i + 1,
                "amount": bid_amount,
                "status": status,
                "latency_ms": round(elapsed_ms, 2),
            }
        )

        if i < bids_per_bot - 1:
            await asyncio.sleep(random.uniform(interval * 0.5, interval * 1.5))


async def run_load_test(
    num_bots: int,
    bids_per_bot: int,
    host: str,
    port: int,
    use_tls: bool,
    interval: float,
    csv_path: Optional[str],
):
    print(f"=== YÜK TESTİ BAŞLIYOR ===")
    print(f"Hedef: {host}:{port} | TLS: {'AÇIK' if use_tls else 'KAPALI'}")
    print(f"Bot Sayısı: {num_bots} | Bot Başına Teklif: {bids_per_bot} (Toplam: {num_bots * bids_per_bot})\n")

    bots: List[LoadTestClient] = []
    manager_tasks: List[asyncio.Task] = []

    # 1. AŞAMA: TÜM BOTLARI BAĞLA
    connect_start = time.perf_counter()
    connect_sem = asyncio.Semaphore(20)  # Aynı anda en fazla 20 TLS el sıkışması (Windows soket limiti için)
    connect_latencies: List[float] = []
    failed_connects = 0

    async def connect_one(idx: int):
        nonlocal failed_connects
        bot = LoadTestClient(
            username=f"bot_{idx:03d}",
            host=host,
            tcp_port=port,
            udp_port=DEFAULT_UDP_PORT,
            use_tls=use_tls,
            verbose=False,
        )
        async with connect_sem:
            t0 = time.perf_counter()
            try:
                await asyncio.wait_for(bot.connect(), timeout=10.0)
                connect_latencies.append((time.perf_counter() - t0) * 1000.0)
                bots.append(bot)
                # Gelen BID_ACK paketlerini dinlemek için bağlantı yöneticisini başlat
                manager_tasks.append(asyncio.create_task(bot.run_connection_manager()))
            except Exception as err:
                failed_connects += 1
                print(f"[BAĞLANTI HATASI] bot_{idx:03d}: {err}")

    await asyncio.gather(*(connect_one(i) for i in range(1, num_bots + 1)))
    connect_total = time.perf_counter() - connect_start

    print(
        f"[1/2] Bağlantı Tamamlandı: {len(bots)}/{num_bots} bot bağlandı "
        f"({failed_connects} hata) | Süre: {connect_total:.2f}s"
    )
    if not bots:
        print("Hiçbir bot bağlanamadı. Sunucunun çalıştığından emin olun.")
        return

    # Sunucunun mevcut fiyatını ilk bottan al
    initial_price = float(bots[0].auction_state.get("current_price", 100.0))
    price_counter = {"amount": initial_price}
    results: List[dict] = []

    # 2. AŞAMA: EŞZAMANLI TEKLİF YAĞMURU
    print(f"[2/2] {len(bots)} bot eşzamanlı teklif göndermeye başlıyor...")
    bid_phase_start = time.perf_counter()

    await asyncio.gather(
        *(
            run_bot_bids(bot, bids_per_bot, interval, price_counter, results)
            for bot in bots
        )
    )

    bid_phase_duration = time.perf_counter() - bid_phase_start

    # 3. AŞAMA: TEMİZ KAPATMA (Windows WinError 6 önlemi)
    for bot in bots:
        bot._running = False
    for task in manager_tasks:
        task.cancel()
    await asyncio.gather(*manager_tasks, return_exceptions=True)
    for bot in bots:
        bot.stop()

    # 4. AŞAMA: METRİKLERİ HESAPLA VE RAPORLA
    valid_latencies = [
        r["latency_ms"] for r in results if r["status"] in ("Accepted", "Rejected", "Duplicate")
    ]
    accepted = sum(1 for r in results if r["status"] == "Accepted")
    rejected = sum(1 for r in results if r["status"] == "Rejected")
    timeouts = sum(1 for r in results if r["status"] == "Timeout")
    errors = len(results) - accepted - rejected - timeouts

    total_sent = sum(b.bytes_sent for b in bots)
    total_recv = sum(b.bytes_received for b in bots)
    total_bytes = total_sent + total_recv
    throughput = len(results) / max(bid_phase_duration, 0.001)
    total_bw_kbps = (total_bytes / 1024.0) / max(bid_phase_duration, 0.001)
    per_bot_bw_bps = (total_bytes / len(bots)) / max(bid_phase_duration, 0.001)

    p95 = (
        statistics.quantiles(valid_latencies, n=20)[-1]
        if len(valid_latencies) >= 2
        else (valid_latencies[0] if valid_latencies else 0.0)
    )

    print("\n================ YÜK TESTİ RAPORU ================")
    print(f"Bağlanan Botlar      : {len(bots)} / {num_bots}")
    print(f"Ort. Bağlantı Süresi : {statistics.mean(connect_latencies):.2f} ms")
    print(f"Teklif Fazı Süresi   : {bid_phase_duration:.2f} sn")
    print(f"Toplam Teklif        : {len(results)} (Accepted: {accepted}, Rejected: {rejected}, Timeout: {timeouts}, Hata: {errors})")
    print(f"İşlem Hacmi          : {throughput:.2f} teklif/sn")
    if valid_latencies:
        print(f"Yanıt Süresi (Min)   : {min(valid_latencies):.2f} ms")
        print(f"Yanıt Süresi (Ort)   : {statistics.mean(valid_latencies):.2f} ms")
        print(f"Yanıt Süresi (P95)   : {p95:.2f} ms")
        print(f"Yanıt Süresi (Max)   : {max(valid_latencies):.2f} ms")
    print(f"Toplam Veri Trafiği  : {total_bytes / 1024:.2f} KB (Gönderilen: {total_sent / 1024:.2f} KB, Alınan: {total_recv / 1024:.2f} KB)")
    print(f"Toplam Bant Genişliği: {total_bw_kbps:.2f} KB/sn")
    print(f"Bot Başına Trafik    : {per_bot_bw_bps:.1f} Byte/sn")
    print("==================================================")

    if csv_path:
        parent_dir = os.path.dirname(csv_path)
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["bot", "bid_index", "amount", "status", "latency_ms"])
            writer.writeheader()
            writer.writerows(results)
        print(f"[CSV] Detaylı sonuçlar kaydedildi: {csv_path}")


def main():
    parser = argparse.ArgumentParser(description="PeaceSells 50+ Bot Yük Testi")
    parser.add_argument("--bots", type=int, default=50, help="Eşzamanlı bot sayısı (varsayılan: 50)")
    parser.add_argument("--bids", type=int, default=5, help="Her botun atacağı teklif sayısı (varsayılan: 5)")
    parser.add_argument("--host", default="127.0.0.1", help="Sunucu IP adresi")
    parser.add_argument("--port", type=int, default=DEFAULT_TCP_PORT, help="Sunucu TCP portu")
    parser.add_argument("--no-tls", action="store_true", help="TLS'i kapat (sunucu --no-tls ise)")
    parser.add_argument("--interval", type=float, default=0.3, help="Teklifler arası ortalama bekleme (sn)")
    parser.add_argument("--csv", default="results/load_test.csv", help="Sonuçların kaydedileceği CSV dosyası")
    args = parser.parse_args()

    asyncio.run(
        run_load_test(
            num_bots=args.bots,
            bids_per_bot=args.bids,
            host=args.host,
            port=args.port,
            use_tls=not args.no_tls,
            interval=args.interval,
            csv_path=args.csv,
        )
    )


if __name__ == "__main__":
    main()