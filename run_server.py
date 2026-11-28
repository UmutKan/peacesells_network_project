import argparse
import asyncio
from server.auction_engine import AuctionEngine
from server.tcp_server import AuctionTCPServer


async def main():
    parser = argparse.ArgumentParser(description="PeaceSells Auction Server")
    parser.add_argument("--host", default="0.0.0.0", help="Dinlenecek IP adresi")
    parser.add_argument("--port", type=int, default=49900, help="TCP port numarası")
    parser.add_argument("--no-tls", action="store_true", help="TLS şifrelemesini kapat (Plaintext testi)")
    parser.add_argument("--no-fair", action="store_true", help="Adil sıralamayı kapat (FCFS testi)")
    args = parser.parse_args()

    engine = AuctionEngine(fair_mode=not args.no_fair)
    tcp_server = AuctionTCPServer(
        engine=engine,
        host=args.host,
        port=args.port,
        use_tls=not args.no_tls,
    )

    # TCP sunucusu ile Adil Sıralama döngüsünü eşzamanlı başlat
    await asyncio.gather(
        tcp_server.start(),
        engine.run_fair_ordering_loop(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[SİSTEM] Sunucu kullanıcı tarafından kapatıldı.")