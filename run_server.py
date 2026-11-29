import argparse
import asyncio
from server.auction_engine import AuctionEngine
from server.tcp_server import AuctionTCPServer
from server.udp_service import AuctionUDPService


async def main():
    parser = argparse.ArgumentParser(description="PeaceSells Auction Server")
    parser.add_argument("--host", default="0.0.0.0", help="Dinlenecek IP adresi")
    parser.add_argument("--port", type=int, default=49900, help="TCP port numarası")
    parser.add_argument("--udp-port", type=int, default=49901, help="UDP port numarası")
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
    udp_service = AuctionUDPService(
        engine=engine,
        tcp_server=tcp_server,
        host=args.host,
        udp_port=args.udp_port,
    )

    # Önce UDP soketini açalım ki ticker döngüsü başladığında soket hazır olsun
    await udp_service.start()

    # Tüm servisleri birbirini bloklamadan eşzamanlı çalıştır
    await asyncio.gather(
        tcp_server.start(),
        engine.run_fair_ordering_loop(),
        udp_service.run_price_ticker(),
        udp_service.run_heartbeat_monitor(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[SİSTEM] Sunucu kullanıcı tarafından kapatıldı.")