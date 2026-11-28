import argparse
import asyncio
from server.tcp_server import AuctionTCPServer


async def main():
    parser = argparse.ArgumentParser(description="PeaceSells Auction Server")
    parser.add_argument("--host", default="0.0.0.0", help="Dinlenecek IP adresi")
    parser.add_argument("--port", type=int, default=49900, help="TCP port numarası")
    parser.add_argument("--no-tls", action="store_true", help="TLS şifrelemesini kapat (Wireshark plaintext testi için)")
    args = parser.parse_args()

    tcp_server = AuctionTCPServer(
        host=args.host,
        port=args.port,
        use_tls=not args.no_tls,
    )
    await tcp_server.start()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[SİSTEM] Sunucu kullanıcı tarafından kapatıldı.")