import argparse
import asyncio
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, List, Optional

from client.client_app import AuctionClient
from common.protocol import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT


class WebAuctionClient(AuctionClient):
    """
    Mevcut AuctionClient sınıfını hiç bozmadan genişletiyoruz.
    Tek farkı: Ekrana basılan logları tarayıcıda da gösterebilmek için bir listede tutması.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.logs: List[str] = []

    def _log(self, msg: str):
        super()._log(msg)
        saat = time.strftime("%H:%M:%S")
        self.logs.append(f"[{saat}] {msg}")
        # Bellek şişmesin diye sadece son 50 logu tut
        if len(self.logs) > 50:
            self.logs = self.logs[-50:]


class ClientBridge:
    """
    Senkron çalışan HTTP sunucusu (tarayıcı) ile asenkron çalışan AuctionClient
    arasında köprü kuran sınıf.
    """

    def __init__(self, host: Optional[str], tcp_port: int, udp_port: int, use_tls: bool):
        self.default_host = host
        self.default_tcp_port = tcp_port
        self.default_udp_port = udp_port
        self.default_use_tls = use_tls

        self.client: Optional[WebAuctionClient] = None
        self.tasks: List[asyncio.Task] = []

        # AuctionClient'ın arka planda (tarayıcıyı dondurmadan) çalışacağı asyncio döngüsü
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run_event_loop, daemon=True)
        self.thread.start()

    def _run_event_loop(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def start_client(self, username: str, host: Optional[str] = None):
        """Tarayıcıdan 'Bağlan' dendiğinde AuctionClient'ı başlatır."""
        self.stop_client()

        target_host = host.strip() if host and host.strip() else self.default_host
        self.client = WebAuctionClient(
            username=username,
            host=target_host,
            tcp_port=self.default_tcp_port,
            udp_port=self.default_udp_port,
            use_tls=self.default_use_tls,
            verbose=True,
        )

        # Arka plan görevlerini (bağlantı, heartbeat, UDP fiyat dinleyici) asyncio döngüsüne ekle
        async def _launch():
            self.tasks = [
                asyncio.create_task(self.client.run_connection_manager()),
                asyncio.create_task(self.client.run_periodic_tasks()),
                asyncio.create_task(self.client.run_udp_listener()),
            ]

        asyncio.run_coroutine_threadsafe(_launch(), self.loop).result(timeout=2.0)

    def stop_client(self):
        """Mevcut istemci bağlantısını temiz şekilde kapatır."""
        if not self.client:
            return

        old_client = self.client
        old_tasks = list(self.tasks)
        self.client = None
        self.tasks = []

        async def _shutdown():
            # 1. Önce döngülere durma sinyali ver ve görevleri iptal et
            old_client._running = False
            for t in old_tasks:
                t.cancel()
            # 2. Görevlerin Windows soketlerini bırakmasını bekle (WinError 6'yı önler)
            await asyncio.gather(*old_tasks, return_exceptions=True)
            # 3. En son soketleri güvenle kapat
            old_client.stop()

        # Eski bağlantı tamamen kapanmadan yeni bağlantı başlamasın diye sonucu bekle
        future = asyncio.run_coroutine_threadsafe(_shutdown(), self.loop)
        try:
            future.result(timeout=3.0)
        except Exception:
            pass


    def place_bid(self, amount: float):
        """Tarayıcıdan gelen teklifi AuctionClient'a iletir."""
        if not self.client:
            raise RuntimeError("Önce sunucuya bağlanmalısınız.")

        asyncio.run_coroutine_threadsafe(
            self.client.place_bid(amount), self.loop
        )

    def get_snapshot(self) -> dict:
        """Tarayıcının ekranda göstereceği tüm güncel verileri sözlük olarak döner."""
        if not self.client:
            return {
                "started": False,
                "is_connected": False,
                "username": "",
                "session_id": 0,
                "rtt_ms": 0.0,
                "offset_ms": 0.0,
                "offline_queue_count": 0,
                "auction_state": {},
                "logs": [],
            }

        return {
            "started": True,
            "is_connected": self.client.is_connected,
            "username": self.client.username,
            "session_id": self.client.session_id,
            "rtt_ms": round(self.client.rtt * 1000, 1),
            "offset_ms": round(self.client.offset * 1000, 1),
            "offline_queue_count": len(self.client.offline_queue),
            "auction_state": self.client.auction_state,
            "logs": list(self.client.logs),
        }


def make_handler(bridge: ClientBridge, html_path: str) -> Any:
    """HTTP isteklerini (GET / ve /api/...) karşılayan sınıfı üretir."""

    class WebHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            # Tarayıcı her 500ms'de bir durum sorduğu için konsolu HTTP loglarıyla doldurma
            pass

        def _send_json(self, data: dict, status: int = 200):
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/" or self.path == "/index.html":
                with open(html_path, "rb") as f:
                    content = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            elif self.path == "/api/state":
                self._send_json(bridge.get_snapshot())

            else:
                self.send_error(404, "Sayfa bulunamadi")

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                data = json.loads(raw_body.decode("utf-8"))
            except json.JSONDecodeError:
                self._send_json({"error": "Geçersiz JSON"}, status=400)
                return

            if self.path == "/api/connect":
                username = str(data.get("username", "")).strip()
                host = data.get("host")
                if not username:
                    self._send_json({"error": "Kullanıcı adı boş olamaz"}, status=400)
                    return
                bridge.start_client(username=username, host=host)
                self._send_json({"ok": True})

            elif self.path == "/api/disconnect":
                bridge.stop_client()
                self._send_json({"ok": True})

            elif self.path == "/api/bid":
                try:
                    amount = float(data.get("amount", 0))
                    if amount <= 0:
                        raise ValueError()
                    bridge.place_bid(amount)
                    self._send_json({"ok": True})
                except Exception as err:
                    self._send_json({"error": f"Teklif hatası: {err}"}, status=400)

            else:
                self.send_error(404, "Bilinmeyen endpoint")

    return WebHandler


def main():
    parser = argparse.ArgumentParser(description="PeaceSells Web Arayüz Köprüsü")
    parser.add_argument("--web-port", type=int, default=8080, help="Tarayıcıdan açılacak yerel port")
    parser.add_argument("--host", default=None, help="Sunucu IP (boş bırakılırsa UDP ile otomatik bulunur)")
    parser.add_argument("--tcp-port", type=int, default=DEFAULT_TCP_PORT, help="Sunucu TCP portu")
    parser.add_argument("--udp-port", type=int, default=DEFAULT_UDP_PORT, help="Sunucu UDP portu")
    parser.add_argument("--no-tls", action="store_true", help="TLS'i kapat (manuel host verildiyse)")
    args = parser.parse_args()

    html_path = os.path.join(os.path.dirname(__file__), "index.html")
    bridge = ClientBridge(
        host=args.host,
        tcp_port=args.tcp_port,
        udp_port=args.udp_port,
        use_tls=not args.no_tls,
    )

    server = ThreadingHTTPServer(("127.0.0.1", args.web_port), make_handler(bridge, html_path))
    print(f"[WEB ARAYÜZ] Hazır! Tarayıcıda açın: http://127.0.0.1:{args.web_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[WEB ARAYÜZ] Kapatılıyor...")
        bridge.stop_client()
        server.server_close()


if __name__ == "__main__":
    main()