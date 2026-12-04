import argparse
import asyncio
import base64
from dataclasses import dataclass
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional

from client.client_app import AuctionClient
from common.protocol import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT


@dataclass
class WebSession:
    """Tek bir tarayıcı sekmesine ait izole istemci oturumu."""
    token: str
    client: AuctionClient
    tasks: List[asyncio.Task]
    last_active: float


class ClientBridge:
    """
    Çok kullanıcılı HTTP istekleri (tarayıcı sekmeleri) ile her kullanıcıya özel
    asenkron AuctionClient örnekleri arasında köprü kuran sınıf.
    """

    SESSION_TTL_SEC = 60.0  # Sekme kapatıldıktan sonra oturumun temizlenme süresi (sn)

    def __init__(self, host: Optional[str], tcp_port: int, udp_port: int, use_tls: bool):
        self.default_host = host
        self.default_tcp_port = tcp_port
        self.default_udp_port = udp_port
        self.default_use_tls = use_tls

        self.sessions: Dict[str, WebSession] = {}
        self._lock = threading.Lock()

        # Tüm AuctionClient görevlerinin çalışacağı ortak arka plan asyncio döngüsü
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run_event_loop, daemon=True)
        self.thread.start()

        # Terk edilen (kapatılan) tarayıcı sekmelerini temizleyen görev
        asyncio.run_coroutine_threadsafe(self._reap_stale_sessions(), self.loop)

    def _run_event_loop(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def _get_session(self, token: str) -> Optional[WebSession]:
        with self._lock:
            session = self.sessions.get(token)
            if session:
                session.last_active = time.time()
            return session

    async def _shutdown_session_async(self, session: WebSession):
        """Tek bir oturumun arka plan döngülerini ve soketlerini temiz kapatır."""
        session.client._running = False
        for task in session.tasks:
            task.cancel()
        await asyncio.gather(*session.tasks, return_exceptions=True)
        session.client.stop()

    async def _reap_stale_sessions(self):
        """60 saniyedir /api/state sormayan (kapatılmış) sekmelerin oturumlarını siler."""
        while True:
            await asyncio.sleep(15.0)
            now = time.time()
            stale: List[WebSession] = []
            with self._lock:
                expired_tokens = [
                    tok
                    for tok, sess in self.sessions.items()
                    if (now - sess.last_active) > self.SESSION_TTL_SEC
                ]
                for tok in expired_tokens:
                    stale.append(self.sessions.pop(tok))

            for sess in stale:
                await self._shutdown_session_async(sess)

    def start_client(self, token: str, username: str, host: Optional[str] = None):
        """Belirtilen tarayıcı sekmesi için yeni bir AuctionClient başlatır."""
        self.stop_client(token)

        target_host = host.strip() if host and host.strip() else self.default_host
        client = AuctionClient(
            username=username,
            host=target_host,
            tcp_port=self.default_tcp_port,
            udp_port=self.default_udp_port,
            use_tls=self.default_use_tls,
            verbose=True,
        )

        async def _launch() -> List[asyncio.Task]:
            return [
                asyncio.create_task(client.run_connection_manager()),
                asyncio.create_task(client.run_periodic_tasks()),
                asyncio.create_task(client.run_udp_listener()),
            ]

        tasks = asyncio.run_coroutine_threadsafe(_launch(), self.loop).result(timeout=2.0)
        session = WebSession(
            token=token,
            client=client,
            tasks=tasks,
            last_active=time.time(),
        )
        with self._lock:
            self.sessions[token] = session

    def stop_client(self, token: str):
        """Yalnızca ilgili tarayıcı sekmesinin istemci bağlantısını kapatır."""
        with self._lock:
            old_session = self.sessions.pop(token, None)

        if not old_session:
            return

        future = asyncio.run_coroutine_threadsafe(
            self._shutdown_session_async(old_session), self.loop
        )
        try:
            future.result(timeout=3.0)
        except Exception:
            pass

    def login_auctioneer(self, token: str, username: str, password: str) -> dict:
        """
        Gerekirse otomatik UDP keşfiyle bu sekme için sunucuya bağlanır,
        ardından müzayedeci kimlik bilgilerini doğrulatır.
        """
        created_new = False
        session = self._get_session(token)
        if not session:
            self.start_client(token=token, username=username)
            session = self._get_session(token)
            created_new = True

        if not session:
            raise ConnectionError("Could not initialize client session.")

        client = session.client

        async def _wait_and_auth() -> dict:
            deadline = time.time() + 5.0
            while not client.is_connected and time.time() < deadline:
                await asyncio.sleep(0.1)
            if not client.is_connected:
                raise ConnectionError("Server not found on local network.")
            return await client.authenticate_auctioneer(username, password)

        try:
            res = asyncio.run_coroutine_threadsafe(_wait_and_auth(), self.loop).result(timeout=7.0)
        except Exception:
            if created_new:
                self.stop_client(token)
            raise

        if not res.get("ok") and created_new:
            self.stop_client(token)

        return res

    def save_auction_image(self, token: str, data_url: str, uploads_dir: str) -> str:
        """Yetkili müzayedecinin yüklediği görseli diske kaydeder ve yerel URL döner."""
        session = self._get_session(token)
        if not session or not session.client.is_connected:
            raise RuntimeError("Not connected to server.")
        if not session.client.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        if not data_url.startswith("data:image/") or ";base64," not in data_url:
            raise ValueError("Invalid image format.")

        header, b64_data = data_url.split(";base64,", 1)
        mime_subtype = header.split("/", 1)[-1].lower().strip()
        ext_map = {
            "png": ".png",
            "jpeg": ".jpg",
            "jpg": ".jpg",
            "webp": ".webp",
            "gif": ".gif",
        }
        if mime_subtype not in ext_map:
            raise ValueError("Unsupported image type (use PNG, JPG, WEBP, or GIF).")

        try:
            raw_bytes = base64.b64decode(b64_data, validate=True)
        except Exception as err:
            raise ValueError("Corrupted base64 image data.") from err

        if not raw_bytes:
            raise ValueError("Empty image file.")
        if len(raw_bytes) > 5 * 1024 * 1024:
            raise ValueError("Image must be under 5 MB.")

        os.makedirs(uploads_dir, exist_ok=True)
        filename = f"{uuid.uuid4().hex}{ext_map[mime_subtype]}"
        with open(os.path.join(uploads_dir, filename), "wb") as f:
            f.write(raw_bytes)

        return f"/uploads/{filename}"

    def create_auction(
        self,
        token: str,
        item_name: str,
        starting_bid: float,
        buyout_bid: Optional[float],
        duration_sec: int,
        image_url: str = "",
    ) -> dict:
        """Yetkili müzayedeci oturumu üzerinden yeni açık artırmayı kuyruğa ekler."""
        session = self._get_session(token)
        if not session or not session.client.is_connected:
            raise RuntimeError("Not connected to server.")
        if not session.client.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        client = session.client
        return asyncio.run_coroutine_threadsafe(
            client.create_auction(
                item_name,
                starting_bid,
                buyout_bid,
                duration_sec,
                image_url=image_url,
            ),
            self.loop,
        ).result(timeout=6.0)

    def place_bid(self, token: str, amount: float):
        """İlgili sekmeden gelen teklifi o kullanıcının AuctionClient örneğine iletir."""
        session = self._get_session(token)
        if not session:
            raise RuntimeError("Connect to the server first.")
        if session.client.is_auctioneer:
            raise PermissionError("Auctioneers cannot place bids.")

        asyncio.run_coroutine_threadsafe(
            session.client.place_bid(amount), self.loop
        )

    def get_snapshot(self, token: str) -> dict:
        """İlgili tarayıcı sekmesine ait güncel durum sözlüğünü döner."""
        session = self._get_session(token)
        if not session:
            return {
                "started": False,
                "is_connected": False,
                "is_auctioneer": False,
                "username": "",
                "session_id": 0,
                "rtt_ms": 0.0,
                "offset_ms": 0.0,
                "offline_queue_count": 0,
                "auction_state": {},
            }

        client = session.client
        return {
            "started": True,
            "is_connected": client.is_connected,
            "is_auctioneer": client.is_auctioneer,
            "username": client.username,
            "session_id": client.session_id,
            "rtt_ms": round(client.rtt * 1000, 1),
            "offset_ms": round(client.offset * 1000, 1),
            "offline_queue_count": len(client.offline_queue),
            "auction_state": client.auction_state,
        }

    def end_auction(self, token: str) -> dict:
        session = self._get_session(token)
        if not session or not session.client.is_connected:
            raise RuntimeError("Not connected to server.")
        if not session.client.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        client = session.client
        return asyncio.run_coroutine_threadsafe(
            client.end_current_auction(),
            self.loop,
        ).result(timeout=6.0)

    def remove_queued_auction(self, token: str, item_id: int) -> dict:
        session = self._get_session(token)
        if not session or not session.client.is_connected:
            raise RuntimeError("Not connected to server.")
        if not session.client.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        client = session.client
        return asyncio.run_coroutine_threadsafe(
            client.remove_queued_auction(item_id),
            self.loop,
        ).result(timeout=6.0)


def make_handler(bridge: ClientBridge, html_path: str) -> Any:
    """HTTP isteklerini (GET / ve /api/...) karşılayan sınıfı üretir."""
    uploads_dir = os.path.join(os.path.dirname(html_path), "uploads")

    class WebHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def _get_token(self) -> str:
            token = self.headers.get("X-Session-Token", "").strip()
            return token if token else str(uuid.uuid4())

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
                token = self._get_token()
                self._send_json(bridge.get_snapshot(token))

            elif self.path.startswith("/uploads/"):
                clean_path = self.path.split("?", 1)[0]
                filename = os.path.basename(clean_path)
                if not filename:
                    self.send_error(404, "Image not found")
                    return
                file_path = os.path.join(uploads_dir, filename)
                if not os.path.isfile(file_path):
                    self.send_error(404, "Image not found")
                    return
                ext = os.path.splitext(filename)[1].lower()
                mime = {
                    ".png": "image/png",
                    ".jpg": "image/jpeg",
                    ".jpeg": "image/jpeg",
                    ".webp": "image/webp",
                    ".gif": "image/gif",
                }.get(ext, "application/octet-stream")
                with open(file_path, "rb") as f:
                    content = f.read()
                self.send_response(200)
                self.send_header("Content-Type", mime)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            else:
                self.send_error(404, "Page not found")

        def do_POST(self):
            token = self._get_token()
            length = int(self.headers.get("Content-Length", 0))
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                data = json.loads(raw_body.decode("utf-8"))
            except json.JSONDecodeError:
                self._send_json({"error": "Invalid JSON"}, status=400)
                return

            if self.path == "/api/connect":
                username = str(data.get("username", "")).strip()
                if not username:
                    self._send_json({"error": "Username cannot be empty."}, status=400)
                    return
                bridge.start_client(token=token, username=username)
                self._send_json({"ok": True})

            elif self.path == "/api/disconnect":
                bridge.stop_client(token=token)
                self._send_json({"ok": True})

            elif self.path == "/api/bid":
                try:
                    amount = float(data.get("amount", 0))
                    if amount <= 0:
                        raise ValueError("Bid must be greater than 0.")
                    bridge.place_bid(token=token, amount=amount)
                    self._send_json({"ok": True})
                except Exception as err:
                    self._send_json({"error": str(err)}, status=400)

            elif self.path == "/api/auctioneer/login":
                username = str(data.get("username", "")).strip()
                password = str(data.get("password", ""))
                if not username or not password:
                    self._send_json({"error": "Username and password required."}, status=400)
                    return
                try:
                    res = bridge.login_auctioneer(token=token, username=username, password=password)
                    self._send_json(res, status=200 if res.get("ok") else 401)
                except Exception as err:
                    self._send_json({"ok": False, "error": str(err)}, status=400)

            elif self.path == "/api/auctioneer/upload":
                try:
                    data_url = str(data.get("data_url", ""))
                    url = bridge.save_auction_image(
                        token=token,
                        data_url=data_url,
                        uploads_dir=uploads_dir,
                    )
                    self._send_json({"ok": True, "url": url})
                except Exception as err:
                    self._send_json({"ok": False, "error": str(err)}, status=400)

            elif self.path == "/api/auctioneer/create":
                try:
                    item_name = str(data.get("item_name", "")).strip()
                    starting_bid = float(data.get("starting_bid", 0))
                    raw_buyout = data.get("buyout_bid")
                    buyout_bid = (
                        float(raw_buyout)
                        if raw_buyout not in (None, "", 0, "0")
                        else None
                    )
                    duration_sec = int(data.get("duration_sec", 60))
                    image_url = str(data.get("image_url", "")).strip()

                    res = bridge.create_auction(
                        token=token,
                        item_name=item_name,
                        starting_bid=starting_bid,
                        buyout_bid=buyout_bid,
                        duration_sec=duration_sec,
                        image_url=image_url,
                    )
                    self._send_json(res, status=200 if res.get("ok") else 400)
                except Exception as err:
                    self._send_json({"ok": False, "error": str(err)}, status=400)

            elif self.path == "/api/auctioneer/end":
                try:
                    res = bridge.end_auction(token=token)
                    self._send_json(res, status=200 if res.get("ok") else 400)
                except Exception as err:
                    self._send_json({"ok": False, "error": str(err)}, status=400)

            elif self.path == "/api/auctioneer/remove":
                try:
                    item_id = int(data.get("item_id", 0))
                    res = bridge.remove_queued_auction(token=token, item_id=item_id)
                    self._send_json(res, status=200 if res.get("ok") else 400)
                except Exception as err:
                    self._send_json({"ok": False, "error": str(err)}, status=400)

            else:
                self.send_error(404, "Unknown endpoint")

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
        server.server_close()


if __name__ == "__main__":
    main()