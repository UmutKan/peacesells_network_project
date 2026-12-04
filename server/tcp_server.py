import asyncio
import ssl
import time
from dataclasses import dataclass
from typing import Dict, Optional

from common.protocol import (
    DEFAULT_TCP_PORT,
    Flags,
    MsgType,
    Packet,
    ProtocolError,
    read_tcp_packet,
)
from server.auction_engine import AuctionEngine


@dataclass
class ClientSession:
    """Sunucuya bağlanan her kullanıcının durumunu tutan basit yapı."""
    session_id: int
    username: str
    writer: Optional[asyncio.StreamWriter] = None  # İstemciye veri yazacağımız boru (socket)
    is_online: bool = True
    is_auctioneer: bool = False
    last_seen: float = 0.0
    seq_num: int = 0  # Sunucunun bu istemciye gönderdiği paket sayacı


class AuctionTCPServer:
    def __init__(
        self,
        engine: AuctionEngine,
        host: str = "0.0.0.0",
        port: int = DEFAULT_TCP_PORT,
        use_tls: bool = True,
        cert_path: str = "certs/cert.pem",
        key_path: str = "certs/key.pem",
        auctioneer_user: str = "admin",
        auctioneer_pass: str = "peacesells",
    ):
        self.engine = engine
        self.host = host
        self.port = port
        self.use_tls = use_tls
        self.cert_path = cert_path
        self.key_path = key_path
        self.auctioneer_user = auctioneer_user
        self.auctioneer_pass = auctioneer_pass

        # Bağlı (veya geçici olarak kopmuş) tüm kullanıcı oturumlarını burada tutuyoruz
        self.sessions: Dict[int, ClientSession] = {}
        self._next_session_id = 1001  # İlk bağlanan kullanıcıya 1001 ID'si verilecek

    def _create_ssl_context(self) -> Optional[ssl.SSLContext]:
        """TLS açıksa sertifika dosyalarını yükler, kapalıysa None döner."""
        if not self.use_tls:
            return None
        # Sunucu tarafı için standart TLS ayarı oluşturuyoruz
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_ctx.load_cert_chain(certfile=self.cert_path, keyfile=self.key_path)
        return ssl_ctx

    async def start(self):
        """TCP sunucusunu başlatır ve gelen bağlantıları dinlemeye başlar."""
        ssl_ctx = self._create_ssl_context()

        # asyncio.start_server: Her yeni bağlantı geldiğinde self.handle_client fonksiyonunu
        # arka planda otomatik olarak (diğerlerini bloklamadan) çalıştırır.
        server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port,
            ssl=ssl_ctx,
        )

        mod = "TLS (Şifreli)" if self.use_tls else "PLAINTEXT (Şifresiz)"
        print(f"[TCP SERVER] {self.host}:{self.port} adresinde başlatıldı | Mod: {mod}")

        async with server:
            # Sunucuyu kapatana kadar sonsuz döngüde dinlemede tutar
            await server.serve_forever()

    async def send_packet(self, writer: asyncio.StreamWriter, packet: Packet):
        """Paketi binary formata çevirip ağ üzerinden istemciye gönderir."""
        writer.write(packet.encode())
        # drain(): Verinin gerçekten ağ kartına (tampona) yazıldığından emin olur
        await writer.drain()

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """
        Her bir istemci bağlantısı için ayrı çalışan görev (coroutine).
        reader: İstemciden gelen verileri okumak için.
        writer: İstemciye veri göndermek için.
        """
        peer_addr = writer.get_extra_info("peername")  # İstemcinin (IP, Port) bilgisi
        print(f"[BAĞLANTI] Yeni istemci bağlandı: {peer_addr}")

        current_session: Optional[ClientSession] = None

        try:
            while True:
                # İstemciden 16-byte başlıklı tam bir paket gelmesini bekle
                packet = await read_tcp_packet(reader)

                # None dönmesi istemcinin bağlantıyı normal şekilde kapattığı anlamına gelir
                if packet is None:
                    print(f"[BAĞLANTI] İstemci çıkış yaptı: {peer_addr}")
                    break

                # Gelen paketin türüne göre ilgili fonksiyona yönlendir
                if packet.msg_type == MsgType.HELLO:
                    current_session = await self._handle_hello(packet, writer)

                elif packet.msg_type == MsgType.HEARTBEAT:
                    # Bağlantının hala canlı olduğunu işaretle
                    if current_session:
                        current_session.last_seen = time.time()
                    await self.send_packet(
                        writer,
                        Packet(
                            msg_type=MsgType.HEARTBEAT,
                            session_id=packet.session_id,
                            seq_num=packet.seq_num,
                        ),
                    )

                elif packet.msg_type == MsgType.SYNC_REQ:
                    await self._handle_sync(packet, current_session, writer)

                elif packet.msg_type == MsgType.BID:
                    await self._handle_bid(packet, current_session, writer)

                elif packet.msg_type == MsgType.AUCTIONEER_AUTH:
                    await self._handle_auctioneer_auth(packet, current_session, writer)

                elif packet.msg_type == MsgType.CREATE_AUCTION:
                    await self._handle_create_auction(packet, current_session, writer)

                elif packet.msg_type == MsgType.END_AUCTION:
                    await self._handle_end_auction(packet, current_session, writer)

                elif packet.msg_type == MsgType.REMOVE_QUEUED_AUCTION:
                    await self._handle_remove_queued_auction(packet, current_session, writer)

                else:
                    print(f"[UYARI] Beklenmeyen mesaj tipi: {packet.msg_type}")

        except ProtocolError as err:
            print(f"[PROTOKOL HATASI] {peer_addr} -> {err}")
        except (ConnectionResetError, BrokenPipeError):
            print(f"[BAĞLANTI KOPTU] İstemci aniden düştü: {peer_addr}")
        finally:
            # Bağlantı kopsa bile oturumu silmiyoruz; sadece çevrimdışı işaretliyoruz.
            # Böylece istemci geri bağlandığında eski SessionID ile kaldığı yerden devam edebilir.
            if current_session:
                current_session.is_online = False
                current_session.writer = None
                print(f"[OTURUM] {current_session.username} (ID: {current_session.session_id}) çevrimdışı.")

            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_hello(self, packet: Packet, writer: asyncio.StreamWriter) -> ClientSession:
        """
        HELLO (0x10) paketini işler ve HELLO_ACK (0x11) döner.
        - İstemci session_id=0 gönderdiyse: Yeni kullanıcıdır, yeni ID atanır.
        - İstemci eski bir session_id gönderdiyse: Bağlantısı kopup geri gelmiştir, oturumu geri yüklenir.
        """
        username = packet.payload.get("username", "Misafir")
        requested_id = packet.session_id

        if requested_id != 0 and requested_id in self.sessions:
            # Yeniden bağlanma (Reconnection) durumu
            session = self.sessions[requested_id]
            session.writer = writer
            session.is_online = True
            session.last_seen = time.time()
            status = "RECONNECTED"
            print(f"[OTURUM] Yeniden bağlandı: {session.username} (ID: {session.session_id})")
        else:
            # İlk kez giriş (Yeni oturum)
            new_id = self._next_session_id
            self._next_session_id += 1
            session = ClientSession(
                session_id=new_id,
                username=username,
                writer=writer,
                is_online=True,
                last_seen=time.time(),
            )
            self.sessions[new_id] = session
            status = "NEW_SESSION"
            print(f"[OTURUM] Yeni giriş: {session.username} (ID: {session.session_id})")

        session.seq_num += 1
        # Giriş / yeniden bağlanma yanıtına güncel açık artırma durumunu da ekliyoruz
        ack_packet = Packet(
            msg_type=MsgType.HELLO_ACK,
            session_id=session.session_id,
            seq_num=session.seq_num,
            flags=Flags.NONE,
            payload={
                "status": status,
                "message": f"Hos geldin {session.username}",
                "auction_state": self.engine.get_state(),
            },
        )
        await self.send_packet(writer, ack_packet)
        return session

    async def _handle_sync(
        self, packet: Packet, session: Optional[ClientSession], writer: asyncio.StreamWriter
    ):
        """SYNC_REQ (0x20) paketini motora iletir ve SYNC_RESP (0x21) döner."""
        sid = session.session_id if session else packet.session_id
        resp_payload = self.engine.handle_sync_req(sid, packet.payload or {})

        seq = 0
        if session:
            session.seq_num += 1
            seq = session.seq_num

        resp_packet = Packet(
            msg_type=MsgType.SYNC_RESP,
            session_id=sid,
            seq_num=seq,
            payload=resp_payload,
        )
        await self.send_packet(writer, resp_packet)

    async def _handle_bid(
        self, packet: Packet, session: Optional[ClientSession], writer: asyncio.StreamWriter
    ):
        """BID (0x30) paketini adil teklif motoruna iletir ve BID_ACK (0x31) döner."""
        if not session:
            print("[UYARI] Giriş yapmadan (HELLO) teklif gönderildi, reddedildi.")
            return

        if session.is_auctioneer:
            session.seq_num += 1
            ack_packet = Packet(
                msg_type=MsgType.BID_ACK,
                session_id=session.session_id,
                seq_num=session.seq_num,
                payload={
                    "status": "Rejected",
                    "message": "Auctioneers cannot place bids.",
                    "current_price": self.engine.current_price,
                    "highest_bidder": self.engine.highest_bidder or "Yok",
                },
            )
            await self.send_packet(writer, ack_packet)
            return

        payload = packet.payload or {}
        result = await self.engine.submit_bid(
            session_id=session.session_id,
            username=session.username,
            item_id=int(payload.get("item_id", self.engine.item_id)),
            amount=float(payload.get("amount", 0.0)),
            tx_id=str(payload.get("tx_id", "")),
            client_ts=float(payload.get("client_ts", 0.0)),
        )

        session.seq_num += 1
        ack_packet = Packet(
            msg_type=MsgType.BID_ACK,
            session_id=session.session_id,
            seq_num=session.seq_num,
            payload=result,
        )
        await self.send_packet(writer, ack_packet)

    async def _handle_auctioneer_auth(
        self, packet: Packet, session: Optional[ClientSession], writer: asyncio.StreamWriter
    ):
        """AUCTIONEER_AUTH (0x60) paketini doğrular ve AUCTIONEER_AUTH_ACK (0x61) döner."""
        payload = packet.payload or {}
        user = str(payload.get("username", "")).strip()
        pwd = str(payload.get("password", "")).strip()

        ok = (user == self.auctioneer_user and pwd == self.auctioneer_pass)
        if ok and session:
            session.is_auctioneer = True
            session.username = f"{user} (Auctioneer)"
            print(f"[MÜZAYEDECİ] Yetkilendirildi: {session.username} (ID: {session.session_id})")
        else:
            print(f"[MÜZAYEDECİ] Başarısız giriş denemesi: '{user}'")

        resp_packet = Packet(
            msg_type=MsgType.AUCTIONEER_AUTH_ACK,
            session_id=session.session_id if session else packet.session_id,
            seq_num=packet.seq_num,
            payload={
                "ok": ok,
                "message": "Auctioneer authenticated." if ok else "Invalid auctioneer credentials.",
                "auction_state": self.engine.get_state(),
            },
        )
        await self.send_packet(writer, resp_packet)

    async def _handle_create_auction(
        self, packet: Packet, session: Optional[ClientSession], writer: asyncio.StreamWriter
    ):
        """CREATE_AUCTION (0x62) paketini kuyruğa ekler ve CREATE_AUCTION_ACK (0x63) döner."""
        sid = session.session_id if session else packet.session_id

        if not session or not session.is_auctioneer:
            resp_packet = Packet(
                msg_type=MsgType.CREATE_AUCTION_ACK,
                session_id=sid,
                seq_num=packet.seq_num,
                payload={
                    "ok": False,
                    "message": "Unauthorized: Auctioneer login required.",
                },
            )
            await self.send_packet(writer, resp_packet)
            return

        payload = packet.payload or {}
        try:
            raw_buyout = payload.get("buyout_bid")
            buyout_val = (
                float(raw_buyout)
                if raw_buyout not in (None, "", 0, "0")
                else None
            )
            lot = self.engine.enqueue_auction(
                item_name=str(payload.get("item_name", "")),
                starting_bid=float(payload.get("starting_bid", 0)),
                buyout_bid=buyout_val,
                duration_sec=int(payload.get("duration_sec", 60)),
                image_url=str(payload.get("image_url", "")).strip(),
            )
            resp_payload = {
                "ok": True,
                "message": f"Queued: {lot['item_name']}",
                "lot": lot,
                "auction_state": self.engine.get_state(),
            }
        except (ValueError, TypeError) as err:
            resp_payload = {
                "ok": False,
                "message": str(err),
            }

        resp_packet = Packet(
            msg_type=MsgType.CREATE_AUCTION_ACK,
            session_id=sid,
            seq_num=packet.seq_num,
            payload=resp_payload,
        )
        await self.send_packet(writer, resp_packet)

    async def _handle_end_auction(
        self, packet: Packet, session: Optional[ClientSession], writer: asyncio.StreamWriter
    ):
        """END_AUCTION (0x64) paketini işler ve END_AUCTION_ACK (0x65) döner."""
        sid = session.session_id if session else packet.session_id
        if not session or not session.is_auctioneer:
            resp_packet = Packet(
                msg_type=MsgType.END_AUCTION_ACK,
                session_id=sid,
                seq_num=packet.seq_num,
                payload={
                    "ok": False,
                    "message": "Unauthorized: Auctioneer login required.",
                },
            )
            await self.send_packet(writer, resp_packet)
            return

        try:
            finished = self.engine.end_active_auction_now()
            resp_payload = {
                "ok": True,
                "message": f"Ended: {finished['item_name']}",
                "auction_state": self.engine.get_state(),
            }
        except ValueError as err:
            resp_payload = {
                "ok": False,
                "message": str(err),
            }

        resp_packet = Packet(
            msg_type=MsgType.END_AUCTION_ACK,
            session_id=sid,
            seq_num=packet.seq_num,
            payload=resp_payload,
        )
        await self.send_packet(writer, resp_packet)

    async def _handle_remove_queued_auction(
        self, packet: Packet, session: Optional[ClientSession], writer: asyncio.StreamWriter
    ):
        """REMOVE_QUEUED_AUCTION (0x66) paketini işler ve REMOVE_QUEUED_AUCTION_ACK (0x67) döner."""
        sid = session.session_id if session else packet.session_id
        if not session or not session.is_auctioneer:
            resp_packet = Packet(
                msg_type=MsgType.REMOVE_QUEUED_AUCTION_ACK,
                session_id=sid,
                seq_num=packet.seq_num,
                payload={
                    "ok": False,
                    "message": "Unauthorized: Auctioneer login required.",
                },
            )
            await self.send_packet(writer, resp_packet)
            return

        payload = packet.payload or {}
        try:
            item_id = int(payload.get("item_id", 0))
            removed = self.engine.remove_queued_auction(item_id)
            resp_payload = {
                "ok": True,
                "message": f"Removed from queue: {removed['item_name']}",
                "auction_state": self.engine.get_state(),
            }
        except (ValueError, TypeError) as err:
            resp_payload = {
                "ok": False,
                "message": str(err),
            }

        resp_packet = Packet(
            msg_type=MsgType.REMOVE_QUEUED_AUCTION_ACK,
            session_id=sid,
            seq_num=packet.seq_num,
            payload=resp_payload,
        )
        await self.send_packet(writer, resp_packet)