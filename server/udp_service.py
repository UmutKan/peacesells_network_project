import asyncio
import ctypes
import socket
import sys
import time
from typing import Dict, Optional, Tuple

from common.protocol import (
    DEFAULT_UDP_PORT,
    MsgType,
    Packet,
    ProtocolError,
)
from server.auction_engine import AuctionEngine
from server.tcp_server import AuctionTCPServer


class AuctionUDPProtocol(asyncio.DatagramProtocol):
    """
    Python asyncio'nun ham UDP paketlerini dinlemek için kullandığı sınıf.
    Yeni bir UDP paketi geldiğinde datagram_received() otomatik olarak çağrılır.
    """

    def __init__(self, service: "AuctionUDPService"):
        self.service = service
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.DatagramTransport):
        """UDP soketi açıldığında bir kez çalışır ve gönderim aracını (transport) kaydeder."""
        self.transport = transport
        self.service.transport = transport

    def datagram_received(self, data: bytes, addr: Tuple[str, int]):
        """Ağdan her UDP paketi geldiğinde burası tetiklenir."""
        try:
            packet = Packet.decode(data)
        except ProtocolError as err:
            print(f"[UDP HATA] {addr} -> {err}")
            return

        # Sunucunun kendi yaptığı broadcast yayını kendine geri dönebilir; görmezden gel
        if packet.msg_type == MsgType.PRICE_TICK:
            return

        # İstemcinin adresini ve son görülme zamanını kaydet (canlı fiyat yayını için)
        self.service.known_clients[addr] = time.time()

        if packet.msg_type == MsgType.DISCOVER_REQ:
            self.service.handle_discover(packet, addr)

        elif packet.msg_type == MsgType.HEARTBEAT:
            self.service.handle_heartbeat(packet, addr)

    def error_received(self, exc: Exception):
        print(f"[UDP SOKET HATASI] {exc}")


class AuctionUDPService:
    def __init__(
        self,
        engine: AuctionEngine,
        tcp_server: AuctionTCPServer,
        host: str = "0.0.0.0",
        udp_port: int = DEFAULT_UDP_PORT,
        heartbeat_timeout: float = 10.0,
    ):
        self.engine = engine
        self.tcp_server = tcp_server
        self.host = host
        self.udp_port = udp_port
        self.heartbeat_timeout = heartbeat_timeout

        self.transport: Optional[asyncio.DatagramTransport] = None
        # Bize UDP üzerinden ulaşan istemciler: {(IP, Port): son_gorulme_zamani}
        self.known_clients: Dict[Tuple[str, int], float] = {}
        self._tick_seq = 0


    def _disable_windows_udp_connreset(self, sock: socket.socket):
        """
        Windows'ta kapalı bir istemci portuna UDP paketi gönderildiğinde oluşan
        WinError 10054 hatasını engeller (yoksa asyncio UDP dinleyicisi kilitlenir).
        """
        if sys.platform != "win32":
            return
        try:
            SIO_UDP_CONNRESET = 0x9800000C
            flag = ctypes.c_int(0)  # False: ICMP Port Unreachable hatalarını yoksay
            bytes_returned = ctypes.c_ulong(0)
            wsa_ioctl = getattr(ctypes.windll.ws2_32, "WSAIoctl")
            wsa_ioctl(
                ctypes.c_size_t(sock.fileno()),
                ctypes.c_ulong(SIO_UDP_CONNRESET),
                ctypes.byref(flag),
                ctypes.sizeof(flag),
                None,
                0,
                ctypes.byref(bytes_returned),
                None,
                None,
            )
        except Exception as err:
            print(f"[UDP UYARI] Windows CONNRESET ayarı uygulanamadı: {err}")

    async def start(self):
        """Ham UDP soketini Broadcast destekli olarak açar ve dinlemeye başlar."""
        loop = asyncio.get_running_loop()

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self._disable_windows_udp_connreset(sock)
        sock.bind((self.host, self.udp_port))

        await loop.create_datagram_endpoint(
            lambda: AuctionUDPProtocol(self),
            sock=sock,
        )
        print(f"[UDP SERVICE] {self.host}:{self.udp_port} adresinde başlatıldı (Broadcast + Ticker)")

    def handle_discover(self, packet: Packet, addr: Tuple[str, int]):
        """DISCOVER_REQ (0x01) paketine DISCOVER_RESP (0x02) ile yanıt verir."""
        if not self.transport:
            return

        resp = Packet(
            msg_type=MsgType.DISCOVER_RESP,
            session_id=packet.session_id,
            seq_num=packet.seq_num,
            payload={
                "tcp_port": self.tcp_server.port,
                "udp_port": self.udp_port,
                "use_tls": self.tcp_server.use_tls,
                "item_name": self.engine.item_name,
            },
        )
        self.transport.sendto(resp.encode(), addr)
        print(f"[UDP KEŞİF] {addr} adresine sunucu bilgisi gönderildi.")

    def handle_heartbeat(self, packet: Packet, addr: Tuple[str, int]):
        """UDP üzerinden gelen HEARTBEAT (0x50) paketini işler ve oturumun süresini yeniler."""
        if not self.transport:
            return

        session = self.tcp_server.sessions.get(packet.session_id)
        if session:
            session.last_seen = time.time()

        ack = Packet(
            msg_type=MsgType.HEARTBEAT,
            session_id=packet.session_id,
            seq_num=packet.seq_num,
        )
        self.transport.sendto(ack.encode(), addr)

    async def run_price_ticker(self):
        """
        Her 1 saniyede bir güncel fiyatı ve kalan süreyi PRICE_TICK (0x40) olarak yayınlar.
        """
        while True:
            if self.transport:
                self._tick_seq += 1
                tick_packet = Packet(
                    msg_type=MsgType.PRICE_TICK,
                    session_id=0,
                    seq_num=self._tick_seq,
                    payload=self.engine.get_state(),
                )
                raw = tick_packet.encode()

                # 1. Yerel ağa (LAN) UDP Broadcast yap
                try:
                    self.transport.sendto(raw, ("255.255.255.255", self.udp_port))
                except OSError:
                    pass

                # 2. Aktif istemcilere doğrudan gönder; 15s'dir ses vermeyenleri listeden sil
                now = time.time()
                stale_clients = [
                    addr for addr, last_seen in self.known_clients.items()
                    if now - last_seen > 15.0
                ]
                for addr in stale_clients:
                    self.known_clients.pop(addr, None)

                for client_addr in list(self.known_clients.keys()):
                    try:
                        self.transport.sendto(raw, client_addr)
                    except OSError:
                        pass

            await asyncio.sleep(1.0)

    async def run_heartbeat_monitor(self):
        """
        Her 3 saniyede bir bağlı kullanıcıları kontrol eder.
        Uzun süre (varsayılan 10 sn) heartbeat göndermeyen kullanıcıları çevrimdışı işaretler.
        """
        while True:
            now = time.time()
            for session in list(self.tcp_server.sessions.values()):
                if session.is_online and (now - session.last_seen > self.heartbeat_timeout):
                    print(
                        f"[HEARTBEAT TIMEOUT] {session.username} (ID: {session.session_id}) "
                        f"{self.heartbeat_timeout}s boyunca yanıt vermedi -> Çevrimdışı."
                    )
                    session.is_online = False
                    if session.writer:
                        session.writer.close()
                        session.writer = None

            await asyncio.sleep(3.0)