import argparse
import asyncio
import socket
import ssl
import time
import uuid
from typing import Dict, List, Optional, Tuple

from common.protocol import (
    DEFAULT_TCP_PORT,
    DEFAULT_UDP_PORT,
    Flags,
    MsgType,
    Packet,
    ProtocolError,
    read_tcp_packet,
)


class AuctionClient:
    def __init__(
        self,
        username: str,
        host: Optional[str] = None,
        tcp_port: int = DEFAULT_TCP_PORT,
        udp_port: int = DEFAULT_UDP_PORT,
        use_tls: bool = True,
        verbose: bool = True,
    ):
        self.username = username
        self.host = host            # None verilirse UDP Broadcast ile otomatik bulur
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.use_tls = use_tls
        self.verbose = verbose      # Bot testlerinde ekranı doldurmamak için kapatılabilir

        # Oturum ve bağlantı bilgileri
        self.session_id: int = 0
        self.seq_num: int = 0
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.is_connected: bool = False
        self.is_auctioneer: bool = False
        self._running: bool = True

        # Saat senkronizasyonu (Clock Sync) ölçümleri
        self.rtt: float = 0.0       # Gidiş-dönüş ping süresi (saniye)
        self.offset: float = 0.0    # İstemci-sunucu saat farkı (saniye)
        self._synced: bool = False

        # Canlı açık artırma durumu (PRICE_TICK ve HELLO_ACK ile güncellenir)
        self.auction_state: dict = {}

        # Bağlantı kopukken verilen tekliflerin beklediği çevrimdışı kuyruk
        self.offline_queue: List[dict] = []

        # Sunucudan yanıt bekleyen asenkron görevler
        self.pending_acks: Dict[str, asyncio.Future] = {}       # tx_id -> Future (BID_ACK)
        self._auth_futures: Dict[int, asyncio.Future] = {}      # seq_num -> Future (AUCTIONEER_AUTH_ACK)
        self._create_futures: Dict[int, asyncio.Future] = {}    # seq_num -> Future (CREATE_AUCTION_ACK)
        self._end_futures: Dict[int, asyncio.Future] = {}       # seq_num -> Future (END_AUCTION_ACK)
        self._remove_futures: Dict[int, asyncio.Future] = {}    # seq_num -> Future (REMOVE_QUEUED_AUCTION_ACK)

        # UDP soketi (keşif ve canlı fiyat yayını dinlemek için)
        self.udp_sock: Optional[socket.socket] = None

    def _log(self, msg: str):
        if self.verbose:
            print(msg)

    # ------------------------------------------------------------------
    # 1. ADIM: UDP OTOMATİK KEŞİF (DISCOVER_REQ -> DISCOVER_RESP)
    # ------------------------------------------------------------------
    def _init_udp_socket(self):
        """Broadcast gönderip PRICE_TICK dinleyebilecek ham UDP soketini açar."""
        if self.udp_sock is None:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            sock.setblocking(False)  # asyncio ile donmadan çalışması için non-blocking
            sock.bind(("0.0.0.0", 0))  # İşletim sistemi boş bir yerel port atasın
            self.udp_sock = sock

    async def discover_server(self, timeout: float = 3.0) -> Tuple[str, int, bool]:
        """Yerel ağa UDP Broadcast atarak sunucunun IP ve portunu otomatik bulur."""
        self._init_udp_socket()
        loop = asyncio.get_running_loop()

        self.seq_num += 1
        req = Packet(msg_type=MsgType.DISCOVER_REQ, seq_num=self.seq_num).encode()

        self._log(f"[KEŞİF] Yerel ağda sunucu aranıyor (UDP Port {self.udp_port})...")

        # Hem genel ağa (LAN) hem de aynı bilgisayardaki testler için localhost'a gönder
        for target in ("255.255.255.255", "127.0.0.1"):
            try:
                self.udp_sock.sendto(req, (target, self.udp_port))
            except OSError:
                pass

        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                remaining = max(0.1, deadline - time.time())
                data, addr = await asyncio.wait_for(
                    loop.sock_recvfrom(self.udp_sock, 4096), timeout=remaining
                )
                pkt = Packet.decode(data)
                if pkt.msg_type == MsgType.DISCOVER_RESP:
                    server_ip = addr[0]
                    tcp_port = int(pkt.payload.get("tcp_port", DEFAULT_TCP_PORT))
                    use_tls = bool(pkt.payload.get("use_tls", True))
                    self.host = server_ip
                    self.tcp_port = tcp_port
                    self.use_tls = use_tls
                    self._log(
                        f"[KEŞİF] Sunucu bulundu! IP: {server_ip}, TCP Port: {tcp_port}, "
                        f"TLS: {'AÇIK' if use_tls else 'KAPALI'}"
                    )
                    return server_ip, tcp_port, use_tls
            except asyncio.TimeoutError:
                break
            except ProtocolError:
                continue

        raise ConnectionError("UDP keşfi zaman aşımına uğradı; ağda çalışan sunucu bulunamadı.")

    # ------------------------------------------------------------------
    # 2. ADIM: TCP / TLS BAĞLANTISI VE GİRİŞ (HELLO -> HELLO_ACK)
    # ------------------------------------------------------------------
    def _create_ssl_context(self) -> Optional[ssl.SSLContext]:
        if not self.use_tls:
            return None
        # Kendi imzaladığımız (self-signed) sertifikayı kullandığımız için
        # istemci tarafında sertifika doğrulamasını test ortamı için kapatıyoruz
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx

    async def connect(self):
        """Sunucuya TCP (+TLS) ile bağlanır ve HELLO paketiyle oturum açar/yeniler."""
        if not self.host:
            await self.discover_server()
        else:
            self._init_udp_socket()
            # Manuel IP verildiyse sunucunun UDP listesine girmek için bir heartbeat at
            hb = Packet(msg_type=MsgType.HEARTBEAT, session_id=self.session_id).encode()
            try:
                self.udp_sock.sendto(hb, (self.host, self.udp_port))
            except OSError:
                pass

        ssl_ctx = self._create_ssl_context()
        self.reader, self.writer = await asyncio.open_connection(
            self.host, self.tcp_port, ssl=ssl_ctx
        )

        # İlk girişte session_id=0, yeniden bağlanmada eski session_id gönderilir
        self.seq_num += 1
        hello_pkt = Packet(
            msg_type=MsgType.HELLO,
            session_id=self.session_id,
            seq_num=self.seq_num,
            payload={"username": self.username},
        )
        await self._send_tcp(hello_pkt)

        # Sunucudan HELLO_ACK yanıtını bekle
        ack = await read_tcp_packet(self.reader)
        if not ack or ack.msg_type != MsgType.HELLO_ACK:
            raise ConnectionError("Sunucudan geçerli bir HELLO_ACK alınamadı.")

        self.session_id = ack.session_id
        self.is_connected = True
        self.auction_state = ack.payload.get("auction_state", {})
        status = ack.payload.get("status", "OK")

        # Sunucu yeniden başlatıldıysa (NEW_SESSION) eski müzayedeci yetkisini sıfırla
        if status == "NEW_SESSION":
            self.is_auctioneer = False

        self._log(
            f"[BAĞLANDI] {ack.payload.get('message')} | SessionID: {self.session_id} | Durum: {status}"
        )
        if self.auction_state:
            self._log(
                f"[DURUM] Ürün: {self.auction_state.get('item_name')} | "
                f"Fiyat: {self.auction_state.get('current_price')} TL | "
                f"Kalan: {self.auction_state.get('remaining_sec')}s"
            )

        # Bağlantı kurulur kurulmaz ilk saat senkronizasyonunu başlat
        await self.send_sync_req()

        # Bağlantı kopukken biriken çevrimdışı teklifler varsa hemen gönder
        await self._flush_offline_queue()

    async def _send_tcp(self, packet: Packet):
        """TCP soketi üzerinden paket gönderir."""
        if not self.writer:
            raise ConnectionError("TCP bağlantısı yok.")
        self.writer.write(packet.encode())
        await self.writer.drain()

    # ------------------------------------------------------------------
    # 3. ADIM: SAAT SENKRONİZASYONU (SYNC_REQ -> SYNC_RESP)
    # ------------------------------------------------------------------
    async def send_sync_req(self):
        """Sunucuya t1 zaman damgasıyla SYNC_REQ gönderir."""
        if not self.is_connected:
            return
        self.seq_num += 1
        payload = {"t1": time.time()}
        # Daha önce ölçtüğümüz RTT/offset varsa sunucuya bildir (dinamik pencere için)
        if self._synced:
            payload["rtt"] = self.rtt
            payload["offset"] = self.offset

        pkt = Packet(
            msg_type=MsgType.SYNC_REQ,
            session_id=self.session_id,
            seq_num=self.seq_num,
            payload=payload,
        )
        await self._send_tcp(pkt)

    def _handle_sync_resp(self, packet: Packet):
        """SYNC_RESP geldiğinde NTP formülüyle RTT (ping) ve saat farkını hesaplar."""
        t4 = time.time()
        t1 = float(packet.payload.get("t1", t4))
        t2 = float(packet.payload.get("t2", t4))
        t3 = float(packet.payload.get("t3", t4))

        self.rtt = max(0.0, (t4 - t1) - (t3 - t2))
        self.offset = ((t2 - t1) + (t3 - t4)) / 2.0
        self._synced = True
        self._log(
            f"[CLOCK SYNC] Ping (RTT): {self.rtt * 1000:.1f} ms | "
            f"Saat Farkı (Offset): {self.offset * 1000:+.1f} ms"
        )

    # ------------------------------------------------------------------
    # 4. ADIM: TEKLİF VERME VE ÇEVRİMDIŞI KUYRUK (BID / OFFLINE QUEUE)
    # ------------------------------------------------------------------
    async def place_bid(
        self,
        amount: float,
        item_id: Optional[int] = None,
        wait_ack: bool = False,
    ) -> Optional[dict]:
        """
        Teklif gönderir. Bağlantı kopuksa teklifi yerel kuyruğa alır.
        Her teklife benzersiz tx_id atanır (tekrar gönderimde duplicate engellemesi için).
        """
        if self.is_auctioneer:
            raise PermissionError("Auctioneers cannot place bids.")

        resolved_item_id = (
            int(item_id)
            if item_id is not None
            else int(self.auction_state.get("item_id", 1))
        )

        tx_id = str(uuid.uuid4())[:8]  # Kısa ve benzersiz işlem kimliği
        bid_data = {
            "item_id": resolved_item_id,
            "amount": float(amount),
            "tx_id": tx_id,
            "client_ts": time.time(),  # Kullanıcının fiilen tıkladığı an
        }

        loop = asyncio.get_running_loop()
        ack_future: Optional[asyncio.Future] = None
        if wait_ack:
            ack_future = loop.create_future()
            self.pending_acks[tx_id] = ack_future

        if not self.is_connected:
            self.offline_queue.append(bid_data)
            self._log(
                f"[ÇEVRİMDIŞI KUYRUK] Bağlantı yok! Teklif kuyruğa alındı: "
                f"{amount} TL (tx: {tx_id}). Bağlanınca otomatik gönderilecek."
            )
            return await ack_future if ack_future else None

        try:
            self.seq_num += 1
            pkt = Packet(
                msg_type=MsgType.BID,
                session_id=self.session_id,
                seq_num=self.seq_num,
                flags=Flags.ACK_REQUIRED,
                payload=bid_data,
            )
            await self._send_tcp(pkt)
            self._log(f"[TEKLİF GÖNDERİLDİ] {amount} TL (tx: {tx_id}) -> Onay bekleniyor...")
        except Exception:
            # Gönderim anında bağlantı koparsa teklifi kaybetme, kuyruğa al
            self.is_connected = False
            self.offline_queue.append(bid_data)
            self._log(f"[ÇEVRİMDIŞI KUYRUK] Gönderim başarısız, kuyruğa alındı: {amount} TL (tx: {tx_id})")

        return await ack_future if ack_future else None

    async def _flush_offline_queue(self):
        """Yeniden bağlanınca çevrimdışı biriken teklifleri RETRY bayrağıyla gönderir."""
        if not self.offline_queue:
            return

        self._log(f"[KUYRUK] Çevrimdışı bekleyen {len(self.offline_queue)} teklif gönderiliyor...")
        while self.offline_queue and self.is_connected:
            bid_data = self.offline_queue.pop(0)
            self.seq_num += 1
            pkt = Packet(
                msg_type=MsgType.BID,
                session_id=self.session_id,
                seq_num=self.seq_num,
                flags=Flags.ACK_REQUIRED | Flags.RETRY,  # Tekrar deneme işareti
                payload=bid_data,
            )
            try:
                await self._send_tcp(pkt)
                self._log(f"[KUYRUK GÖNDERİLDİ] {bid_data['amount']} TL (tx: {bid_data['tx_id']})")
            except Exception:
                # Tekrar koparsa başa geri koy ve dur
                self.offline_queue.insert(0, bid_data)
                self.is_connected = False
                break

    # ------------------------------------------------------------------
    # 4B. MÜZAYEDECİ İŞLEMLERİ (AUTH / CREATE / END / REMOVE)
    # ------------------------------------------------------------------
    async def authenticate_auctioneer(self, username: str, password: str) -> dict:
        """Müzayedeci kimlik bilgileriyle sunucudan yetki ister."""
        if not self.is_connected:
            raise ConnectionError("Sunucuya bağlı değilsiniz.")

        self.seq_num += 1
        seq = self.seq_num
        fut = asyncio.get_running_loop().create_future()
        self._auth_futures[seq] = fut

        pkt = Packet(
            msg_type=MsgType.AUCTIONEER_AUTH,
            session_id=self.session_id,
            seq_num=seq,
            payload={"username": username, "password": password},
        )
        try:
            await self._send_tcp(pkt)
            res = await asyncio.wait_for(fut, timeout=5.0)
            if res.get("ok"):
                self.is_auctioneer = True
                self.username = f"{username} (Auctioneer)"
                if "auction_state" in res:
                    self.auction_state = res["auction_state"]
            return res
        finally:
            _ = self._auth_futures.pop(seq, None)

    async def create_auction(
        self,
        item_name: str,
        starting_bid: float,
        buyout_bid: Optional[float],
        duration_sec: int,
        image_url: str = "",
    ) -> dict:
        """Müzayedeci yetkisiyle yeni açık artırmayı sunucu kuyruğuna ekler."""
        if not self.is_connected:
            raise ConnectionError("Sunucuya bağlı değilsiniz.")
        if not self.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        self.seq_num += 1
        seq = self.seq_num
        fut = asyncio.get_running_loop().create_future()
        self._create_futures[seq] = fut

        pkt = Packet(
            msg_type=MsgType.CREATE_AUCTION,
            session_id=self.session_id,
            seq_num=seq,
            payload={
                "item_name": item_name,
                "starting_bid": starting_bid,
                "buyout_bid": buyout_bid,
                "duration_sec": duration_sec,
                "image_url": str(image_url or "").strip(),
            },
        )
        try:
            await self._send_tcp(pkt)
            res = await asyncio.wait_for(fut, timeout=5.0)
            if res.get("ok") and "auction_state" in res:
                self.auction_state = res["auction_state"]
            return res
        finally:
            _ = self._create_futures.pop(seq, None)

    async def end_current_auction(self) -> dict:
        """Müzayedeci yetkisiyle aktif açık artırmayı süresi dolmadan sonlandırır."""
        if not self.is_connected:
            raise ConnectionError("Sunucuya bağlı değilsiniz.")
        if not self.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        self.seq_num += 1
        seq = self.seq_num
        fut = asyncio.get_running_loop().create_future()
        self._end_futures[seq] = fut

        pkt = Packet(
            msg_type=MsgType.END_AUCTION,
            session_id=self.session_id,
            seq_num=seq,
            payload={},
        )
        try:
            await self._send_tcp(pkt)
            res = await asyncio.wait_for(fut, timeout=5.0)
            if res.get("ok") and "auction_state" in res:
                self.auction_state = res["auction_state"]
            return res
        finally:
            _ = self._end_futures.pop(seq, None)

    async def remove_queued_auction(self, item_id: int) -> dict:
        """Müzayedeci yetkisiyle kuyruktaki bir açık artırmayı siler."""
        if not self.is_connected:
            raise ConnectionError("Sunucuya bağlı değilsiniz.")
        if not self.is_auctioneer:
            raise PermissionError("Auctioneer login required.")

        self.seq_num += 1
        seq = self.seq_num
        fut = asyncio.get_running_loop().create_future()
        self._remove_futures[seq] = fut

        pkt = Packet(
            msg_type=MsgType.REMOVE_QUEUED_AUCTION,
            session_id=self.session_id,
            seq_num=seq,
            payload={"item_id": int(item_id)},
        )
        try:
            await self._send_tcp(pkt)
            res = await asyncio.wait_for(fut, timeout=5.0)
            if res.get("ok") and "auction_state" in res:
                self.auction_state = res["auction_state"]
            return res
        finally:
            _ = self._remove_futures.pop(seq, None)

    # ------------------------------------------------------------------
    # 5. ADIM: ARKA PLAN DÖNGÜLERİ (DİNLEME, RECONNECT, HEARTBEAT, UDP)
    # ------------------------------------------------------------------
    async def run_connection_manager(self):
        """
        TCP bağlantısını canlı tutan ana döngü.
        Bağlantı koptuğunda her 2 saniyede bir otomatik olarak yeniden bağlanmayı dener.
        """
        while self._running:
            if not self.is_connected:
                try:
                    await self.connect()
                except Exception as err:
                    self._log(f"[YENİDEN BAĞLANMA] Sunucuya ulaşılamadı ({err}). 2s sonra tekrar denenecek...")
                    await asyncio.sleep(2.0)
                    continue

            try:
                # Sunucudan gelen TCP paketlerini sürekli dinle
                packet = await read_tcp_packet(self.reader)
                if packet is None:
                    raise ConnectionResetError("Sunucu bağlantıyı kapattı.")

                if packet.msg_type == MsgType.SYNC_RESP:
                    self._handle_sync_resp(packet)

                elif packet.msg_type == MsgType.BID_ACK:
                    res = packet.payload or {}
                    tx_id = res.get("tx_id", "")
                    self._log(
                        f"[TEKLİF SONUCU] Durum: {res.get('status')} | "
                        f"Güncel Fiyat: {res.get('current_price')} TL | "
                        f"Lider: {res.get('highest_bidder')} (tx: {tx_id})"
                    )
                    fut = self.pending_acks.pop(tx_id, None)
                    if fut and not fut.done():
                        fut.set_result(res)

                elif packet.msg_type == MsgType.AUCTIONEER_AUTH_ACK:
                    fut = self._auth_futures.pop(packet.seq_num, None)
                    if fut and not fut.done():
                        fut.set_result(packet.payload or {})

                elif packet.msg_type == MsgType.CREATE_AUCTION_ACK:
                    fut = self._create_futures.pop(packet.seq_num, None)
                    if fut and not fut.done():
                        fut.set_result(packet.payload or {})

                elif packet.msg_type == MsgType.END_AUCTION_ACK:
                    fut = self._end_futures.pop(packet.seq_num, None)
                    if fut and not fut.done():
                        fut.set_result(packet.payload or {})

                elif packet.msg_type == MsgType.REMOVE_QUEUED_AUCTION_ACK:
                    fut = self._remove_futures.pop(packet.seq_num, None)
                    if fut and not fut.done():
                        fut.set_result(packet.payload or {})

                elif packet.msg_type == MsgType.HEARTBEAT:
                    pass  # Sunucudan nabız onayı geldi

            except (ConnectionResetError, BrokenPipeError, ProtocolError, OSError) as err:
                self._log(f"[BAĞLANTI KOPTU] {err} -> Otomatik yeniden bağlanma devrede.")
                self.is_connected = False
                for pending_map in (
                    self._auth_futures,
                    self._create_futures,
                    self._end_futures,
                    self._remove_futures,
                ):
                    for fut in list(pending_map.values()):
                        if not fut.done():
                            fut.set_exception(ConnectionError("Bağlantı koptu."))
                    pending_map.clear()
                if self.writer:
                    self.writer.close()
                    self.writer = None
                await asyncio.sleep(2.0)

    async def run_periodic_tasks(self):
        """Her 3 saniyede bir HEARTBEAT, her 6 saniyede bir CLOCK SYNC gönderir."""
        tick = 0
        while self._running:
            await asyncio.sleep(3.0)
            tick += 1
            if self.is_connected:
                try:
                    # 1. TCP + UDP Heartbeat gönder
                    self.seq_num += 1
                    hb = Packet(
                        msg_type=MsgType.HEARTBEAT,
                        session_id=self.session_id,
                        seq_num=self.seq_num,
                    )
                    await self._send_tcp(hb)

                    if self.udp_sock and self.host:
                        self.udp_sock.sendto(hb.encode(), (self.host, self.udp_port))

                    # 2. Her 2 turda bir (6 saniyede bir) saat senkronizasyonunu tazele
                    if tick % 2 == 0:
                        await self.send_sync_req()
                except Exception:
                    self.is_connected = False

    async def run_udp_listener(self):
        """Sunucunun her 1 saniyede bir yayınladığı PRICE_TICK paketlerini dinler."""
        loop = asyncio.get_running_loop()
        while self._running:
            if not self.udp_sock or not self.is_connected:
                await asyncio.sleep(0.5)
                continue
            try:
                data, _ = await asyncio.wait_for(
                    loop.sock_recvfrom(self.udp_sock, 4096), timeout=1.0
                )
                pkt = Packet.decode(data)
                if pkt.msg_type == MsgType.PRICE_TICK:
                    old_price = self.auction_state.get("current_price")
                    old_item = self.auction_state.get("item_name")
                    self.auction_state = pkt.payload or {}
                    new_price = self.auction_state.get("current_price")
                    new_item = self.auction_state.get("item_name")
                    # Ekranı saniyede bir boğmamak için sadece ürün veya fiyat değiştiğinde yazdır
                    if (old_item is not None and new_item != old_item) or (
                        old_price is not None and new_price != old_price
                    ):
                        self._log(
                            f"[CANLI DURUM] {new_item} | Fiyat: {new_price} TL | "
                            f"Lider: {self.auction_state.get('highest_bidder')} | "
                            f"Kalan: {self.auction_state.get('remaining_sec')}s"
                        )
            except asyncio.TimeoutError:
                continue
            except Exception:
                await asyncio.sleep(0.5)

    def stop(self):
        """Tüm döngüleri ve soketleri temiz şekilde kapatır."""
        self._running = False
        self.is_connected = False
        if self.writer:
            self.writer.close()
        if self.udp_sock:
            self.udp_sock.close()


# ------------------------------------------------------------------
# ETKİLEŞİMLİ TERMİNAL ARAYÜZÜ (CLI)
# ------------------------------------------------------------------
async def interactive_cli(client: AuctionClient):
    """Kullanıcının terminalden teklif yazabilmesi için basit komut arayüzü."""
    loop = asyncio.get_running_loop()
    print("\nKomutlar: 'bid <miktar>' (ör. bid 150) | 'status' | 'quit'\n")

    while client._running:
        # input() normalde programı dondurur; run_in_executor ile arka planda çalıştırıyoruz
        line = await loop.run_in_executor(None, input, "")
        parts = line.strip().split()
        if not parts:
            continue

        cmd = parts[0].lower()
        if cmd == "bid" and len(parts) == 2:
            try:
                amount = float(parts[1])
                await client.place_bid(amount)
            except ValueError:
                print("[UYARI] Geçerli bir sayı girin. Örnek: bid 150")
            except PermissionError as err:
                print(f"[UYARI] {err}")

        elif cmd == "status":
            st = client.auction_state
            print(
                f"[DURUM] Bağlı: {client.is_connected} | SessionID: {client.session_id} | "
                f"Ping: {client.rtt * 1000:.1f}ms | Kuyruk: {len(client.offline_queue)} | "
                f"Ürün: {st.get('item_name', '?')} | "
                f"Fiyat: {st.get('current_price', '?')} TL (Lider: {st.get('highest_bidder', '?')}) | "
                f"Kalan: {st.get('remaining_sec', '?')}s"
            )

        elif cmd in ("quit", "exit"):
            print("[ÇIKIŞ] Uygulama kapatılıyor...")
            client.stop()
            break

        else:
            print("[UYARI] Bilinmeyen komut. Kullanım: bid <miktar> | status | quit")


async def main():
    parser = argparse.ArgumentParser(description="PeaceSells Auction Client")
    parser.add_argument("--user", required=True, help="Kullanıcı adınız (ör. umut)")
    parser.add_argument("--host", default=None, help="Sunucu IP (boş bırakılırsa UDP ile otomatik bulunur)")
    parser.add_argument("--port", type=int, default=49900, help="TCP port (manuel host verildiyse)")
    parser.add_argument("--no-tls", action="store_true", help="TLS'i kapat (manuel host verildiyse)")
    args = parser.parse_args()

    client = AuctionClient(
        username=args.user,
        host=args.host,
        tcp_port=args.port,
        use_tls=not args.no_tls,
    )

    # Önce bağlantıyı ve keşfi başlatacak görevleri paralel çalıştır
    tasks = [
        asyncio.create_task(client.run_connection_manager()),
        asyncio.create_task(client.run_periodic_tasks()),
        asyncio.create_task(client.run_udp_listener()),
        asyncio.create_task(interactive_cli(client)),
    ]

    # CLI 'quit' dediğinde diğer görevleri de iptal et
    await tasks[-1]
    for t in tasks[:-1]:
        t.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[ÇIKIŞ] İstemci kapatıldı.")