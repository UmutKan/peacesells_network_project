import asyncio
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional


@dataclass
class PendingBid:
    """Adil sıralama penceresinde kısa süre bekletilen teklif kaydı."""
    session_id: int
    username: str
    item_id: int
    amount: float
    tx_id: str
    fair_ts: float       # Gecikme telafisi uygulanmış gerçek tıklama zamanı
    arrival_ts: float    # Paketin sunucuya fiilen ulaştığı zaman
    # asyncio.Future: Teklif işlendiğinde sonucu bekleyen TCP bağlantısına ileten nesne
    future: asyncio.Future = field(default_factory=asyncio.Future)


class AuctionEngine:
    def __init__(
        self,
        fair_mode: bool = True,
        fairness_window: float = 0.45,
        item_id: int = 1,
        item_name: str = "Vintage Elektro Gitar",
        starting_price: float = 100.0,
        duration_sec: int = 300,
    ):
        self.fair_mode = fair_mode              # True: Adil sıralama AÇIK, False: İlk gelen kazanır (FCFS)
        self.fairness_window = fairness_window  # Gecikmeli paketleri beklemek için pencere süresi (saniye)

        # Açık artırma durumu (Faz 4'teki UDP PRICE_TICK bu bilgileri yayınlayacak)
        self.item_id = item_id
        self.item_name = item_name
        self.current_price = starting_price
        self.highest_bidder: Optional[str] = None
        self.end_time = time.time() + duration_sec

        # Her istemcinin son ölçülen RTT (ping) ve saat farkı (offset) değerleri
        # Örnek: {1001: {"rtt": 0.02, "offset": 0.005}}
        self.client_sync_stats: Dict[int, Dict[str, float]] = {}

        # Aynı teklifin iki kez işlenmesini (duplicate) önlemek için işlenmiş tx_id kayıtları
        self.processed_tx: Dict[str, dict] = {}

        # Adil modda sıralanmayı bekleyen teklifler kuyruğu
        self.pending_bids: List[PendingBid] = []

    def get_state(self) -> dict:
        """Güncel açık artırma durumunu sözlük olarak döner."""
        remaining = max(0, int(self.end_time - time.time()))
        return {
            "item_id": self.item_id,
            "item_name": self.item_name,
            "current_price": self.current_price,
            "highest_bidder": self.highest_bidder or "Yok",
            "remaining_sec": remaining,
        }

    def handle_sync_req(self, session_id: int, payload: dict) -> dict:
        """
        İstemciden gelen SYNC_REQ paketini işler ve SYNC_RESP verisini hazırlar.
        """
        t2 = time.time()  # Paketin sunucuya ulaştığı an
        t1 = payload.get("t1", t2)

        # İstemci bir önceki turda hesapladığı rtt/offset değerlerini bildirdiyse kaydet
        if "rtt" in payload and "offset" in payload:
            self.client_sync_stats[session_id] = {
                "rtt": float(payload["rtt"]),
                "offset": float(payload["offset"]),
            }

        t3 = time.time()  # Yanıtın sunucudan çıktığı an
        return {"t1": t1, "t2": t2, "t3": t3}

    async def submit_bid(
        self,
        session_id: int,
        username: str,
        item_id: int,
        amount: float,
        tx_id: str,
        client_ts: float,
    ) -> dict:
        """
        Gelen teklifi alır.
        - Daha önce işlenmiş bir tx_id ise hemen 'Duplicate' döner.
        - Adil mod KAPALI ise anında işler.
        - Adil mod AÇIK ise sıralama penceresine koyar ve sonucu bekler.
        """
        arrival_ts = time.time()

        # 1. Tekil işlem kontrolü (Idempotency): Daha önce işlendiyse veya zaten kuyruktaysa reddet
        if tx_id in self.processed_tx or any(b.tx_id == tx_id for b in self.pending_bids):
            return {
                "status": "Duplicate",
                "tx_id": tx_id,
                "current_price": self.current_price,
                "highest_bidder": self.highest_bidder or "Yok",
            }

        # 2. Gecikme telafisi: İstemcinin saat farkını (offset) kullanarak gerçek tıklama zamanını bul
        sync_info = self.client_sync_stats.get(session_id)
        if sync_info:
            fair_ts = client_ts + sync_info["offset"]
        else:
            # Henüz sync yapılmadıysa istemcinin gönderdiği zamanı (veya varış zamanını) kullan
            fair_ts = client_ts if client_ts > 0 else arrival_ts

        # 3. Adil mod KAPALI ise bekletmeden hemen işle (Testlerde karşılaştırma için)
        if not self.fair_mode:
            return self._evaluate_bid(username, item_id, amount, tx_id, arrival_ts)

        # 4. Adil mod AÇIK ise teklifi kuyruğa ekle ve pencere süresi dolana kadar sonucu bekle
        loop = asyncio.get_running_loop()
        pending = PendingBid(
            session_id=session_id,
            username=username,
            item_id=item_id,
            amount=amount,
            tx_id=tx_id,
            fair_ts=fair_ts,
            arrival_ts=arrival_ts,
            future=loop.create_future(),
        )
        self.pending_bids.append(pending)

        # Arka plandaki run_fair_ordering_loop bu future'a sonucu yazdığında burası uyanır
        return await pending.future

    def _evaluate_bid(
        self,
        username: str,
        item_id: int,
        amount: float,
        tx_id: str,
        effective_ts: float,
    ) -> dict:
        """Teklifin geçerli olup olmadığına karar veren ana kural fonksiyonu."""
        # Son bir kez duplicate kontrolü
        if tx_id in self.processed_tx:
            return {
                "status": "Duplicate",
                "tx_id": tx_id,
                "current_price": self.current_price,
                "highest_bidder": self.highest_bidder or "Yok",
            }

        if time.time() > self.end_time:
            status = "AuctionEnded"
        elif item_id != self.item_id:
            status = "InvalidItem"
        elif amount > self.current_price:
            # Teklif güncel fiyattan yüksek -> KABUL EDİLDİ
            self.current_price = amount
            self.highest_bidder = username
            status = "Accepted"
            print(f"[TEKLİF KABUL] {username} -> {amount} TL (tx: {tx_id})")
        else:
            # Başkası daha erken veya daha yüksek teklif vermiş -> GERİDE KALDI
            status = "Outbid"
            print(f"[TEKLİF OUTBID] {username} -> {amount} TL (Güncel: {self.current_price} TL)")

        result = {
            "status": status,
            "tx_id": tx_id,
            "current_price": self.current_price,
            "highest_bidder": self.highest_bidder or "Yok",
            "effective_ts": round(effective_ts, 4),
        }
        # Bu tx_id'yi işlenmişler listesine kaydet
        self.processed_tx[tx_id] = result
        return result

    async def run_fair_ordering_loop(self):
        """
        Arka planda sürekli çalışarak bekleme penceresini tamamlayan teklifleri
        gerçek tıklama zamanına (fair_ts) göre sıralayıp işleyen döngü.
        """
        print(f"[ENGINE] Adil Sıralama Motoru aktif | Fair Mode: {self.fair_mode} | Pencere: {self.fairness_window}s")
        while True:
            if self.fair_mode and self.pending_bids:
                now = time.time()
                ready: List[PendingBid] = []
                still_waiting: List[PendingBid] = []

                for bid in self.pending_bids:
                    # Tıklama anından itibaren pencere süresi dolduysa (veya güvenlik sınırı aşıldıysa) hazır say
                    if self.fair_mode and self.pending_bids:
                        now = time.time()
                        window = self.get_effective_window()  # Sabit değer yerine dinamik pencere
                        ready: List[PendingBid] = []
                        still_waiting: List[PendingBid] = []

                        for bid in self.pending_bids:
                            if (now - bid.fair_ts >= window) or (
                                    now - bid.arrival_ts >= window + 0.5
                            ):
                                ready.append(bid)
                            else:
                                still_waiting.append(bid)
                        ready.append(bid)
                    else:
                        still_waiting.append(bid)

                self.pending_bids = still_waiting

                # Hazır olan teklifleri EN ERKEN tıklanandan başlayarak sırala
                ready.sort(key=lambda b: b.fair_ts)

                for bid in ready:
                    result = self._evaluate_bid(
                        bid.username, bid.item_id, bid.amount, bid.tx_id, bid.fair_ts
                    )
                    if not bid.future.done():
                        bid.future.set_result(result)

            # İşlemciyi yormamak için her 20 milisaniyede bir kontrol et
            await asyncio.sleep(0.02)

    def get_effective_window(self) -> float:
        """
        Bağlı istemcilerin en yüksek pingine (RTT) göre bekleme penceresini dinamik hesaplar.
        Henüz kimse sync yapmadıysa varsayılan fairness_window (0.45s) değerini kullanır.
        """
        if not self.client_sync_stats:
            return self.fairness_window

        max_rtt = max(stat["rtt"] for stat in self.client_sync_stats.values())
        # Tek yönlü gecikme (RTT / 2) + 100ms güvenlik payı
        dynamic_window = (max_rtt / 2.0) + 0.10
        # Ne çok kısa (0.10s) ne de sunucuyu kilitleyecek kadar uzun (1.0s) olsun
        return max(0.10, min(1.0, dynamic_window))