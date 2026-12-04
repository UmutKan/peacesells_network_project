import asyncio
from collections import deque
import time
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional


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
    DOWNTIME_SEC = 10.0  # Ardışık açık artırmalar arası bekleme süresi (sn)

    def __init__(
        self,
        fair_mode: bool = True,
        fairness_window: float = 0.45,
        item_id: int = 1,
        item_name: str = "",
        starting_price: float = 0,
        duration_sec: int = 0,
        buyout_price: Optional[float] = None,
        image_url: str = "",
        auto_start_default: bool = False,
    ):
        self.fair_mode = fair_mode              # True: Adil sıralama AÇIK, False: İlk gelen kazanır (FCFS)
        self.fairness_window = fairness_window  # Gecikmeli paketleri beklemek için pencere süresi (saniye)

        # Kuyruk ve yaşam döngüsü durumu: "LIVE" | "COOLDOWN" | "IDLE"
        self.auction_queue: Deque[dict] = deque()
        self.completed_auctions: List[dict] = []
        self._next_item_id: int = item_id

        # Aktif açık artırma durumu
        self.status: str = "IDLE"
        self.item_id: int = item_id
        self.item_name: str = "Waiting for Auctioneer..."
        self.starting_price: float = 0.0
        self.current_price: float = 0.0
        self.buyout_price: Optional[float] = None
        self.image_url: str = ""
        self.highest_bidder: Optional[str] = None
        self.end_time: float = 0.0
        self.cooldown_end: float = 0.0

        # Her istemcinin son ölçülen RTT (ping) ve saat farkı (offset) değerleri
        # Örnek: {1001: {"rtt": 0.02, "offset": 0.005}}
        self.client_sync_stats: Dict[int, Dict[str, float]] = {}

        # Aynı teklifin iki kez işlenmesini (duplicate) önlemek için işlenmiş tx_id kayıtları
        self.processed_tx: Dict[str, dict] = {}

        # Adil modda sıralanmayı bekleyen teklifler kuyruğu
        self.pending_bids: List[PendingBid] = []

        # Varsayılan başlangıç ürünü (mevcut testlerin ve ilk açılışın doğrudan çalışması için)
        if auto_start_default:
            self.enqueue_auction(
                item_name=item_name,
                starting_bid=starting_price,
                buyout_bid=buyout_price,
                duration_sec=duration_sec,
                image_url=image_url,
            )

    def enqueue_auction(
        self,
        item_name: str,
        starting_bid: float,
        buyout_bid: Optional[float],
        duration_sec: int,
        image_url: str = "",
    ) -> dict:
        """Yeni bir açık artırmayı kuyruğa ekler; sistem IDLE ise hemen başlatır."""
        self._sync_lifecycle()

        clean_name = item_name.strip()
        clean_image_url = str(image_url or "").strip()
        if not clean_name:
            raise ValueError("Item name cannot be empty.")
        if starting_bid <= 0:
            raise ValueError("Starting bid must be greater than 0.")
        if buyout_bid is not None and buyout_bid <= starting_bid:
            raise ValueError("Buyout bid must be greater than starting bid.")
        if duration_sec < 5:
            raise ValueError("Duration must be at least 5 seconds.")
        if len(clean_image_url) > 512:
            raise ValueError("Image URL is too long.")

        lot = {
            "item_id": self._next_item_id,
            "item_name": clean_name,
            "starting_bid": round(float(starting_bid), 2),
            "buyout_bid": round(float(buyout_bid), 2) if buyout_bid else None,
            "duration_sec": int(duration_sec),
            "image_url": clean_image_url,
        }
        self._next_item_id += 1
        self.auction_queue.append(lot)

        if self.status == "IDLE":
            self._start_next_from_queue()

        return lot

    def _start_next_from_queue(self):
        """Kuyruktaki sıradaki açık artırmayı LIVE durumuna geçirir."""
        if not self.auction_queue:
            self.status = "IDLE"
            self.item_name = "Waiting for Auctioneer..."
            self.starting_price = 0.0
            self.current_price = 0.0
            self.buyout_price = None
            self.image_url = ""
            self.highest_bidder = None
            self.end_time = 0.0
            return

        lot = self.auction_queue.popleft()
        self.status = "LIVE"
        self.item_id = lot["item_id"]
        self.item_name = lot["item_name"]
        self.starting_price = lot["starting_bid"]
        self.current_price = lot["starting_bid"]
        self.buyout_price = lot["buyout_bid"]
        self.image_url = lot.get("image_url", "")
        self.highest_bidder = None
        self.end_time = time.time() + lot["duration_sec"]
        self.cooldown_end = 0.0
        print(
            f"[AUCTION START] #{self.item_id} '{self.item_name}' | "
            f"Start: {self.starting_price} TL | Buyout: {self.buyout_price or 'None'} | "
            f"Duration: {lot['duration_sec']}s"
        )

    def _finish_active_auction(self, reason: str):
        """Aktif açık artırmayı kapatır; kuyrukta ürün varsa 10sn COOLDOWN başlatır."""
        if self.status != "LIVE":
            return

        finished = {
            "item_id": self.item_id,
            "item_name": self.item_name,
            "final_price": self.current_price,
            "winner": self.highest_bidder or "Yok",
            "reason": reason,
        }
        self.completed_auctions.insert(0, finished)
        self.completed_auctions = self.completed_auctions[:20]

        print(
            f"[AUCTION END] #{self.item_id} '{self.item_name}' ({reason}) -> "
            f"Winner: {finished['winner']} @ {finished['final_price']} TL"
        )

        if self.auction_queue:
            self.status = "COOLDOWN"
            self.cooldown_end = time.time() + self.DOWNTIME_SEC
            self.image_url = ""
            self.highest_bidder = None
            print(f"[AUCTION COOLDOWN] Next lot starts in {self.DOWNTIME_SEC:.0f}s...")
        else:
            self.status = "IDLE"
            self.item_name = "Waiting for Auctioneer..."
            self.starting_price = 0.0
            self.current_price = 0.0
            self.buyout_price = None
            self.image_url = ""
            self.highest_bidder = None
            self.end_time = 0.0
            self.cooldown_end = 0.0

    def _sync_lifecycle(self):
        """Zaman bazlı geçişleri (süre dolumu ve 10sn ara) günceller."""
        now = time.time()

        if self.status == "LIVE" and now >= self.end_time:
            self._finish_active_auction(reason="Timer Expired")

        if self.status == "COOLDOWN" and now >= self.cooldown_end:
            self._start_next_from_queue()

    def get_state(self) -> dict:
        """Güncel açık artırma durumunu sözlük olarak döner."""
        self._sync_lifecycle()
        now = time.time()

        if self.status == "LIVE":
            remaining = max(0, int(round(self.end_time - now)))
            return {
                "status": "LIVE",
                "item_id": self.item_id,
                "item_name": self.item_name,
                "starting_bid": self.starting_price,
                "current_price": self.current_price,
                "buyout_bid": self.buyout_price,
                "image_url": self.image_url,
                "highest_bidder": self.highest_bidder or "Yok",
                "remaining_sec": remaining,
                "queue": list(self.auction_queue),
                "history": self.completed_auctions,
                "last_completed": self.completed_auctions[0] if self.completed_auctions else None,
            }

        if self.status == "COOLDOWN":
            cd_rem = max(0, int(round(self.cooldown_end - now)))
            next_lot = self.auction_queue[0] if self.auction_queue else None
            return {
                "status": "COOLDOWN",
                "item_id": next_lot["item_id"] if next_lot else self.item_id,
                "item_name": f"Intermission — Next: {next_lot['item_name']}" if next_lot else "Intermission",
                "starting_bid": next_lot["starting_bid"] if next_lot else 0.0,
                "current_price": 0.0,
                "buyout_bid": next_lot["buyout_bid"] if next_lot else None,
                "image_url": "",
                "highest_bidder": "Yok",
                "remaining_sec": cd_rem,
                "queue": list(self.auction_queue),
                "history": self.completed_auctions,
                "last_completed": self.completed_auctions[0] if self.completed_auctions else None,
            }

        return {
            "status": "IDLE",
            "item_id": self.item_id,
            "item_name": "Waiting for Auctioneer...",
            "starting_bid": 0.0,
            "current_price": 0.0,
            "buyout_bid": None,
            "image_url": "",
            "highest_bidder": "Yok",
            "remaining_sec": 0,
            "queue": list(self.auction_queue),
            "history": self.completed_auctions,
            "last_completed": self.completed_auctions[0] if self.completed_auctions else None,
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
        self._sync_lifecycle()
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
        self._sync_lifecycle()

        # Son bir kez duplicate kontrolü
        if tx_id in self.processed_tx:
            return {
                "status": "Duplicate",
                "tx_id": tx_id,
                "current_price": self.current_price,
                "highest_bidder": self.highest_bidder or "Yok",
            }

        buyout_triggered = False

        if self.status == "COOLDOWN":
            status = "Cooldown"
        elif self.status != "LIVE" or time.time() > self.end_time:
            status = "AuctionEnded"
        elif item_id != self.item_id:
            status = "InvalidItem"
        elif amount > self.current_price:
            # Teklif güncel fiyattan yüksek -> KABUL EDİLDİ
            self.current_price = amount
            self.highest_bidder = username
            status = "Accepted"
            print(f"[TEKLİF KABUL] {username} -> {amount} TL (tx: {tx_id})")

            # Buyout kontrolü: Teklif buyout tutarına ulaştıysa açık artırmayı anında sonlandır
            if self.buyout_price is not None and amount >= self.buyout_price:
                buyout_triggered = True
                self._finish_active_auction(reason="Buyout")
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
            "buyout_triggered": buyout_triggered,
        }
        # Bu tx_id'yi işlenmişler listesine kaydet
        self.processed_tx[tx_id] = result
        return result

    async def run_fair_ordering_loop(self):
        """
        Arka planda sürekli çalışarak bekleme penceresini tamamlayan teklifleri
        gerçek tıklama zamanına (fair_ts) göre sıralayıp işleyen döngü.
        Ayrıca aktif açık artırma süresini ve 10sn ara geçişlerini de canlı takip eder.
        """
        print(f"[ENGINE] Adil Sıralama Motoru aktif | Fair Mode: {self.fair_mode} | Pencere: {self.fairness_window}s")
        while True:
            self._sync_lifecycle()

            if self.fair_mode and self.pending_bids:
                now = time.time()
                window = self.get_effective_window()  # Sabit değer yerine dinamik pencere
                ready: List[PendingBid] = []
                still_waiting: List[PendingBid] = []

                for bid in self.pending_bids:
                    # Tıklama anından itibaren pencere süresi dolduysa (veya güvenlik sınırı aşıldıysa) hazır say
                    if (now - bid.fair_ts >= window) or (
                        now - bid.arrival_ts >= window + 0.5
                    ):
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

    def end_active_auction_now(self) -> dict:
        """Aktif açık artırmayı süresi dolmadan sonlandırır."""
        self._sync_lifecycle()
        if self.status != "LIVE":
            raise ValueError("No live auction to end.")

        self._finish_active_auction(reason="Ended by Auctioneer")
        return self.completed_auctions[0]

    def remove_queued_auction(self, item_id: int) -> dict:
        """Kuyrukta bekleyen açık artırmayı item_id ile bulup çıkarır."""
        self._sync_lifecycle()
        for idx, lot in enumerate(self.auction_queue):
            if lot["item_id"] == item_id:
                del self.auction_queue[idx]
                print(f"[AUCTION REMOVED] #{lot['item_id']} '{lot['item_name']}' removed from queue.")
                return lot
        raise ValueError("Queued auction not found (it may have already started).")