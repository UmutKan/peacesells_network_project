# PeaceSells — Fair Real-Time Bidding Application over Raw TCP & UDP Sockets

**PeaceSells**, Bilgisayar Ağları (**BIL499**) dersi kapsamında geliştirilen, hazır ağ çerçeveleri (Socket.IO, Firebase, HTTP framework vb.) kullanılmadan doğrudan ham **TCP + TLS** ve **UDP** soketleri üzerine inşa edilmiş gerçek zamanlı ve adil bir açık artırma (real-time bidding) uygulamasıdır.

Standart çevrimiçi açık artırmalarda yüksek gecikmeye (ping) sahip kullanıcılar, "Teklif Ver" butonuna daha erken tıklasalar bile hızlı bağlantıya sahip kullanıcılara karşı kaybederler. PeaceSells, her istemcinin gidiş-dönüş gecikmesini (**RTT**) ve saat farkını (**Clock Offset**) ölçerek teklifleri sunucuya varış zamanına göre değil, **gerçek tıklama zamanına göre** adil biçimde sıralar.

---

## Temel Özellikler

* **Ham Soket Mimarisi (Zero External Networking Frameworks):** Tüm iletişim Python'ın yerleşik `asyncio`, `socket`, `struct` ve `ssl` modülleriyle sıfırdan geliştirilmiştir.
* **Özel 16-Byte Binary Protokol ve CRC16:** Tüm TCP ve UDP paketleri 16 byte'lık sabit bir ikili başlık (Network Byte Order) ve veri bütünlüğü için **CRC16-CCITT** doğrulaması taşır.
* **TCP Stream Framing & TLS Güvenliği:** Port `49900` üzerinden akan TCP trafiği, parçalanmış/yapışık paket sorunlarını çözen çerçeveleme (framing) katmanı ve kendi imzalı (self-signed) **TLS** sertifikaları ile korunur.
* **Saat Senkronizasyonu ve Dinamik Adil Sıralama:** NTP benzeri zaman damgası değişimi (`SYNC_REQ`/`SYNC_RESP`) ile istemci ping ve saat farkı hesaplanır. Teklifler, bağlı istemcilerin RTT değerine göre dinamik olarak ayarlanan bir bekleme penceresinde gerçek tıklama zamanına göre sıralanır.
* **Tekil İşlem Garantisi (Idempotency):** Her teklif benzersiz bir `tx_id` taşır; ağ kopması sonrası tekrar gönderilen teklifler ikinci kez işlenmez (`Duplicate`).
* **UDP Otomatik Keşif, Canlı Fiyat Yayını ve Heartbeat:** Port `49901` üzerinden **UDP Broadcast** ile sunucu IP'si otomatik bulunur, her 1 saniyede bir canlı fiyat/sayaç (`PRICE_TICK`) yayınlanır ve 3 saniyede bir `HEARTBEAT` ile bağlantı sağlığı izlenir.
* **Çevrimdışı Kuyruk ve Otomatik Yeniden Bağlanma:** Bağlantı koptuğunda verilen teklifler istemcide kuyruğa alınır; bağlantı geri geldiğinde eski `SessionID` ile oturum yenilenir ve kuyruktaki teklifler `RETRY` bayrağıyla otomatik iletilir.

---

## Sistem Mimarisi

```text
[Client App] <=== Raw TCP + TLS (Port 49900: Auth, Clock Sync, Bids, ACKs) ===> [Auction Server]
             <=== Raw UDP       (Port 49901: LAN Discovery, Price Ticker)  ===> (Non-Blocking asyncio)
```

---

## Uygulama Katmanı Protokolü

### 16-Byte Sabit Başlık (`!2sBBIIHH`)

| Alan | Boyut | Açıklama |
| :--- | :--- | :--- |
| `Magic` | 2 Byte | Paket başlangıcını işaretleyen sabit değer: `"CA"` (`0x43 0x41`). |
| `MsgType` | 1 Byte | Mesaj tipi kodu. |
| `Flags` | 1 Byte | Bayraklar (`0x01`: ACK_REQUIRED, `0x02`: RETRY). |
| `SessionID` | 4 Byte | Sunucunun her kullanıcıya atadığı benzersiz oturum kimliği. |
| `SeqNum` | 4 Byte | Paket sıra numarası. |
| `PayloadLen` | 2 Byte | Başlıktan sonra gelen UTF-8 JSON payload uzunluğu. |
| `Checksum` | 2 Byte | Başlık (ilk 14 byte) + Payload üzerinden hesaplanan CRC16-CCITT değeri. |

### Mesaj Tipleri (`MsgType`)

| Kod | Mesaj | Protokol | Açıklama |
| :--- | :--- | :--- | :--- |
| `0x01` / `0x02` | `DISCOVER_REQ` / `DISCOVER_RESP` | UDP | Yerel ağda sunucu IP ve portunu otomatik keşfeder. |
| `0x10` / `0x11` | `HELLO` / `HELLO_ACK` | TCP | Yeni oturum açar veya eski `SessionID` ile yeniden bağlanır. |
| `0x20` / `0x21` | `SYNC_REQ` / `SYNC_RESP` | TCP | RTT ve saat farkı (offset) hesabı için zaman damgası değişimi yapar. |
| `0x30` / `0x31` | `BID` / `BID_ACK` | TCP | Teklif gönderir; sunucu `Accepted`, `Outbid` veya `Duplicate` döner. |
| `0x40` | `PRICE_TICK` | UDP | Güncel en yüksek teklifi ve kalan süreyi her 1 saniyede bir yayınlar. |
| `0x50` | `HEARTBEAT` | UDP / TCP | Her 3 saniyede bir gönderilerek kopan bağlantıları tespit eder. |

---

## Proje Klasör Yapısı

```text
peacesells/
├── certs/                       # OpenSSL self-signed sertifikaları (cert.pem, key.pem)
├── common/
│   └── protocol.py              # 16-byte binary header, CRC16 ve TCP framing katmanı
├── server/
│   ├── auction_engine.py        # Clock sync, dinamik adil sıralama ve idempotency motoru
│   ├── tcp_server.py            # Non-blocking asyncio TCP + TLS sunucusu
│   └── udp_service.py           # UDP Broadcast keşif, PRICE_TICK ve heartbeat izleyicisi
├── client/
│   └── client_app.py            # İstemci uygulaması, offline kuyruk ve otomatik yeniden bağlanma
├── tests/
│   ├── test_protocol.py         # Paketleme, CRC16 ve parçalanmış TCP akışı testleri
│   ├── test_auction_engine.py   # Adil sıralama, FCFS ve duplicate engelleme testleri
│   ├── test_udp_service.py      # UDP keşif, fiyat yayını ve heartbeat testleri
│   ├── load_test.py             # 50+ eşzamanlı istemci yük testi
│   └── fairness.py              # Gecikme telafisi / adalet testi
└── run_server.py                # Sunucu başlatma dosyası
```

---

## Kurulum

### Gereksinimler
* **Python 3.10+** (Harici ağ kütüphanesi gerekmez)
* **OpenSSL** (TLS sertifikası oluşturmak için)
* *(İsteğe bağlı - Test için)* **Wireshark** ve Linux **`tc` / `netem`**

### 1. Depoyu Klonlayın
```bash
git clone https://github.com/UmutKan/peacesells_network_project.git
cd peacesells_network_project
```

### 2. TLS Sertifikasını Oluşturun
Sunucunun Port `49900` üzerinde şifreli çalışabilmesi için `certs/` klasörü içine kendi imzalı sertifikanızı üretin:

```bash
mkdir -p certs
openssl req -x509 -newkey rsa:2048 -keyout certs/key.pem -out certs/cert.pem -days 365 -nodes -subj "/CN=localhost"
```

---

## Kullanım

### Sunucuyu Başlatma
Varsayılan olarak **TLS açık** ve **Adil Sıralama (Fair Mode) açık** başlar:

```bash
python run_server.py
```

**Test ve analiz için desteklenen parametreler:**
* `--no-tls`: TLS şifrelemesini kapatır (Wireshark plaintext vs. TLS karşılaştırması için).
* `--no-fair`: Adil sıralama penceresini kapatıp ilk gelen kazanır (FCFS) moduna geçer.
* `--port <PORT>` / `--udp-port <PORT>`: Varsayılan portları (`49900` / `49901`) değiştirir.

### İstemciyi Başlatma
IP adresi vermeden başlattığınızda istemci **UDP Broadcast** ile yerel ağdaki sunucuyu otomatik bulur:

```bash
python -m client.client_app --user umut
```

**İstemci CLI Komutları:**
* `bid <miktar>` — Yeni teklif verir (örn. `bid 150`). Bağlantı kopuksa teklifi çevrimdışı kuyruğa alır.
* `status` — Güncel bağlantı, SessionID, ping (RTT), kuyruk ve fiyat durumunu gösterir.
* `quit` — İstemciyi güvenli şekilde kapatır.

---

## Testler

Birim testlerini çalıştırmak için:

```bash
python -m unittest tests/test_protocol.py -v
python -m unittest tests/test_auction_engine.py -v
python -m unittest tests/test_udp_service.py -v
```

---

## Proje Ekibi

| Üye |
| :--- |
| **Umut Yusuf Kan** 
| **Umut Fatih Arslan** 
| **Ada Gümüşbaş** 
| **Jantuğ Şahin** 